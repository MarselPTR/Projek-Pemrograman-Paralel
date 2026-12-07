import argparse
import json
import os
import platform
import socket
import statistics
import subprocess
import sys
import time

import config
import coordinator
import scanner

FOLDER = os.path.dirname(os.path.abspath(__file__))
PORT_BENCHMARK = 6101


def port_terbuka(host, port):
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


def tunggu_port(host, port, batas=20.0):
    akhir = time.time() + batas
    while time.time() < akhir:
        if port_terbuka(host, port):
            return True
        time.sleep(0.2)
    return False


def rata(nilai):
    return statistics.mean(nilai)


def simpang(nilai):
    return statistics.stdev(nilai) if len(nilai) > 1 else 0.0


def makespan_lpt(durasi, jumlah_proses):
    beban = [0.0] * jumlah_proses
    for lama in sorted(durasi, reverse=True):
        beban[beban.index(min(beban))] += lama
    return max(beban)


def beban_per_proses(hasil_job):
    beban = {}
    for item in hasil_job["results"]:
        beban[item["pid"]] = beban.get(item["pid"], 0.0) + item["response_time_ms"]
    return beban


def main():
    parser = argparse.ArgumentParser(description="Benchmark sequential vs parallel pada satu worker")
    parser.add_argument("--ulangan", type=int, default=3)
    parser.add_argument("--processes", nargs="+", type=int, default=[2, 4])
    parser.add_argument("--timeout", type=float, default=3.0)
    parser.add_argument("--chunksize", type=int, default=1)
    parser.add_argument("--targets", default=os.path.join(FOLDER, "targets.json"))
    parser.add_argument("--json-out", default=os.path.join(os.getcwd(), "hasil_benchmark.json"))
    args = parser.parse_args()

    daftar_valid, ditolak = coordinator.muat_target(args.targets)
    if ditolak or not daftar_valid:
        print("File target tidak valid untuk benchmark.")
        return 1
    daftar_tugas = coordinator.buat_tugas(daftar_valid, args.timeout)

    layanan = None
    worker = None
    tautan = None
    try:
        if not port_terbuka(config.HOST, config.PORT_OPEN[0]):
            layanan = subprocess.Popen([sys.executable, os.path.join(FOLDER, "services.py")],
                                       cwd=FOLDER, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if not tunggu_port(config.HOST, config.PORT_OPEN[0]):
                print("Layanan tiruan tidak berhasil dijalankan.")
                return 1
        else:
            print("Layanan tiruan sudah aktif, dipakai ulang.")

        if port_terbuka(config.HOST, PORT_BENCHMARK):
            print(f"Port {PORT_BENCHMARK} sudah dipakai program lain. Tutup dulu, lalu ulangi.")
            return 1
        worker = subprocess.Popen([sys.executable, os.path.join(FOLDER, "worker.py"), "--name", "Worker-1",
                                   "--port", str(PORT_BENCHMARK), "--lazy"],
                                  cwd=FOLDER, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if not tunggu_port(config.HOST, PORT_BENCHMARK):
            print("Worker benchmark tidak berhasil dijalankan.")
            return 1

        tautan = coordinator.TautanWorker(config.HOST, PORT_BENCHMARK)
        tautan.hubungkan()
        print(f"Benchmark pada satu worker ({tautan.nama}), {len(daftar_tugas)} target, timeout {args.timeout} detik, {args.ulangan} ulangan per konfigurasi")

        def jalankan(label, mode, proses):
            return coordinator.jalankan_pekerjaan([tautan], daftar_tugas, label, mode, proses, args.chunksize, 600)

        dasar = None
        semua_konsisten = True
        konfigurasi = []

        print("Menjalankan sequential ...", flush=True)
        seq_run = []
        for nomor in range(args.ulangan):
            hasil = jalankan(f"seq{nomor}", "sequential", 1)
            if dasar is None:
                dasar = hasil
            seq_run.append(hasil)
            print(f"  ulangan {nomor + 1}: {hasil['workers'][0]['exec_time_ms'] / 1000:.3f} detik", flush=True)
        konfigurasi.append({"mode": "sequential", "processes": 1, "runs": seq_run, "dingin": None})

        for proses in args.processes:
            print(f"Menjalankan parallel {proses} proses ...", flush=True)
            dingin = jalankan(f"par{proses}-dingin", "parallel", proses)
            print(f"  pool baru: eksekusi {dingin['workers'][0]['exec_time_ms'] / 1000:.3f} detik + startup {dingin['workers'][0]['pool_startup_ms'] / 1000:.3f} detik", flush=True)
            hangat = []
            for nomor in range(args.ulangan):
                hasil = jalankan(f"par{proses}-{nomor}", "parallel", proses)
                hangat.append(hasil)
                print(f"  ulangan {nomor + 1}: {hasil['workers'][0]['exec_time_ms'] / 1000:.3f} detik", flush=True)
            konfigurasi.append({"mode": "parallel", "processes": proses, "runs": hangat, "dingin": dingin})

        for konf in konfigurasi:
            for hasil in konf["runs"] + ([konf["dingin"]] if konf["dingin"] else []):
                sama, total, _ = coordinator.bandingkan(dasar, hasil)
                if sama != total:
                    semua_konsisten = False

        ts_ms = rata([r["workers"][0]["exec_time_ms"] for r in seq_run])
        ringkasan = []
        for konf in konfigurasi:
            waktu = [r["workers"][0]["exec_time_ms"] for r in konf["runs"]]
            rtt = [r["workers"][0]["rtt_ms"] for r in konf["runs"]]
            encode = [r["workers"][0]["encode_ms"] + r["workers"][0]["decode_ms"] for r in konf["runs"]]
            p = konf["processes"]
            tp_ms = rata(waktu)
            speedup = ts_ms / tp_ms
            baris = {
                "mode": konf["mode"],
                "worker": 1,
                "processes": p,
                "waktu_ms": round(tp_ms, 2),
                "waktu_stdev_ms": round(simpang(waktu), 2),
                "speedup": round(speedup, 3),
                "efficiency": round(speedup / p, 4),
                "rtt_ms": round(rata(rtt), 2),
                "overhead_jaringan_ms": round(rata(rtt) - tp_ms, 2),
                "serialisasi_ms": round(rata(encode), 3),
                "byte_kirim": konf["runs"][0]["workers"][0]["byte_kirim"],
                "byte_terima": konf["runs"][0]["workers"][0]["byte_terima"],
                "waktu_semua_ulangan_ms": [round(x, 2) for x in waktu],
            }
            if konf["dingin"] is not None:
                d = konf["dingin"]["workers"][0]
                baris["startup_pool_ms"] = d["pool_startup_ms"]
                baris["waktu_pool_baru_ms"] = round(d["exec_time_ms"] + d["pool_startup_ms"], 2)
                baris["speedup_pool_baru"] = round(ts_ms / (d["exec_time_ms"] + d["pool_startup_ms"]), 3)
            beban = beban_per_proses(konf["runs"][-1])
            nilai_beban = list(beban.values())
            baris["beban_per_proses_ms"] = sorted(round(x, 1) for x in nilai_beban)
            baris["rasio_ketidakseimbangan"] = round(max(nilai_beban) / rata(nilai_beban), 3)
            ringkasan.append(baris)

        total_kerja = sum(item["response_time_ms"] for item in dasar["results"])
        terpanjang = max(item["response_time_ms"] for item in dasar["results"])
        durasi = [item["response_time_ms"] for item in dasar["results"]]
        for baris in ringkasan:
            baris["batas_bawah_ms"] = round(max(total_kerja / baris["processes"], terpanjang), 1)
            baris["makespan_terbaik_ms"] = round(makespan_lpt(durasi, baris["processes"]), 1)
            baris["speedup_maks_tugas_utuh"] = round(ts_ms / baris["makespan_terbaik_ms"], 3)

        print("\n=== Hasil pengujian kinerja pada satu worker ===")
        print(f"{'Mode':<12} {'Worker':>6} {'Proses':>7} {'Waktu (detik)':>14} {'Speedup':>9} {'Efficiency':>11}")
        for baris in ringkasan:
            print(f"{baris['mode'].capitalize():<12} {baris['worker']:>6} {baris['processes']:>7} {baris['waktu_ms'] / 1000:>14.3f} "
                  f"{baris['speedup']:>9.2f} {baris['efficiency'] * 100:>10.0f}%")

        print("\n=== Rincian overhead ===")
        print(f"{'Proses':>7} {'Startup pool (ms)':>18} {'Waktu pool baru (detik)':>24} {'Overhead jaringan (ms)':>23} {'Serialisasi (ms)':>17} {'Rasio beban':>12}")
        for baris in ringkasan:
            if baris["mode"] == "parallel":
                print(f"{baris['processes']:>7} {baris['startup_pool_ms']:>18.1f} {baris['waktu_pool_baru_ms'] / 1000:>24.3f} "
                      f"{baris['overhead_jaringan_ms']:>23.2f} {baris['serialisasi_ms']:>17.3f} {baris['rasio_ketidakseimbangan']:>12.2f}")
        print("\n=== Batas pembagian beban (target tidak bisa dipecah) ===")
        print(f"{'Proses':>7} {'Batas total/p (detik)':>22} {'Waktu terbaik tugas utuh (detik)':>34} {'Speedup maksimum':>18}")
        for baris in ringkasan:
            if baris["mode"] == "parallel":
                print(f"{baris['processes']:>7} {baris['batas_bawah_ms'] / 1000:>22.3f} {baris['makespan_terbaik_ms'] / 1000:>34.3f} {baris['speedup_maks_tugas_utuh']:>18.2f}")
        print(f"\nKonsistensi status semua percobaan terhadap sequential: {'KONSISTEN' if semua_konsisten else 'TIDAK KONSISTEN'}")
        print(f"Total kerja (jumlah waktu respons semua target): {total_kerja / 1000:.3f} detik, target terlama: {terpanjang / 1000:.3f} detik")

        lingkungan = {
            "python": platform.python_version(),
            "sistem": platform.platform(),
            "cpu_logis": os.cpu_count(),
            "waktu_uji": scanner.waktu_sekarang(),
            "jumlah_target": len(daftar_tugas),
            "timeout": args.timeout,
            "ulangan": args.ulangan,
            "chunksize": args.chunksize,
            "ringkasan_status": dasar["summary"],
        }
        with open(args.json_out, "w", encoding="utf-8") as berkas:
            json.dump({"lingkungan": lingkungan, "ts_ms": round(ts_ms, 2), "total_kerja_ms": round(total_kerja, 1),
                       "terpanjang_ms": terpanjang, "konsisten": semua_konsisten, "baris": ringkasan}, berkas, indent=1)
        print(f"\nHasil lengkap disimpan di {args.json_out}")
        return 0 if semua_konsisten else 2
    finally:
        if tautan is not None:
            tautan.hentikan()
        if worker is not None:
            try:
                worker.wait(timeout=10)
            except subprocess.TimeoutExpired:
                worker.terminate()
                worker.wait()
        if layanan is not None:
            layanan.terminate()
            layanan.wait()


if __name__ == "__main__":
    sys.exit(main())
