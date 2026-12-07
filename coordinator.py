import argparse
import json
import os
import socket
import sys
import threading
import time

import config
import protocol
import scanner

FOLDER = os.path.dirname(os.path.abspath(__file__))


class PekerjaanGagal(Exception):
    pass


def muat_target(jalur):
    try:
        with open(jalur, "r", encoding="utf-8") as berkas:
            data = json.load(berkas)
    except FileNotFoundError:
        raise SystemExit(f"File target tidak ditemukan: {jalur} (jalankan python make_targets.py)")
    except json.JSONDecodeError as galat:
        raise SystemExit(f"File target bukan JSON yang valid: {galat}")
    if not isinstance(data, list):
        raise SystemExit("Isi file target harus berupa daftar")

    valid = []
    ditolak = []
    for urutan, entri in enumerate(data):
        if isinstance(entri, (list, tuple)) and len(entri) == 2:
            host, port, timeout, probe = entri[0], entri[1], None, None
        elif isinstance(entri, dict):
            host, port = entri.get("host"), entri.get("port")
            timeout, probe = entri.get("timeout"), entri.get("probe")
        else:
            ditolak.append((urutan, "entri harus berupa objek atau pasangan [host, port]"))
            continue
        alasan = scanner.validasi_target(host, port, 1 if timeout is None else timeout, probe)
        if alasan:
            ditolak.append((urutan, alasan))
        else:
            valid.append({"host": host.strip(), "port": port, "timeout": timeout, "probe": probe})
    return valid, ditolak


def buat_tugas(daftar_valid, timeout_bawaan):
    daftar = []
    for nomor, target in enumerate(daftar_valid):
        tugas = {
            "command": "CHECK_SERVICE",
            "id": nomor,
            "host": target["host"],
            "port": target["port"],
            "timeout": timeout_bawaan if target["timeout"] is None else target["timeout"],
        }
        if target["probe"] is not None:
            tugas["probe"] = target["probe"]
        daftar.append(tugas)
    return daftar


def bagi_tugas(daftar_tugas, jumlah):
    kelompok = [[] for _ in range(jumlah)]
    for urutan, tugas in enumerate(daftar_tugas):
        kelompok[urutan % jumlah].append(tugas)
    return kelompok


class TautanWorker:
    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.alamat = f"{host}:{port}"
        self.nama = self.alamat
        self.sock = None
        self.hidup = False

    def hubungkan(self, percobaan=3, timeout_koneksi=3.0, jeda=0.5):
        galat_terakhir = None
        for _ in range(percobaan):
            try:
                self.sock = socket.create_connection((self.host, self.port), timeout=timeout_koneksi)
                self.sock.settimeout(timeout_koneksi)
                protocol.kirim_pesan(self.sock, {"command": "PING"})
                balasan = protocol.terima_pesan(self.sock)
                if balasan["command"] != "PONG":
                    raise protocol.ProtocolError(f"balasan PING tidak sesuai: {balasan['command']}")
                self.nama = balasan.get("worker", self.alamat)
                self.hidup = True
                return
            except (OSError, protocol.ProtocolError) as galat:
                galat_terakhir = galat
                self.tutup_soket()
                time.sleep(jeda)
        raise ConnectionError(f"tidak bisa terhubung ke {self.alamat}: {galat_terakhir}")

    def jalankan(self, job, timeout_job):
        info_kirim = {}
        info_terima = {}
        self.sock.settimeout(timeout_job)
        mulai = time.perf_counter()
        protocol.kirim_pesan(self.sock, job, info_kirim)
        balasan = protocol.terima_pesan(self.sock, info_terima)
        rtt_ms = (time.perf_counter() - mulai) * 1000
        if balasan["command"] == "ERROR":
            raise PekerjaanGagal(balasan.get("reason", "worker mengirim ERROR tanpa alasan"))
        if balasan["command"] != "JOB_RESULT" or balasan.get("job_id") != job["job_id"]:
            raise protocol.ProtocolError("balasan pekerjaan tidak sesuai")
        if not isinstance(balasan.get("results"), list) or len(balasan["results"]) != len(job["tasks"]):
            raise protocol.ProtocolError("jumlah hasil tidak sama dengan jumlah tugas")
        balasan["rtt_ms"] = round(rtt_ms, 2)
        balasan["encode_ms"] = round(info_kirim["encode_ms"], 3)
        balasan["decode_ms"] = round(info_terima["decode_ms"], 3)
        balasan["byte_kirim"] = info_kirim["byte"]
        balasan["byte_terima"] = info_terima["byte"]
        return balasan

    def tutup_soket(self):
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def hentikan(self):
        if self.sock is None:
            return False
        berhasil = False
        try:
            self.sock.settimeout(10)
            protocol.kirim_pesan(self.sock, {"command": "STOP"})
            balasan = protocol.terima_pesan(self.sock)
            berhasil = balasan["command"] == "STOPPED"
        except (OSError, protocol.ProtocolError):
            berhasil = False
        finally:
            self.tutup_soket()
            self.hidup = False
        return berhasil


def jalankan_pass(daftar_tautan, kelompok, label, mode, proses, chunksize, timeout_job):
    keluaran = [None] * len(daftar_tautan)

    def kerja(posisi):
        tautan = daftar_tautan[posisi]
        tugas = kelompok[posisi]
        if not tugas:
            keluaran[posisi] = ("kosong", None)
            return
        job = {
            "command": "RUN_JOB",
            "job_id": f"{label}-{tautan.nama}",
            "mode": mode,
            "processes": proses,
            "chunksize": chunksize,
            "tasks": tugas,
        }
        try:
            keluaran[posisi] = ("ok", tautan.jalankan(job, timeout_job))
        except (OSError, protocol.ProtocolError, PekerjaanGagal) as galat:
            keluaran[posisi] = ("gagal", galat)

    daftar_thread = [threading.Thread(target=kerja, args=(i,)) for i in range(len(daftar_tautan))]
    for thread in daftar_thread:
        thread.start()
    for thread in daftar_thread:
        thread.join()
    return keluaran


def jalankan_pekerjaan(daftar_tautan, daftar_tugas, label, mode, proses, chunksize, timeout_job):
    aktif = [t for t in daftar_tautan if t.hidup]
    if not aktif:
        raise RuntimeError("tidak ada worker yang aktif")

    if mode == "sequential":
        proses = 1
    mulai = time.perf_counter()
    kelompok = bagi_tugas(daftar_tugas, len(aktif))
    balasan_worker = []
    kejadian = []
    tertunda = []

    keluaran = jalankan_pass(aktif, kelompok, label, mode, proses, chunksize, timeout_job)
    for tautan, tugas, (hasil_status, nilai) in zip(aktif, kelompok, keluaran):
        if hasil_status == "ok":
            balasan_worker.append(nilai)
        elif hasil_status == "gagal":
            tautan.tutup_soket()
            tautan.hidup = False
            tertunda.extend(tugas)
            kejadian.append(f"{tautan.nama} gagal ({nilai}); {len(tugas)} tugas dialihkan")

    ronde = 1
    while tertunda:
        pengganti = [t for t in daftar_tautan if t.hidup]
        if not pengganti or ronde > len(daftar_tautan):
            raise RuntimeError(f"{len(tertunda)} tugas tidak dapat diselesaikan karena tidak ada worker yang aktif")
        kelompok_baru = bagi_tugas(tertunda, len(pengganti))
        tertunda = []
        ronde += 1
        keluaran = jalankan_pass(pengganti, kelompok_baru, f"{label}-ulang{ronde}", mode, proses, chunksize, timeout_job)
        for tautan, tugas, (hasil_status, nilai) in zip(pengganti, kelompok_baru, keluaran):
            if hasil_status == "ok":
                balasan_worker.append(nilai)
            elif hasil_status == "gagal":
                tautan.tutup_soket()
                tautan.hidup = False
                tertunda.extend(tugas)
                kejadian.append(f"{tautan.nama} gagal ({nilai}); {len(tugas)} tugas dialihkan")

    semua = {}
    for balasan in balasan_worker:
        for item in balasan["results"]:
            semua[item["id"]] = item
    harapan = {tugas["id"] for tugas in daftar_tugas}
    if set(semua) != harapan:
        raise RuntimeError("hasil yang digabung tidak lengkap atau ada id yang tidak dikenal")
    hasil_urut = [semua[nomor] for nomor in sorted(semua)]
    total_ms = (time.perf_counter() - mulai) * 1000

    return {
        "label": label,
        "mode": mode,
        "processes": 1 if mode == "sequential" else proses,
        "chunksize": chunksize,
        "total_ms": round(total_ms, 2),
        "results": hasil_urut,
        "summary": scanner.ringkas(hasil_urut),
        "workers": [
            {
                "worker": b["worker"],
                "pid": b["pid"],
                "task_count": b["task_count"],
                "exec_time_ms": b["exec_time_ms"],
                "pool_startup_ms": b["pool_startup_ms"],
                "rtt_ms": b["rtt_ms"],
                "encode_ms": b["encode_ms"],
                "decode_ms": b["decode_ms"],
                "byte_kirim": b["byte_kirim"],
                "byte_terima": b["byte_terima"],
            }
            for b in balasan_worker
        ],
        "kejadian": kejadian,
    }


def peta_status(hasil):
    return {item["id"]: (item["host"], item["port"], item["status"]) for item in hasil["results"]}


def bandingkan(hasil_a, hasil_b):
    a = peta_status(hasil_a)
    b = peta_status(hasil_b)
    beda = [nomor for nomor in a if a[nomor] != b.get(nomor)]
    return len(a) - len(beda), len(a), beda


def cetak_laporan(judul, hasil, tampil_tabel):
    print(f"\n=== {judul} ===")
    print(f"Mode: {hasil['mode']}   Proses per worker: {hasil['processes']}   Chunksize: {hasil['chunksize']}")
    if tampil_tabel:
        print(f"{'No':>3}  {'Host':<12} {'Port':>5}  {'Status':<8} {'Respon(ms)':>10}  {'Timestamp':<23}  {'Worker':<9} {'PID':>6}")
        for item in hasil["results"]:
            print(f"{item['id'] + 1:>3}  {item['host']:<12} {item['port']:>5}  {item['status']:<8} {item['response_time_ms']:>10.1f}  {item['timestamp']:<23}  {item['worker']:<9} {item['pid']:>6}")
    ringkas = hasil["summary"]
    print(f"Ringkasan: OPEN {ringkas['OPEN']} | CLOSED {ringkas['CLOSED']} | TIMEOUT {ringkas['TIMEOUT']} | ERROR {ringkas['ERROR']} | total {len(hasil['results'])}")
    for w in hasil["workers"]:
        print(f"  {w['worker']}: {w['task_count']} target, eksekusi {w['exec_time_ms'] / 1000:.3f} detik, "
              f"round trip {w['rtt_ms'] / 1000:.3f} detik, startup pool {w['pool_startup_ms'] / 1000:.3f} detik, PID worker {w['pid']}")
    for catatan in hasil["kejadian"]:
        print(f"  Catatan: {catatan}")
    print(f"Waktu total di coordinator: {hasil['total_ms'] / 1000:.3f} detik")


def cetak_perbandingan(baris, proses):
    print("\n=== Perbandingan sequential dan parallel (2 worker, beban kerja sama) ===")
    print(f"{'Mode':<24} {'Proses/worker':>13} {'Waktu (detik)':>14} {'Speedup':>9} {'Efficiency':>11}")
    dasar = baris[0][1]
    for nama, waktu_ms, jumlah_proses in baris:
        speedup = dasar / waktu_ms
        efisiensi = speedup / jumlah_proses * 100
        print(f"{nama:<24} {jumlah_proses:>13} {waktu_ms / 1000:>14.3f} {speedup:>9.2f} {efisiensi:>10.0f}%")


def parse_alamat(teks):
    host, _, port = teks.rpartition(":")
    if not host or not port.isdigit():
        raise argparse.ArgumentTypeError(f"alamat worker harus berbentuk host:port, bukan {teks}")
    return host, int(port)


def main():
    parser = argparse.ArgumentParser(description="Coordinator scanner layanan")
    parser.add_argument("--workers", nargs="+", type=parse_alamat,
                        default=[(config.HOST, port) for port in config.PORT_WORKER])
    parser.add_argument("--targets", default=os.path.join(FOLDER, "targets.json"))
    parser.add_argument("--mode", choices=["sequential", "parallel", "compare"], default="parallel")
    parser.add_argument("--processes", type=int, default=2)
    parser.add_argument("--chunksize", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=3.0)
    parser.add_argument("--job-timeout", type=float, default=300.0)
    parser.add_argument("--json-out")
    parser.add_argument("--ringkas", action="store_true")
    parser.add_argument("--tanpa-stop", action="store_true")
    args = parser.parse_args()

    if not 1 <= args.processes <= 32:
        parser.error("--processes harus 1 sampai 32")
    if not 0 < args.timeout <= scanner.TIMEOUT_MAKS:
        parser.error(f"--timeout harus lebih dari 0 dan paling besar {scanner.TIMEOUT_MAKS}")

    daftar_valid, ditolak = muat_target(args.targets)
    print(f"Target dibaca dari {os.path.basename(args.targets)}: {len(daftar_valid)} valid, {len(ditolak)} ditolak")
    for urutan, alasan in ditolak:
        print(f"  entri ke-{urutan + 1} ditolak: {alasan}")
    if not daftar_valid:
        print("Tidak ada target valid untuk diperiksa.")
        return 1
    daftar_tugas = buat_tugas(daftar_valid, args.timeout)

    daftar_tautan = []
    for host, port in args.workers:
        tautan = TautanWorker(host, port)
        try:
            tautan.hubungkan()
            print(f"Terhubung ke {tautan.nama} ({tautan.alamat})")
            daftar_tautan.append(tautan)
        except ConnectionError as galat:
            print(f"Peringatan: {galat}")

    kode_keluar = 0
    try:
        if not daftar_tautan:
            print("Tidak ada worker yang dapat dihubungi. Jalankan worker.py terlebih dahulu.")
            return 1

        tabel = not args.ringkas
        keluaran = {}
        if args.mode in ("sequential", "parallel"):
            hasil = jalankan_pekerjaan(daftar_tautan, daftar_tugas, args.mode, args.mode, args.processes, args.chunksize, args.job_timeout)
            cetak_laporan(f"Laporan Ketersediaan Layanan ({args.mode})", hasil, tabel)
            keluaran = {"hasil": [hasil]}
        else:
            seq = jalankan_pekerjaan(daftar_tautan, daftar_tugas, "seq", "sequential", 1, 1, args.job_timeout)
            cetak_laporan("Laporan Ketersediaan Layanan (sequential)", seq, tabel)
            par1 = jalankan_pekerjaan(daftar_tautan, daftar_tugas, "par1", "parallel", args.processes, args.chunksize, args.job_timeout)
            cetak_laporan("Laporan Ketersediaan Layanan (parallel, pool baru)", par1, False)
            par2 = jalankan_pekerjaan(daftar_tautan, daftar_tugas, "par2", "parallel", args.processes, args.chunksize, args.job_timeout)
            cetak_laporan("Laporan Ketersediaan Layanan (parallel, pool sudah hangat)", par2, False)

            sama1, total, beda1 = bandingkan(seq, par1)
            sama2, _, beda2 = bandingkan(seq, par2)
            konsisten = not beda1 and not beda2
            print(f"\nKonsistensi hasil: sequential vs parallel pertama {sama1}/{total} sama, "
                  f"sequential vs parallel kedua {sama2}/{total} sama -> {'KONSISTEN' if konsisten else 'TIDAK KONSISTEN'}")
            cetak_perbandingan([
                ("Sequential", seq["total_ms"], 1),
                ("Parallel (pool baru)", par1["total_ms"], args.processes),
                ("Parallel (pool hangat)", par2["total_ms"], args.processes),
            ], args.processes)
            if not konsisten:
                kode_keluar = 2
            keluaran = {"hasil": [seq, par1, par2], "konsisten": konsisten}

        if args.json_out:
            with open(args.json_out, "w", encoding="utf-8") as berkas:
                json.dump(keluaran, berkas, indent=1)
            print(f"\nHasil lengkap disimpan di {args.json_out}")
    except (RuntimeError, OSError, protocol.ProtocolError) as galat:
        print(f"Kesalahan: {galat}")
        kode_keluar = 1
    finally:
        if not args.tanpa_stop:
            for tautan in daftar_tautan:
                nama = tautan.nama
                berhasil = tautan.hentikan()
                print(f"STOP ke {nama}: {'dikonfirmasi' if berhasil else 'tidak ada konfirmasi'}")
        else:
            for tautan in daftar_tautan:
                tautan.tutup_soket()
    return kode_keluar


if __name__ == "__main__":
    sys.exit(main())
