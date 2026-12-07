import argparse
import multiprocessing
import os
import socket
import time

import config
import protocol
import scanner

BATAS_TUGAS = 10000
BATAS_PROSES = 32
BATAS_CHUNK = 1000


def validasi_job(pesan):
    mode = pesan.get("mode")
    if mode not in ("sequential", "parallel"):
        raise ValueError("mode harus sequential atau parallel")

    proses = pesan.get("processes", 1)
    if not isinstance(proses, int) or isinstance(proses, bool) or not 1 <= proses <= BATAS_PROSES:
        raise ValueError(f"processes harus bilangan bulat 1 sampai {BATAS_PROSES}")

    chunk = pesan.get("chunksize", 1)
    if not isinstance(chunk, int) or isinstance(chunk, bool) or not 1 <= chunk <= BATAS_CHUNK:
        raise ValueError(f"chunksize harus bilangan bulat 1 sampai {BATAS_CHUNK}")

    daftar_tugas = pesan.get("tasks")
    if not isinstance(daftar_tugas, list) or not 1 <= len(daftar_tugas) <= BATAS_TUGAS:
        raise ValueError(f"tasks harus berupa daftar berisi 1 sampai {BATAS_TUGAS} tugas")
    for tugas in daftar_tugas:
        alasan = scanner.validasi_tugas(tugas)
        if alasan:
            raise ValueError(alasan)

    return mode, proses, chunk, daftar_tugas


class Worker:
    def __init__(self, nama, host, port, proses_awal, lazy, idle):
        self.nama = nama
        self.host = host
        self.port = port
        self.proses_awal = proses_awal
        self.lazy = lazy
        self.idle = idle
        self.konteks = multiprocessing.get_context("spawn")
        self.kumpulan = {}
        self.soket_server = None

    def catat(self, teks):
        print(f"{scanner.waktu_sekarang()} [{self.nama}] {teks}", flush=True)

    def ambil_pool(self, jumlah):
        if jumlah in self.kumpulan:
            return self.kumpulan[jumlah], 0.0
        mulai = time.perf_counter()
        pool = self.konteks.Pool(processes=jumlah)
        pool.map(scanner.pemanasan, [0.05] * (2 * jumlah), chunksize=1)
        lama_ms = (time.perf_counter() - mulai) * 1000
        self.kumpulan[jumlah] = pool
        self.catat(f"process pool dibuat: {jumlah} proses, startup {lama_ms:.1f} ms")
        return pool, lama_ms

    def buang_pool(self, jumlah):
        pool = self.kumpulan.pop(jumlah, None)
        if pool is not None:
            pool.terminate()
            pool.join()

    def tutup_semua_pool(self, paksa=False):
        for jumlah in list(self.kumpulan):
            pool = self.kumpulan.pop(jumlah)
            if paksa:
                pool.terminate()
                pool.join()
            else:
                try:
                    pool.close()
                    pool.join()
                except Exception:
                    pool.terminate()
                    pool.join()
            self.catat(f"process pool {jumlah} proses dihentikan")

    def jalankan_job(self, pesan, parameter):
        mode, proses, chunk, daftar_tugas = parameter
        startup_ms = 0.0
        pool_dipakai = None
        try:
            if mode == "sequential":
                proses = 1
                mulai = time.perf_counter()
                hasil = scanner.jalankan_sequential(daftar_tugas)
            else:
                pool_dipakai = proses
                pool, startup_ms = self.ambil_pool(proses)
                mulai = time.perf_counter()
                hasil = pool.map(scanner.periksa_tugas, daftar_tugas, chunksize=chunk)
            exec_ms = (time.perf_counter() - mulai) * 1000
        except Exception:
            if pool_dipakai is not None:
                self.buang_pool(pool_dipakai)
            raise

        for item in hasil:
            item["worker"] = self.nama
        return {
            "command": "JOB_RESULT",
            "job_id": pesan.get("job_id"),
            "worker": self.nama,
            "pid": os.getpid(),
            "mode": mode,
            "processes": proses,
            "chunksize": chunk,
            "task_count": len(daftar_tugas),
            "exec_time_ms": round(exec_ms, 2),
            "pool_startup_ms": round(startup_ms, 2),
            "summary": scanner.ringkas(hasil),
            "results": hasil,
        }

    def kirim_galat(self, koneksi, alasan):
        self.catat(f"mengirim ERROR: {alasan}")
        try:
            protocol.kirim_pesan(koneksi, protocol.buat_galat(alasan))
        except OSError:
            pass

    def layani_koneksi(self, koneksi, alamat):
        koneksi.settimeout(self.idle)
        while True:
            try:
                pesan = protocol.terima_pesan(koneksi)
            except protocol.PesanTidakValid as galat:
                self.kirim_galat(koneksi, str(galat))
                continue
            except protocol.ProtocolError as galat:
                self.kirim_galat(koneksi, str(galat))
                return False
            except protocol.KoneksiTertutup:
                self.catat(f"koneksi dari {alamat[0]}:{alamat[1]} ditutup")
                return False
            except socket.timeout:
                self.catat(f"koneksi dari {alamat[0]}:{alamat[1]} diputus karena tidak ada pesan selama {self.idle} detik")
                return False
            except OSError as galat:
                self.catat(f"kesalahan koneksi: {galat}")
                return False

            perintah = pesan["command"]
            try:
                if perintah == "PING":
                    protocol.kirim_pesan(koneksi, {"command": "PONG", "worker": self.nama, "pid": os.getpid()})
                elif perintah == "RUN_JOB":
                    tugas_masuk = pesan.get("tasks")
                    jumlah_tugas = len(tugas_masuk) if isinstance(tugas_masuk, list) else 0
                    self.catat(f"menerima RUN_JOB {pesan.get('job_id')}: {jumlah_tugas} tugas, mode {pesan.get('mode')}, proses {pesan.get('processes')}")
                    try:
                        parameter = validasi_job(pesan)
                    except ValueError as galat:
                        self.kirim_galat(koneksi, f"pekerjaan tidak valid: {galat}")
                        continue
                    try:
                        balasan = self.jalankan_job(pesan, parameter)
                    except Exception as galat:
                        self.kirim_galat(koneksi, f"kesalahan saat menjalankan pekerjaan: {galat!r}")
                        continue
                    protocol.kirim_pesan(koneksi, balasan)
                    self.catat(f"JOB_RESULT {balasan['job_id']} terkirim: exec {balasan['exec_time_ms']:.1f} ms, ringkasan {balasan['summary']}")
                elif perintah == "STOP":
                    self.catat("menerima STOP")
                    self.tutup_semua_pool()
                    protocol.kirim_pesan(koneksi, {"command": "STOPPED", "worker": self.nama})
                    return True
                else:
                    self.kirim_galat(koneksi, f"perintah tidak dikenal: {perintah}")
            except OSError as galat:
                self.catat(f"gagal mengirim balasan: {galat}")
                return False

    def jalankan(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if os.name != "nt":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((self.host, self.port))
        except OSError as galat:
            self.catat(f"gagal bind ke {self.host}:{self.port}: {galat}")
            sock.close()
            return 1
        sock.listen()
        self.soket_server = sock

        try:
            if not self.lazy:
                self.ambil_pool(self.proses_awal)
            self.catat(f"siap menerima pekerjaan di {self.host}:{self.port}, PID {os.getpid()}")
            berhenti = False
            while not berhenti:
                koneksi, alamat = sock.accept()
                self.catat(f"coordinator terhubung dari {alamat[0]}:{alamat[1]}")
                try:
                    berhenti = self.layani_koneksi(koneksi, alamat)
                finally:
                    koneksi.close()
        except KeyboardInterrupt:
            self.catat("dihentikan dengan Ctrl+C")
            self.tutup_semua_pool(paksa=True)
        finally:
            sock.close()
            self.tutup_semua_pool()
        self.catat("worker berhenti")
        return 0


def main():
    parser = argparse.ArgumentParser(description="Worker scanner layanan")
    parser.add_argument("--name", default="Worker-1")
    parser.add_argument("--host", default=config.HOST)
    parser.add_argument("--port", type=int, default=config.PORT_WORKER[0])
    parser.add_argument("--processes", type=int, default=2)
    parser.add_argument("--lazy", action="store_true")
    parser.add_argument("--idle", type=float, default=300.0)
    args = parser.parse_args()
    if not 1 <= args.processes <= BATAS_PROSES:
        parser.error(f"--processes harus 1 sampai {BATAS_PROSES}")
    worker = Worker(args.name, args.host, args.port, args.processes, args.lazy, args.idle)
    raise SystemExit(worker.jalankan())


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
