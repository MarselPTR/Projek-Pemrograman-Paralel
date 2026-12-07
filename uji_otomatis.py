import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

import config
import protocol

FOLDER = os.path.dirname(os.path.abspath(__file__))
PORT_A = 6201
PORT_B = 6202
PORT_MATI = 6299
TEMP = tempfile.mkdtemp(prefix="uji_scanner_")
DAFTAR_PROSES = []


def port_terbuka(port):
    try:
        with socket.create_connection((config.HOST, port), timeout=0.5):
            return True
    except OSError:
        return False


def tunggu_port(port, batas=25.0):
    akhir = time.time() + batas
    while time.time() < akhir:
        if port_terbuka(port):
            return True
        time.sleep(0.2)
    return False


def mulai_worker(nama, port, proses=2, lazy=False):
    log = open(os.path.join(TEMP, f"{nama}_{port}.log"), "w", encoding="utf-8")
    perintah = [sys.executable, os.path.join(FOLDER, "worker.py"), "--name", nama, "--port", str(port), "--processes", str(proses)]
    if lazy:
        perintah.append("--lazy")
    anak = subprocess.Popen(perintah, cwd=FOLDER, stdout=log, stderr=subprocess.STDOUT)
    anak.log_path = log.name
    DAFTAR_PROSES.append(anak)
    if not tunggu_port(port):
        raise RuntimeError(f"{nama} tidak siap di port {port}")
    return anak


def baca_log(anak):
    with open(anak.log_path, "r", encoding="utf-8") as berkas:
        return berkas.read()


def tunggu_selesai(anak, batas=20.0):
    try:
        return anak.wait(timeout=batas)
    except subprocess.TimeoutExpired:
        return None


def jalankan_coordinator(argumen, batas=180):
    hasil = subprocess.run([sys.executable, os.path.join(FOLDER, "coordinator.py")] + argumen,
                           capture_output=True, text=True, timeout=batas, cwd=FOLDER)
    return hasil.returncode, hasil.stdout + hasil.stderr


def muat_json(nama):
    with open(os.path.join(TEMP, nama), "r", encoding="utf-8") as berkas:
        return json.load(berkas)


def kirim_mentah(sock, isi):
    sock.sendall(struct.pack(">I", len(isi)) + isi)


def uji_status_dan_konsistensi():
    a = mulai_worker("Worker-1", PORT_A)
    b = mulai_worker("Worker-2", PORT_B)
    kode, keluaran = jalankan_coordinator(
        ["--workers", f"127.0.0.1:{PORT_A}", f"127.0.0.1:{PORT_B}", "--mode", "compare", "--processes", "2",
         "--ringkas", "--json-out", os.path.join(TEMP, "compare.json")])
    data = muat_json("compare.json")
    masalah = []
    if kode != 0 or not data["konsisten"]:
        masalah.append("hasil sequential dan parallel tidak konsisten")
    for hasil in data["hasil"]:
        if len(hasil["results"]) != 42:
            masalah.append(f"{hasil['label']}: jumlah hasil {len(hasil['results'])}, seharusnya 42")
        for item in hasil["results"]:
            if item["status"] != config.status_harapan(item["port"]):
                masalah.append(f"{hasil['label']}: port {item['port']} berstatus {item['status']}, seharusnya {config.status_harapan(item['port'])}")
        if {w["worker"] for w in hasil["workers"]} != {"Worker-1", "Worker-2"}:
            masalah.append(f"{hasil['label']}: tidak semua worker dipakai")
        if any("pid" not in item or "timestamp" not in item or "response_time_ms" not in item for item in hasil["results"]):
            masalah.append(f"{hasil['label']}: ada hasil tanpa pid, timestamp, atau response_time_ms")
    par = data["hasil"][2]
    pid_proses = {item["pid"] for item in par["results"]}
    if len(pid_proses) < 4:
        masalah.append(f"parallel memakai {len(pid_proses)} PID proses, seharusnya minimal 4 (2 worker x 2 proses)")
    kode_a = tunggu_selesai(a)
    kode_b = tunggu_selesai(b)
    if kode_a != 0 or kode_b != 0:
        masalah.append(f"worker tidak berhenti normal setelah STOP (kode {kode_a}, {kode_b})")
    if port_terbuka(PORT_A) or port_terbuka(PORT_B):
        masalah.append("port worker masih terbuka setelah STOP")
    for anak in (a, b):
        log = baca_log(anak)
        if "process pool 2 proses dihentikan" not in log or "worker berhenti" not in log:
            masalah.append("log worker tidak mencatat penghentian process pool")
    return not masalah, "; ".join(masalah) or f"42 status sesuai harapan pada 3 pekerjaan, {len(pid_proses)} PID proses berbeda, STOP bersih"


def uji_pesan_tidak_valid():
    worker = mulai_worker("Worker-1", PORT_A, lazy=True)
    masalah = []

    def baru():
        s = socket.create_connection((config.HOST, PORT_A), timeout=5)
        s.settimeout(5)
        return s

    def periksa_galat(balasan, kata, nama):
        if balasan.get("command") != "ERROR" or kata not in balasan.get("reason", ""):
            masalah.append(f"{nama}: balasan {balasan}")

    s = baru()
    kirim_mentah(s, b"{bukan json")
    periksa_galat(protocol.terima_pesan(s), "JSON", "JSON rusak")
    protocol.kirim_pesan(s, {"foo": 1})
    periksa_galat(protocol.terima_pesan(s), "command", "tanpa command")
    protocol.kirim_pesan(s, {"command": "HAPUS"})
    periksa_galat(protocol.terima_pesan(s), "tidak dikenal", "perintah asing")
    protocol.kirim_pesan(s, {"command": "RUN_JOB", "job_id": "x", "mode": "parallel", "processes": 2,
                             "tasks": [{"command": "CHECK_SERVICE", "id": 0, "host": config.HOST, "port": 70000, "timeout": 1}]})
    periksa_galat(protocol.terima_pesan(s), "port", "port di luar rentang")
    protocol.kirim_pesan(s, {"command": "RUN_JOB", "job_id": "x", "mode": "parallel", "processes": 2, "tasks": 5})
    periksa_galat(protocol.terima_pesan(s), "tasks", "tasks bukan daftar")
    protocol.kirim_pesan(s, {"command": "RUN_JOB", "job_id": "x", "mode": "acak", "processes": 2, "tasks": []})
    periksa_galat(protocol.terima_pesan(s), "mode", "mode tidak dikenal")
    protocol.kirim_pesan(s, {"command": "PING"})
    if protocol.terima_pesan(s).get("command") != "PONG":
        masalah.append("koneksi tidak bisa dipakai lagi setelah pesan tidak valid")
    s.close()

    s = baru()
    s.sendall(struct.pack(">I", 0xFFFFFFFF))
    periksa_galat(protocol.terima_pesan(s), "panjang", "header ukuran berlebihan")
    try:
        if s.recv(1) != b"":
            masalah.append("koneksi dengan header rusak tidak ditutup")
    except OSError:
        pass
    s.close()

    s = baru()
    s.sendall(b"\x00\x00")
    s.close()

    s = baru()
    protocol.kirim_pesan(s, {"command": "PING"})
    if protocol.terima_pesan(s).get("command") != "PONG":
        masalah.append("worker tidak merespons setelah koneksi putus di tengah pesan")
    protocol.kirim_pesan(s, {"command": "STOP"})
    if protocol.terima_pesan(s).get("command") != "STOPPED":
        masalah.append("STOP tidak dikonfirmasi")
    s.close()
    if tunggu_selesai(worker) != 0:
        masalah.append("worker tidak berhenti setelah STOP")
    return not masalah, "; ".join(masalah) or "JSON rusak, tanpa command, perintah asing, tugas tidak valid, header rusak, dan koneksi putus semuanya ditangani; worker tetap hidup sampai STOP"


def uji_target_tidak_valid():
    worker = mulai_worker("Worker-1", PORT_A)
    kode, keluaran = jalankan_coordinator(
        ["--workers", f"127.0.0.1:{PORT_A}", "--targets", os.path.join(FOLDER, "targets_tidak_valid.json"),
         "--mode", "sequential", "--ringkas", "--json-out", os.path.join(TEMP, "tidak_valid.json")])
    data = muat_json("tidak_valid.json")["hasil"][0]
    masalah = []
    if "4 valid, 6 ditolak" not in keluaran:
        masalah.append("ringkasan target valid dan ditolak tidak sesuai")
    status = {item["port"]: item["status"] for item in data["results"]}
    harapan = {20001: "OPEN", 20005: "OPEN", 20201: "ERROR", 20301: "CLOSED"}
    if status != harapan:
        masalah.append(f"status {status} tidak sama dengan {harapan}")
    tunggu_selesai(worker)
    return not masalah, "; ".join(masalah) or "6 entri salah ditolak dengan alasan, 4 entri valid tetap diperiksa"


def uji_worker_tidak_ada():
    worker = mulai_worker("Worker-1", PORT_A)
    kode, keluaran = jalankan_coordinator(
        ["--workers", f"127.0.0.1:{PORT_A}", f"127.0.0.1:{PORT_MATI}", "--targets", os.path.join(FOLDER, "targets_tidak_valid.json"),
         "--mode", "parallel", "--processes", "2", "--ringkas", "--json-out", os.path.join(TEMP, "satu_worker.json")])
    data = muat_json("satu_worker.json")["hasil"][0]
    masalah = []
    if "tidak bisa terhubung" not in keluaran:
        masalah.append("tidak ada peringatan untuk worker yang tidak dapat dihubungi")
    if len(data["results"]) != 4 or {w["worker"] for w in data["workers"]} != {"Worker-1"}:
        masalah.append("pekerjaan tidak diselesaikan oleh worker yang tersisa")
    tunggu_selesai(worker)

    kode2, keluaran2 = jalankan_coordinator(
        ["--workers", f"127.0.0.1:{PORT_MATI}", "--targets", os.path.join(FOLDER, "targets_tidak_valid.json"), "--mode", "sequential"])
    if kode2 == 0 or "Tidak ada worker" not in keluaran2:
        masalah.append("coordinator tidak melaporkan kegagalan ketika semua worker mati")
    return not masalah, "; ".join(masalah) or "worker yang tidak ada dilewati, pekerjaan selesai di worker lain; tanpa worker sama sekali coordinator berhenti dengan pesan jelas"


def uji_worker_mati_saat_bekerja():
    a = mulai_worker("Worker-1", PORT_A)
    b = mulai_worker("Worker-2", PORT_B)
    keluaran_file = os.path.join(TEMP, "mati_saat_bekerja.txt")
    with open(keluaran_file, "w", encoding="utf-8") as berkas:
        coord = subprocess.Popen([sys.executable, os.path.join(FOLDER, "coordinator.py"), "--workers", f"127.0.0.1:{PORT_A}", f"127.0.0.1:{PORT_B}",
                                  "--mode", "parallel", "--processes", "2", "--ringkas", "--json-out", os.path.join(TEMP, "mati.json")],
                                 cwd=FOLDER, stdout=berkas, stderr=subprocess.STDOUT)
        time.sleep(1.5)
        b.kill()
        b.wait()
        try:
            coord.wait(timeout=90)
        except subprocess.TimeoutExpired:
            coord.kill()
    with open(keluaran_file, "r", encoding="utf-8") as berkas:
        teks = berkas.read()
    masalah = []
    data = muat_json("mati.json")["hasil"][0]
    if len(data["results"]) != 42:
        masalah.append(f"hanya {len(data['results'])} dari 42 hasil terkumpul")
    for item in data["results"]:
        if item["status"] != config.status_harapan(item["port"]):
            masalah.append(f"port {item['port']} berstatus {item['status']}")
            break
    if "dialihkan" not in teks:
        masalah.append("tidak ada catatan pengalihan tugas")
    if {item["worker"] for item in data["results"]} != {"Worker-1"}:
        masalah.append("seluruh hasil seharusnya berasal dari Worker-1")
    tunggu_selesai(a)
    return not masalah, "; ".join(masalah) or "Worker-2 dimatikan paksa saat bekerja, 21 tugasnya dialihkan ke Worker-1, 42 hasil lengkap dan benar"


def bersihkan():
    for anak in DAFTAR_PROSES:
        if anak.poll() is None:
            anak.kill()
            anak.wait()


def main():
    layanan = None
    if not port_terbuka(config.PORT_OPEN[0]):
        layanan = subprocess.Popen([sys.executable, os.path.join(FOLDER, "services.py")], cwd=FOLDER,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if not tunggu_port(config.PORT_OPEN[0]):
            print("Layanan tiruan tidak berhasil dijalankan.")
            return 1
    for nomor in (PORT_A, PORT_B):
        if port_terbuka(nomor):
            print(f"Port {nomor} sudah dipakai. Tutup program yang memakainya lalu ulangi.")
            return 1

    skenario = [
        ("T1  Status sesuai, sequential = parallel, STOP bersih", uji_status_dan_konsistensi),
        ("T2  Pesan tidak valid dan koneksi rusak", uji_pesan_tidak_valid),
        ("T3  Target tidak valid pada daftar pekerjaan", uji_target_tidak_valid),
        ("T4  Worker tidak dapat dihubungi", uji_worker_tidak_ada),
        ("T5  Worker mati saat sedang bekerja", uji_worker_mati_saat_bekerja),
    ]
    lulus = 0
    try:
        for nama, fungsi in skenario:
            mulai = time.perf_counter()
            try:
                ok, keterangan = fungsi()
            except Exception as galat:
                ok, keterangan = False, f"pengecualian {type(galat).__name__}: {galat}"
            lulus += 1 if ok else 0
            print(f"[{'LULUS' if ok else 'GAGAL'}] {nama} ({time.perf_counter() - mulai:.1f} detik)", flush=True)
            print(f"        {keterangan}", flush=True)
            bersihkan()
    finally:
        bersihkan()
        if layanan is not None:
            layanan.terminate()
            layanan.wait()
    print(f"\nHasil: {lulus}/{len(skenario)} skenario lulus")
    return 0 if lulus == len(skenario) else 1


if __name__ == "__main__":
    sys.exit(main())
