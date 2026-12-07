import argparse
import os
import socket
import subprocess
import sys
import time

import config

FOLDER = os.path.dirname(os.path.abspath(__file__))
PORT_WORKER = config.PORT_WORKER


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


def main():
    parser = argparse.ArgumentParser(description="Menjalankan layanan tiruan, dua worker, dan coordinator sekaligus")
    parser.add_argument("--mode", choices=["sequential", "parallel", "compare"], default="compare")
    parser.add_argument("--processes", type=int, default=4)
    parser.add_argument("--tabel", action="store_true")
    args = parser.parse_args()

    for port in PORT_WORKER:
        if port_terbuka(port):
            print(f"Port {port} sudah dipakai. Tutup worker lama lalu ulangi.")
            return 1

    if not os.path.exists(os.path.join(FOLDER, "targets.json")):
        subprocess.run([sys.executable, os.path.join(FOLDER, "make_targets.py")], cwd=FOLDER, check=True)

    layanan = None
    daftar_worker = []
    berkas_log = []
    kode = 1
    try:
        if not port_terbuka(config.PORT_OPEN[0]):
            layanan = subprocess.Popen([sys.executable, os.path.join(FOLDER, "services.py")], cwd=FOLDER,
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if not tunggu_port(config.PORT_OPEN[0]):
                print("Layanan tiruan tidak berhasil dijalankan.")
                return 1
            print("Layanan tiruan aktif.")
        else:
            print("Layanan tiruan sudah aktif, dipakai ulang.")

        for nomor, port in enumerate(PORT_WORKER, start=1):
            nama = f"Worker-{nomor}"
            log = open(os.path.join(FOLDER, f"log_{nama}.txt"), "w", encoding="utf-8")
            berkas_log.append((nama, log.name))
            anak = subprocess.Popen([sys.executable, os.path.join(FOLDER, "worker.py"), "--name", nama, "--port", str(port),
                                     "--processes", str(args.processes), "--lazy"], cwd=FOLDER, stdout=log, stderr=subprocess.STDOUT)
            daftar_worker.append((anak, log))
        for port in PORT_WORKER:
            if not tunggu_port(port):
                print(f"Worker di port {port} tidak berhasil dijalankan, lihat file log_Worker-*.txt.")
                return 1
        print(f"{len(daftar_worker)} worker aktif (port {PORT_WORKER[0]} dan {PORT_WORKER[1]}), menjalankan coordinator ...")

        perintah = [sys.executable, os.path.join(FOLDER, "coordinator.py"), "--mode", args.mode, "--processes", str(args.processes)]
        if not args.tabel:
            perintah.append("--ringkas")
        kode = subprocess.run(perintah, cwd=FOLDER).returncode

        for anak, log in daftar_worker:
            try:
                anak.wait(timeout=15)
            except subprocess.TimeoutExpired:
                anak.kill()
                anak.wait()
    finally:
        for anak, log in daftar_worker:
            if anak.poll() is None:
                anak.kill()
                anak.wait()
            log.close()
        if layanan is not None:
            layanan.terminate()
            layanan.wait()

    for nama, jalur in berkas_log:
        print(f"\n=== Log {nama} ===")
        with open(jalur, "r", encoding="utf-8") as berkas:
            print(berkas.read().rstrip())
    return kode


if __name__ == "__main__":
    sys.exit(main())
