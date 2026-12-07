import argparse
import os
import socket
import sys
import threading
import time

import config


def layani_open(koneksi, jeda):
    try:
        koneksi.settimeout(5)
        koneksi.recv(256)
        time.sleep(jeda)
        koneksi.sendall(b"PONG\n")
    except OSError:
        pass
    finally:
        koneksi.close()


def layani_silent(koneksi):
    try:
        koneksi.settimeout(30)
        while koneksi.recv(256):
            pass
    except OSError:
        pass
    finally:
        koneksi.close()


def layani_closer(koneksi):
    koneksi.close()


def buka_port(host, port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if os.name != "nt":
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, port))
    sock.listen(128)
    return sock


def dengarkan(sock, penangan):
    while True:
        try:
            koneksi, _ = sock.accept()
        except OSError:
            return
        threading.Thread(target=penangan, args=(koneksi,), daemon=True).start()


def main():
    parser = argparse.ArgumentParser(description="Layanan tiruan untuk pengujian scanner")
    parser.add_argument("--host", default=config.HOST)
    args = parser.parse_args()

    rencana = []
    for port in config.PORT_OPEN:
        jeda = config.jeda_open(port)
        rencana.append((port, lambda k, j=jeda: layani_open(k, j)))
    for port in config.PORT_SILENT:
        rencana.append((port, layani_silent))
    for port in config.PORT_CLOSER:
        rencana.append((port, layani_closer))

    daftar_soket = []
    try:
        for port, penangan in rencana:
            sock = buka_port(args.host, port)
            daftar_soket.append(sock)
            threading.Thread(target=dengarkan, args=(sock, penangan), daemon=True).start()
    except OSError as galat:
        print(f"Gagal membuka port layanan tiruan: {galat}", flush=True)
        for sock in daftar_soket:
            sock.close()
        sys.exit(1)

    print(f"Layanan tiruan aktif di {args.host}", flush=True)
    print(f"  OPEN    : {len(config.PORT_OPEN)} port ({config.PORT_OPEN[0]}-{config.PORT_OPEN[-1]}), membalas setelah 20/50/100/200 ms", flush=True)
    print(f"  TIMEOUT : {len(config.PORT_SILENT)} port ({config.PORT_SILENT[0]}-{config.PORT_SILENT[-1]}), menerima koneksi tetapi tidak membalas", flush=True)
    print(f"  ERROR   : {len(config.PORT_CLOSER)} port ({config.PORT_CLOSER[0]}-{config.PORT_CLOSER[-1]}), menerima lalu langsung menutup koneksi", flush=True)
    print(f"  CLOSED  : {len(config.PORT_CLOSED)} port ({config.PORT_CLOSED[0]}-{config.PORT_CLOSED[-1]}), sengaja tidak dibuka", flush=True)
    print("Tekan Ctrl+C untuk menghentikan.", flush=True)

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Layanan tiruan dihentikan.", flush=True)
    finally:
        for sock in daftar_soket:
            sock.close()


if __name__ == "__main__":
    main()
