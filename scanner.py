import os
import socket
import time
from datetime import datetime

STATUS_VALID = ("OPEN", "CLOSED", "TIMEOUT", "ERROR")
PESAN_PROBE = b"PING\n"
TIMEOUT_MAKS = 60


def waktu_sekarang():
    sekarang = datetime.now()
    return sekarang.strftime("%Y-%m-%d %H:%M:%S.") + f"{sekarang.microsecond // 1000:03d}"


def adalah_angka(nilai):
    return isinstance(nilai, (int, float)) and not isinstance(nilai, bool)


def validasi_target(host, port, timeout, probe):
    if not isinstance(host, str) or not host.strip() or len(host) > 253:
        return "host harus berupa teks tidak kosong"
    if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
        return "port harus bilangan bulat 1 sampai 65535"
    if not adalah_angka(timeout) or not 0 < timeout <= TIMEOUT_MAKS:
        return f"timeout harus angka lebih dari 0 dan paling besar {TIMEOUT_MAKS}"
    if probe is not None and not isinstance(probe, bool):
        return "probe harus true atau false"
    return None


def validasi_tugas(tugas):
    if not isinstance(tugas, dict):
        return "tugas harus berupa objek"
    if tugas.get("command") != "CHECK_SERVICE":
        return "command tugas harus CHECK_SERVICE"
    nomor = tugas.get("id")
    if not isinstance(nomor, int) or isinstance(nomor, bool):
        return "id tugas harus bilangan bulat"
    return validasi_target(tugas.get("host"), tugas.get("port"), tugas.get("timeout"), tugas.get("probe"))


def periksa_layanan(host, port, timeout, probe):
    mulai = time.perf_counter()
    batas = mulai + timeout
    sock = None
    status = "ERROR"
    detail = ""
    try:
        sock = socket.create_connection((host, port), timeout=timeout)
        if probe:
            sisa = batas - time.perf_counter()
            if sisa <= 0:
                raise socket.timeout()
            sock.settimeout(sisa)
            sock.sendall(PESAN_PROBE)
            balasan = sock.recv(256)
            if balasan:
                status = "OPEN"
            else:
                detail = "koneksi ditutup server tanpa balasan"
        else:
            status = "OPEN"
    except ConnectionRefusedError:
        status = "CLOSED"
        detail = "koneksi ditolak"
    except socket.timeout:
        status = "TIMEOUT"
        detail = "tidak ada respons sampai batas waktu"
    except OSError as galat:
        status = "ERROR"
        detail = f"{type(galat).__name__}: {galat}"
    finally:
        if sock is not None:
            sock.close()
    lama_ms = round((time.perf_counter() - mulai) * 1000, 1)
    return status, lama_ms, detail


def periksa_tugas(tugas):
    probe = tugas.get("probe")
    status, lama_ms, detail = periksa_layanan(
        tugas["host"], tugas["port"], tugas["timeout"], True if probe is None else probe
    )
    hasil = {
        "id": tugas["id"],
        "host": tugas["host"],
        "port": tugas["port"],
        "status": status,
        "response_time_ms": lama_ms,
        "timestamp": waktu_sekarang(),
        "pid": os.getpid(),
    }
    if detail:
        hasil["detail"] = detail
    return hasil


def pemanasan(jeda):
    time.sleep(jeda)
    return os.getpid()


def jalankan_sequential(daftar_tugas):
    return [periksa_tugas(tugas) for tugas in daftar_tugas]


def ringkas(daftar_hasil):
    jumlah = {status: 0 for status in STATUS_VALID}
    for hasil in daftar_hasil:
        jumlah[hasil["status"]] += 1
    return jumlah
