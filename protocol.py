import json
import socket
import struct
import time

MAKS_UKURAN = 4 * 1024 * 1024
PANJANG_HEADER = 4


class ProtocolError(Exception):
    pass


class PesanTidakValid(ProtocolError):
    pass


class KoneksiTertutup(ConnectionError):
    pass


def baca_tepat(sock, jumlah):
    potongan = []
    sisa = jumlah
    while sisa > 0:
        data = sock.recv(min(sisa, 65536))
        if not data:
            raise KoneksiTertutup("koneksi ditutup oleh pihak lain")
        potongan.append(data)
        sisa -= len(data)
    return b"".join(potongan)


def kirim_pesan(sock, pesan, info=None):
    mulai = time.perf_counter()
    isi = json.dumps(pesan, separators=(",", ":")).encode("utf-8")
    if len(isi) > MAKS_UKURAN:
        raise ProtocolError("pesan melebihi batas ukuran")
    data = struct.pack(">I", len(isi)) + isi
    if info is not None:
        info["encode_ms"] = (time.perf_counter() - mulai) * 1000
        info["byte"] = len(data)
    sock.sendall(data)


def terima_pesan(sock, info=None):
    header = baca_tepat(sock, PANJANG_HEADER)
    (panjang,) = struct.unpack(">I", header)
    if panjang == 0 or panjang > MAKS_UKURAN:
        raise ProtocolError(f"panjang pesan tidak valid: {panjang}")
    isi = baca_tepat(sock, panjang)
    mulai = time.perf_counter()
    try:
        pesan = json.loads(isi.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as galat:
        raise PesanTidakValid(f"isi pesan bukan JSON yang valid: {galat}")
    if info is not None:
        info["decode_ms"] = (time.perf_counter() - mulai) * 1000
        info["byte"] = PANJANG_HEADER + panjang
    if not isinstance(pesan, dict) or not isinstance(pesan.get("command"), str):
        raise PesanTidakValid("pesan harus berupa objek JSON dengan field command")
    return pesan


def buat_galat(alasan):
    return {"command": "ERROR", "reason": alasan}
