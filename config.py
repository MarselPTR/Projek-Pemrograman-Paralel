import random

HOST = "127.0.0.1"
PORT_WORKER = [6001, 6002]

JEDA_OPEN = [0.02, 0.05, 0.10, 0.20]
PORT_OPEN = list(range(20001, 20025))
PORT_SILENT = list(range(20101, 20107))
PORT_CLOSER = list(range(20201, 20207))
PORT_CLOSED = list(range(20301, 20307))


def jeda_open(port):
    return JEDA_OPEN[(port - PORT_OPEN[0]) % len(JEDA_OPEN)]


def status_harapan(port):
    if port in PORT_OPEN:
        return "OPEN"
    if port in PORT_SILENT:
        return "TIMEOUT"
    if port in PORT_CLOSER:
        return "ERROR"
    if port in PORT_CLOSED:
        return "CLOSED"
    return None


def buat_target():
    semua = PORT_OPEN + PORT_SILENT + PORT_CLOSER + PORT_CLOSED
    acak = random.Random(2026)
    acak.shuffle(semua)
    return [{"host": HOST, "port": port} for port in semua]
