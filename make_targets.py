import json
import os

import config

FOLDER = os.path.dirname(os.path.abspath(__file__))


def main():
    daftar = config.buat_target()
    with open(os.path.join(FOLDER, "targets.json"), "w", encoding="utf-8") as berkas:
        json.dump(daftar, berkas, indent=1)

    tidak_valid = [
        {"host": config.HOST, "port": 20001},
        {"host": config.HOST, "port": 70000},
        {"host": "", "port": 20002},
        {"host": config.HOST, "port": "80"},
        {"port": 20003},
        {"host": config.HOST, "port": 20004, "timeout": -1},
        [config.HOST, 20005],
        "bukan objek",
        {"host": config.HOST, "port": 20201},
        {"host": config.HOST, "port": 20301},
    ]
    with open(os.path.join(FOLDER, "targets_tidak_valid.json"), "w", encoding="utf-8") as berkas:
        json.dump(tidak_valid, berkas, indent=1)

    print(f"targets.json dibuat: {len(daftar)} target")
    print(f"targets_tidak_valid.json dibuat: {len(tidak_valid)} entri (sebagian sengaja salah)")


if __name__ == "__main__":
    main()
