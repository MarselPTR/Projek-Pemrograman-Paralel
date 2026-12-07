# Distributed Service Availability Scanner

Proyek Kelompok Pemrograman Paralel: Multiprocessing dan Message Passing pada Jaringan Komputer (Proyek 3).

Anggota: Marsel Putra Nugraha (202310370311208), Celvin Saputra (202310370311216), Raditya Tantra Arinanta (202310370311224), Erik Putra Hernanda (202310370311250).

## Gambaran

Coordinator membaca daftar target (host dan port), membaginya kepada dua worker lewat TCP socket, lalu menggabungkan hasilnya menjadi laporan ketersediaan layanan. Setiap worker menjalankan pemeriksaan memakai `multiprocessing.Pool`. Semua pemeriksaan dilakukan hanya pada `127.0.0.1` (localhost) terhadap layanan tiruan buatan sendiri.

```
                 Coordinator
          (baca target, bagi, gabung, STOP)
              |                     |
        TCP socket            TCP socket
              |                     |
         Worker-1              Worker-2
      (process pool)         (process pool)
        |       |              |       |
     Proses  Proses         Proses  Proses
        \       |              |       /
         periksa host:port (127.0.0.1:2xxxx)
```

## Isi folder

| File | Fungsi |
|---|---|
| `protocol.py` | Format pesan: 4 byte panjang + JSON UTF-8, pengiriman, penerimaan, dan galat protokol |
| `scanner.py` | Pemeriksaan satu layanan (OPEN, CLOSED, TIMEOUT, ERROR), validasi tugas |
| `worker.py` | Worker: terima pekerjaan lewat TCP, jalankan sequential atau parallel, balas hasil, berhenti pada STOP |
| `coordinator.py` | Coordinator: validasi target, bagi pekerjaan, kirim, gabung, laporan, STOP, pengalihan tugas bila worker gagal |
| `services.py` | Layanan tiruan di localhost sebagai target uji |
| `config.py` | Rencana port layanan tiruan dan status yang diharapkan |
| `make_targets.py` | Membuat `targets.json` dan `targets_tidak_valid.json` |
| `benchmark.py` | Pengujian kinerja satu worker (sequential, 2 proses, 4 proses) dan hitungan speedup serta efficiency |
| `uji_otomatis.py` | Lima skenario uji otomatis (status, konsistensi, pesan tidak valid, worker gagal, STOP) |
| `demo.py` | Menjalankan layanan tiruan, dua worker, dan coordinator sekaligus dalam satu terminal |
| `jalankan_demo.bat` | Membuka empat jendela (layanan, dua worker, coordinator) sekaligus di Windows |

## Persyaratan

Python 3.9 atau lebih baru. Tidak ada library tambahan (hanya library standar).

## Cara menjalankan

Buka PowerShell, masuk ke folder program, lalu:

```
python make_targets.py
```

Demo lengkap membutuhkan empat jendela terminal (semua di folder program):

1. Layanan tiruan: `python services.py`
2. Worker 1: `python worker.py --name Worker-1 --port 6001 --processes 2`
3. Worker 2: `python worker.py --name Worker-2 --port 6002 --processes 2`
4. Coordinator:
   - Parallel: `python coordinator.py --mode parallel --processes 2`
   - Sequential: `python coordinator.py --mode sequential`
   - Perbandingan keduanya: `python coordinator.py --mode compare --processes 4 --ringkas`

Coordinator mengirim pesan STOP di akhir, sehingga kedua worker berhenti sendiri. Layanan tiruan dihentikan dengan Ctrl+C.

Cara paling mudah untuk demo: jalankan semuanya sekaligus.

- Satu terminal: `python demo.py` (menjalankan layanan tiruan, dua worker, dan coordinator, lalu menampilkan log kedua worker).
- Empat jendela terpisah untuk screenshot: klik dua kali `jalankan_demo.bat`.

Pengujian kinerja pada satu worker (menjalankan layanan tiruan dan worker sendiri, tidak perlu terminal lain):

```
python benchmark.py
```

Pengujian otomatis:

```
python uji_otomatis.py
```

## Format pesan

Setiap pesan dikirim sebagai 4 byte panjang (big endian) diikuti isi JSON UTF-8.

| Arah | Pesan | Isi |
|---|---|---|
| Coordinator ke worker | `PING` | `{"command":"PING"}` |
| Worker ke coordinator | `PONG` | `{"command":"PONG","worker":"Worker-1","pid":1234}` |
| Coordinator ke worker | `RUN_JOB` | `job_id`, `mode` (`sequential` atau `parallel`), `processes`, `chunksize`, `tasks` (daftar `CHECK_SERVICE`) |
| Worker ke coordinator | `JOB_RESULT` | `worker`, `pid`, `exec_time_ms`, `pool_startup_ms`, `summary`, `results` |
| Coordinator ke worker | `STOP` | `{"command":"STOP"}` |
| Worker ke coordinator | `STOPPED` | `{"command":"STOPPED","worker":"Worker-1"}` |
| Worker ke coordinator | `ERROR` | `{"command":"ERROR","reason":"..."}` |

Contoh tugas: `{"command":"CHECK_SERVICE","id":0,"host":"127.0.0.1","port":20001,"timeout":3.0}`

Contoh hasil: `{"worker":"Worker-1","id":0,"host":"127.0.0.1","port":20001,"status":"OPEN","response_time_ms":20.7,"timestamp":"2026-12-07 14:00:51.494","pid":220}`

## Arti status

| Status | Arti |
|---|---|
| OPEN | Koneksi berhasil dan layanan membalas probe `PING` |
| CLOSED | Koneksi ditolak (port tidak menerima koneksi) |
| TIMEOUT | Tidak ada koneksi atau balasan sampai batas waktu |
| ERROR | Kesalahan lain, misalnya koneksi ditutup server tanpa balasan |

## Layanan tiruan (target uji)

| Jenis | Port | Perilaku | Status yang diharapkan |
|---|---|---|---|
| OPEN | 20001 sampai 20024 | Membalas setelah 20, 50, 100, atau 200 ms | OPEN |
| Diam | 20101 sampai 20106 | Menerima koneksi tetapi tidak membalas | TIMEOUT |
| Penutup | 20201 sampai 20206 | Menerima lalu langsung menutup koneksi | ERROR |
| Tidak dibuka | 20301 sampai 20306 | Tidak ada program yang mendengarkan | CLOSED |

Total 42 target. Karena statusnya sudah diketahui, hasil pemindaian dapat diperiksa otomatis.

## Catatan penting

- Timeout bawaan 3 detik. Pada Windows, penolakan koneksi pada port tertutup di localhost dapat baru dilaporkan setelah sekitar 1 sampai 2 detik. Bila `--timeout` diset lebih kecil dari itu, port CLOSED dapat terbaca sebagai TIMEOUT.
- Jika Windows menampilkan peringatan firewall untuk Python, pilih jaringan privat.
- Bila muncul pesan port sudah dipakai, tutup terminal lama yang masih menjalankan worker atau layanan tiruan.
- Pemindaian hanya boleh dilakukan pada localhost, jaringan laboratorium, atau target yang telah mendapat izin.
