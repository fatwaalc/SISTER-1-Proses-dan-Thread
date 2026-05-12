"""
KASUS 2 - BAGIAN 2
Modifikasi program: PEMBACAAN FILE DIPECAH MENJADI BEBERAPA THREAD
yang bekerja secara bersamaan.

Strategi:
  - File dibagi menjadi N chunk berdasarkan offset byte.
  - Tiap thread reader hanya membaca bagiannya sendiri.
  - Untuk menghindari memotong baris di tengah, tiap thread (kecuali yang
    pertama) akan melewati baris pertama (karena baris itu akan diambil oleh
    thread sebelumnya), dan tetap membaca melewati batas chunk jika perlu
    untuk menuntaskan baris terakhirnya.
  - Sebuah thread display tunggal mengambil hasil dari queue dan
    menampilkannya ke layar.
"""

import threading
import queue
import time
import os


NUM_READERS = 4          # jumlah thread pembaca
SENTINEL = None          # sinyal akhir untuk consumer


def reader_worker(filename: str, start: int, end: int,
                  q: queue.Queue, tid: int) -> None:
    """Membaca bagian file dari offset `start` hingga `end` (byte)."""
    print(f"[Reader-{tid}] Mulai (byte {start}..{end})")
    count_local = 0
    with open(filename, "rb") as f:
        # Pastikan kita memulai tepat di awal sebuah baris.
        # - Jika start == 0, kita sudah di awal baris pertama.
        # - Jika tidak, periksa byte sebelumnya:
        #     * Bila '\n', berarti `start` sendiri sudah awal baris.
        #     * Bila bukan, lewati sisa baris saat ini agar tidak duplikat
        #       dengan chunk sebelumnya.
        if start == 0:
            f.seek(0)
        else:
            f.seek(start - 1)
            prev = f.read(1)
            if prev != b"\n":
                f.readline()  # skip baris parsial

        while True:
            pos = f.tell()
            if pos >= end:
                break
            line = f.readline()
            if not line:
                break
            text = line.decode("utf-8", errors="replace").rstrip("\n")
            q.put((tid, text))
            count_local += 1
            time.sleep(0.002)  # simulasi I/O

    print(f"[Reader-{tid}] Selesai. {count_local} baris dibaca.")


def display_worker(q: queue.Queue, num_readers: int) -> None:
    """Menampilkan data dari queue sampai semua reader mengirim SENTINEL."""
    print("[Display ] Mulai")
    done = 0
    count = 0
    while done < num_readers:
        item = q.get()
        if item is SENTINEL:
            done += 1
        else:
            tid, text = item
            count += 1
            print(f"[Display ] ({count:03d}) [dari Reader-{tid}] {text}")
        q.task_done()
    print(f"[Display ] Selesai. Total {count} baris ditampilkan.")


def split_offsets(file_size: int, n: int) -> list[tuple[int, int]]:
    """Membagi rentang [0, file_size) menjadi n bagian (start, end)."""
    chunk = file_size // n
    offsets = []
    for i in range(n):
        s = i * chunk
        e = file_size if i == n - 1 else (i + 1) * chunk
        offsets.append((s, e))
    return offsets


def main() -> None:
    filename = "data.txt"
    file_size = os.path.getsize(filename)
    offsets = split_offsets(file_size, NUM_READERS)

    print(f"Ukuran file: {file_size} byte, dibagi menjadi {NUM_READERS} chunk")
    for i, (s, e) in enumerate(offsets):
        print(f"  Reader-{i}: byte {s}..{e}  ({e - s} byte)")
    print()

    q: queue.Queue = queue.Queue()

    t_start = time.perf_counter()

    # Jalankan thread display
    t_display = threading.Thread(
        target=display_worker, args=(q, NUM_READERS), name="Display"
    )
    t_display.start()

    # Jalankan thread-thread reader secara paralel
    readers = []
    for i, (s, e) in enumerate(offsets):
        t = threading.Thread(
            target=reader_worker, args=(filename, s, e, q, i),
            name=f"Reader-{i}"
        )
        readers.append(t)
        t.start()

    # Tunggu semua reader selesai, lalu kirim sentinel untuk display
    for t in readers:
        t.join()
    for _ in range(NUM_READERS):
        q.put(SENTINEL)

    t_display.join()

    t_end = time.perf_counter()
    print(f"\n=== Total waktu eksekusi: {t_end - t_start:.4f} detik ===")


if __name__ == "__main__":
    main()