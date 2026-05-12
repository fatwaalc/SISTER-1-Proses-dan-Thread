"""
KASUS 2 - BAGIAN 1
Program multithreading sederhana dengan DUA thread:
  - Thread Reader  : membaca data dari file
  - Thread Display : menampilkan data ke layar

Pola yang digunakan: Producer-Consumer dengan queue.Queue
sebagai buffer thread-safe antar kedua thread.
"""

import threading
import queue
import time


# Sentinel value untuk memberi sinyal akhir data ke consumer
SENTINEL = None


def reader_thread(filename: str, q: queue.Queue) -> None:
    """Membaca file baris-per-baris lalu meletakkannya ke queue."""
    print(f"[Reader ] Mulai membaca file '{filename}'")
    with open(filename, "r", encoding="utf-8") as f:
        for line in f:
            q.put(line.rstrip("\n"))
            # Sedikit delay untuk mensimulasikan I/O lambat
            time.sleep(0.002)
    # Kirim sinyal selesai
    q.put(SENTINEL)
    print("[Reader ] Selesai membaca file")


def display_thread(q: queue.Queue) -> None:
    """Mengambil data dari queue dan menampilkannya ke layar."""
    print("[Display] Mulai menampilkan data")
    count = 0
    while True:
        item = q.get()
        if item is SENTINEL:
            q.task_done()
            break
        count += 1
        print(f"[Display] ({count:03d}) {item}")
        q.task_done()
    print(f"[Display] Selesai. Total {count} baris ditampilkan.")


def main() -> None:
    filename = "data.txt"
    q: queue.Queue = queue.Queue()

    t_start = time.perf_counter()

    # Buat dua thread
    t_reader = threading.Thread(target=reader_thread, args=(filename, q), name="Reader")
    t_display = threading.Thread(target=display_thread, args=(q,), name="Display")

    # Jalankan kedua thread secara bersamaan
    t_reader.start()
    t_display.start()

    # Tunggu kedua thread selesai
    t_reader.join()
    t_display.join()

    t_end = time.perf_counter()
    print(f"\n=== Total waktu eksekusi: {t_end - t_start:.4f} detik ===")


if __name__ == "__main__":
    main()