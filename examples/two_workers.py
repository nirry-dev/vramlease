"""Two workers, one GPU, no collision.

Start a broker with an 8 GiB budget in one terminal:

    vramlease serve --total-mb 8192

then run this. Worker A takes 5 GiB, worker B takes 5 GiB — they cannot both
fit, so the broker runs them one after another. Watch it live with:

    vramlease status
"""
import threading
import time

from vramlease import gpu_lease


def worker(name, vram_mb, seconds):
    print(f"[{name}] requesting {vram_mb} MiB...")
    with gpu_lease(vram_mb, name=name) as lease:
        print(f"[{name}] granted ({lease.id}); working for {seconds}s")
        time.sleep(seconds)
    print(f"[{name}] released")


if __name__ == "__main__":
    threads = [
        threading.Thread(target=worker, args=("A", 5000, 3)),
        threading.Thread(target=worker, args=("B", 5000, 3)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    print("both done")
