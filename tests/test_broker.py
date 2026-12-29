"""Tests for the broker: budget fitting, queueing, priority, and preemption.

Each test spins up a real broker on an ephemeral port and drives it through the
real client, so the wire protocol is exercised end to end.
"""
import threading
import time
import unittest

from vramlease import acquire
from vramlease.broker import Broker


def start_broker(total_mb):
    broker = Broker(total_mb, port=0)
    thread = threading.Thread(target=broker.serve, daemon=True)
    thread.start()
    broker.started.wait(2)
    return broker


class BrokerTest(unittest.TestCase):
    def setUp(self):
        self.broker = start_broker(8000)
        self.port = self.broker.port
        self.addCleanup(self.broker.stop)

    def acquire(self, vram_mb, **kw):
        kw.setdefault("port", self.port)
        return acquire(vram_mb, **kw)

    def test_single_acquire_release(self):
        lease = self.acquire(1000, timeout=2)
        self.assertEqual(self.broker.used_mb, 1000)
        lease.release()
        # Release is observed by the broker asynchronously; give it a beat.
        deadline = time.monotonic() + 2
        while self.broker.used_mb != 0 and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(self.broker.used_mb, 0)

    def test_two_small_leases_fit_together(self):
        a = self.acquire(5000, timeout=2)
        b = self.acquire(3000, timeout=2)  # 5000 + 3000 == 8000, both fit
        self.assertEqual(self.broker.used_mb, 8000)
        a.release()
        b.release()

    def test_oversize_request_is_rejected(self):
        with self.assertRaises(RuntimeError):
            self.acquire(9000, timeout=2)

    def test_third_lease_waits_then_is_granted(self):
        a = self.acquire(5000, timeout=2)
        b = self.acquire(3000, timeout=2)  # budget now full
        with self.assertRaises(TimeoutError):
            self.acquire(2000, timeout=0.4)
        # Let the broker drop the timed-out waiter before freeing room.
        time.sleep(0.5)
        b.release()
        c = self.acquire(2000, timeout=2)  # room now exists
        self.assertIsNotNone(c.id)
        a.release()
        c.release()

    def test_higher_priority_is_served_first(self):
        blocker = self.acquire(8000, timeout=2)  # whole GPU
        order = []
        done = threading.Event()

        def contender(name, priority):
            # 5000 MiB each against an 8000 MiB budget ensures only one fits at a time,
            # so client observation order deterministically reflects broker grant order.
            lease = self.acquire(5000, name=name, priority=priority, timeout=5)
            order.append(name)
            if len(order) == 2:
                done.set()
            time.sleep(0.05)
            lease.release()

        low = threading.Thread(target=contender, args=("low", 0))
        high = threading.Thread(target=contender, args=("high", 9))
        low.start()
        time.sleep(0.3)   # ensure low is queued first
        high.start()
        time.sleep(0.3)   # ensure both are enqueued before room appears
        blocker.release()
        done.wait(5)
        low.join(2)
        high.join(2)
        self.assertEqual(order[0], "high")

    def test_preemptible_holder_is_asked_to_release(self):
        # A big preemptible, low-priority job holds most of the GPU...
        holder = self.acquire(6000, name="bg", priority=0, preemptible=True, timeout=2)
        granted = threading.Event()

        def high_priority():
            # ...needs 5000 but only 2000 is free, so the holder must step aside.
            lease = self.acquire(5000, name="fg", priority=5, timeout=5)
            granted.set()
            lease.release()

        t = threading.Thread(target=high_priority, daemon=True)
        t.start()
        # The broker should ask the holder to release within a moment.
        self.assertTrue(holder.wait_revoke(2), "preemptible holder was not revoked")
        holder.release()
        self.assertTrue(granted.wait(3), "high-priority job was not granted after preemption")
        t.join(2)


if __name__ == "__main__":
    unittest.main()
