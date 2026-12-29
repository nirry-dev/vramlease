"""Regression tests for vramlease 0.1.1 review fixes."""
from __future__ import annotations

import argparse
import io
import json
import socket
import sys
import threading
import time
import unittest
from contextlib import redirect_stderr
from unittest import mock

from vramlease import acquire, cli
from vramlease.broker import Broker, _Waiter, _alive
from vramlease.wire import MAX_LINE_BYTES, LineReader, send_msg


def start_broker(total_mb: int) -> Broker:
    broker = Broker(total_mb, port=0)
    thread = threading.Thread(target=broker.serve, daemon=True)
    thread.start()
    broker.started.wait(2)
    return broker


class BrokerValidationTest(unittest.TestCase):
    def test_broker_rejects_invalid_total_mb(self):
        for bad in (0, -1, -8000, True, False, 100.5, "8000"):
            with self.subTest(total_mb=bad):
                with self.assertRaises(ValueError):
                    Broker(bad, port=0)

    def test_handle_acquire_rejects_invalid_vram_mb(self):
        broker = start_broker(8000)
        self.addCleanup(broker.stop)
        for bad in (0, -100, True, False, 12.5, "100", None, 1 << 70):
            with self.subTest(vram_mb=bad):
                sock = socket.create_connection(("127.0.0.1", broker.port), timeout=2)
                try:
                    send_msg(sock, {"op": "acquire", "name": "bad", "vram_mb": bad})
                    reply = LineReader(sock).read()
                    self.assertIsInstance(reply, dict)
                    self.assertEqual(reply.get("event"), "error")
                finally:
                    sock.close()
        self.assertEqual(broker.used_mb, 0)
        self.assertEqual(broker.waiters, [])

    def test_handle_rejects_non_dict_json(self):
        broker = start_broker(8000)
        self.addCleanup(broker.stop)
        for raw in (b"[1,2,3]\n", b'"hello"\n', b"42\n"):
            with self.subTest(raw=raw):
                sock = socket.create_connection(("127.0.0.1", broker.port), timeout=2)
                try:
                    sock.sendall(raw)
                    reply = LineReader(sock).read()
                    self.assertEqual(reply.get("event"), "error")
                finally:
                    sock.close()

    def test_hold_ignores_non_dict_json_until_release(self):
        broker = start_broker(8000)
        self.addCleanup(broker.stop)
        sock = socket.create_connection(("127.0.0.1", broker.port), timeout=2)
        try:
            send_msg(sock, {"op": "acquire", "name": "ok", "vram_mb": 1000})
            reply = LineReader(sock).read()
            self.assertEqual(reply.get("event"), "granted")
            # Send a non-dict JSON line; broker must keep holding the lease.
            sock.sendall(b"[1,2,3]\n")
            time.sleep(0.1)
            self.assertEqual(broker.used_mb, 1000)
            send_msg(sock, {"op": "release"})
        finally:
            sock.close()
        deadline = time.monotonic() + 2
        while broker.used_mb != 0 and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(broker.used_mb, 0)


class WaiterAndLockTest(unittest.TestCase):
    def test_schedule_skips_cancelled_waiters(self):
        broker = Broker(8000, port=0)
        dead = _Waiter(0, "dead", 4000, 10, False, None)
        dead.cancelled = True
        live = _Waiter(1, "live", 4000, 1, False, None)
        with broker.cond:
            broker.waiters.extend([dead, live])
            revokes = broker._schedule()
        self.assertEqual(revokes, [])
        self.assertNotIn(dead, broker.waiters)
        self.assertTrue(live.granted)
        self.assertFalse(dead.granted)
        self.assertEqual(broker.used_mb, 4000)

    def test_dead_waiter_removed_when_queued_send_fails(self):
        broker = Broker(8000, port=0)
        blocker = _Waiter(0, "blocker", 8000, 0, False, None)
        with broker.cond:
            broker.waiters.append(blocker)
            broker._schedule()

        class FailingReader:
            def read(self):
                return None

        def fake_send(sock, obj):
            if obj.get("event") == "queued":
                raise OSError("broken pipe")

        with mock.patch("vramlease.broker.send_msg", side_effect=fake_send):
            broker._handle_acquire(
                object(),
                FailingReader(),
                {"op": "acquire", "name": "dead", "vram_mb": 4000},
            )
        self.assertEqual(broker.waiters, [])

    def test_revoke_send_msg_called_outside_lock(self):
        broker = start_broker(8000)
        self.addCleanup(broker.stop)
        lock_states = []
        orig_send = __import__("vramlease.broker", fromlist=["send_msg"]).send_msg

        def spy_send(sock, obj):
            if isinstance(obj, dict) and obj.get("event") == "revoke":
                lock_states.append(broker.lock.locked())
            return orig_send(sock, obj)

        with mock.patch("vramlease.broker.send_msg", side_effect=spy_send):
            holder = acquire(
                6000, name="bg", priority=0, preemptible=True, port=broker.port, timeout=2
            )
            granted = threading.Event()

            def fg():
                lease = acquire(5000, name="fg", priority=5, port=broker.port, timeout=5)
                granted.set()
                lease.release()

            t = threading.Thread(target=fg, daemon=True)
            t.start()
            self.assertTrue(holder.wait_revoke(2))
            holder.release()
            self.assertTrue(granted.wait(3))
            t.join(2)

        self.assertTrue(lock_states, "expected at least one revoke message")
        self.assertEqual(lock_states, [False])

    def test_alive_returns_true_on_blocking_io_error(self):
        class FakeConn:
            def fileno(self):
                return 0

            def setblocking(self, flag):
                pass

            def recv(self, n, flags=0):
                raise BlockingIOError("would block")

        with mock.patch("vramlease.broker.select.select", return_value=([FakeConn()], [], [])):
            self.assertTrue(_alive(FakeConn()))


class WireAndClientTest(unittest.TestCase):
    def test_line_reader_rejects_oversize_unterminated_line(self):
        class BigSock:
            def __init__(self):
                self.sent = 0

            def recv(self, n):
                self.sent += n
                return b"x" * 4096

        reader = LineReader(BigSock())
        with self.assertRaises(ValueError):
            reader.read()

    def test_line_reader_rejects_oversize_terminated_line(self):
        payload = json.dumps({"pad": "a" * (MAX_LINE_BYTES + 128)}) + "\n"

        class OneShotSock:
            def __init__(self, data):
                self.data = data

            def recv(self, n):
                chunk, self.data = self.data[:n], self.data[n:]
                return chunk

        reader = LineReader(OneShotSock(payload.encode("utf-8")))
        with self.assertRaises(ValueError):
            reader.read()

    def test_acquire_closes_socket_on_send_error(self):
        closed = []

        class FakeSock:
            def close(self):
                closed.append(True)

            def settimeout(self, t):
                pass

        with mock.patch("vramlease.client.connect", return_value=FakeSock()), mock.patch(
            "vramlease.client.send_msg", side_effect=OSError("boom")
        ):
            with self.assertRaises(OSError):
                acquire(1000, port=1234)
        self.assertEqual(closed, [True])

    def test_cli_cmd_serve_rejects_negative_total_mb(self):
        buf = io.StringIO()
        args = argparse.Namespace(total_mb=-512, host="127.0.0.1", port=0)
        with redirect_stderr(buf):
            rc = cli.cmd_serve(args)
        self.assertEqual(rc, 2)

    def test_cli_cmd_status_closes_socket_on_read_error(self):
        closed = []

        class FakeSock:
            def close(self):
                closed.append(True)

        args = argparse.Namespace(host="127.0.0.1", port=1234, json=True)
        with mock.patch("vramlease.cli.connect", return_value=FakeSock()), mock.patch(
            "vramlease.cli.send_msg"
        ), mock.patch(
            "vramlease.cli.LineReader.read", side_effect=ValueError("corrupt")
        ):
            with self.assertRaises(ValueError):
                cli.cmd_status(args)
        self.assertEqual(closed, [True])

    def test_cli_cmd_acquire_strips_leading_double_dash(self):
        broker = start_broker(8000)
        self.addCleanup(broker.stop)
        captured = {}

        def fake_call(cmd):
            captured["cmd"] = cmd
            return 0

        args = argparse.Namespace(
            vram_mb=1000,
            name="test",
            priority=0,
            preemptible=False,
            host="127.0.0.1",
            port=broker.port,
            timeout=2,
            run=["--", sys.executable, "-c", "pass"],
        )
        with mock.patch("vramlease.cli.subprocess.call", side_effect=fake_call), redirect_stderr(
            io.StringIO()
        ):
            rc = cli.cmd_acquire(args)
        self.assertEqual(rc, 0)
        self.assertEqual(captured["cmd"], [sys.executable, "-c", "pass"])


if __name__ == "__main__":
    unittest.main()
