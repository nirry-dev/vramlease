"""Client side: acquire a lease, hold it for a `with` block, release on exit.

    from vramlease import gpu_lease

    with gpu_lease(vram_mb=8000, name="sdxl", priority=1, preemptible=True) as lease:
        while not lease.revoke_requested:
            step()

The lease is the open socket; releasing it (or exiting the process) frees the
VRAM on the broker. A tiny background thread watches for a `revoke` event so a
preemptible job can notice it has been asked to step aside.
"""
from __future__ import annotations

import os
import socket
import sys
import threading
import time
from contextlib import contextmanager

from .wire import LineReader, send_msg

DEFAULT_PORT = 7781


def connect(host="127.0.0.1", port=DEFAULT_PORT, timeout=10):
    """Open a TCP connection to the broker."""
    sock = socket.create_connection((host, port), timeout=timeout)
    sock.settimeout(None)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock


class Lease:
    """A held GPU lease. Release it explicitly or let the `with` block do it."""

    def __init__(self, sock, lease_id, total_mb, reader):
        self.id = lease_id
        self.total_mb = total_mb
        self._sock = sock
        self._reader = reader
        self._revoked = threading.Event()
        self._closed = False
        self._watch = threading.Thread(target=self._watch_revoke, daemon=True)
        self._watch.start()

    def _watch_revoke(self):
        try:
            while True:
                m = self._reader.read()
                if m is None:
                    break
                if m.get("event") == "revoke":
                    self._revoked.set()
        except (OSError, ValueError):
            pass

    @property
    def revoke_requested(self):
        """True once the broker has asked this (preemptible) lease to release."""
        return self._revoked.is_set()

    def wait_revoke(self, timeout=None):
        """Block until a revoke is requested; returns True if one was."""
        return self._revoked.wait(timeout)

    def release(self):
        if self._closed:
            return
        self._closed = True
        try:
            send_msg(self._sock, {"op": "release"})
        except OSError:
            pass
        try:
            self._sock.close()
        except OSError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()


def acquire(vram_mb, name=None, priority=0, preemptible=False,
            host="127.0.0.1", port=DEFAULT_PORT, timeout=None):
    """Acquire a lease, blocking until granted. Returns a `Lease`.

    `timeout` is the max seconds to wait for the grant (None = wait forever).
    Raises TimeoutError, ConnectionError, or RuntimeError (e.g. request too big).
    """
    name = name or f"{os.path.basename(sys.argv[0]) or 'py'}:{os.getpid()}"
    sock = connect(host, port)
    handed_off = False
    try:
        reader = LineReader(sock)
        send_msg(sock, {
            "op": "acquire",
            "name": name,
            "vram_mb": int(vram_mb),
            "priority": int(priority),
            "preemptible": bool(preemptible),
        })
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("vramlease: timed out waiting for the GPU")
                sock.settimeout(remaining)
            try:
                m = reader.read()
            except socket.timeout:
                raise TimeoutError("vramlease: timed out waiting for the GPU")
            if m is None:
                raise ConnectionError("vramlease: broker closed the connection")
            if not isinstance(m, dict):
                raise RuntimeError("vramlease: invalid broker response")
            event = m.get("event")
            if event == "granted":
                sock.settimeout(None)
                handed_off = True
                return Lease(sock, m.get("lease_id"), m.get("total_mb"), reader)
            if event == "error":
                raise RuntimeError("vramlease: " + m.get("message", "error"))
            # "queued" (and anything else) → keep waiting for the grant.
    finally:
        if not handed_off:
            try:
                sock.close()
            except OSError:
                pass


@contextmanager
def gpu_lease(vram_mb, name=None, priority=0, preemptible=False,
              host="127.0.0.1", port=DEFAULT_PORT, timeout=None):
    """Context manager wrapping `acquire`; releases on exit."""
    lease = acquire(vram_mb, name=name, priority=priority, preemptible=preemptible,
                    host=host, port=port, timeout=timeout)
    try:
        yield lease
    finally:
        lease.release()
