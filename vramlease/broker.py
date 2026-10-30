"""The broker: a VRAM-budget semaphore for one GPU.

Design in one breath:

* **Budget, not a mutex.** The broker tracks a total VRAM budget and grants a
  lease only when the request fits alongside everything already running. Several
  small jobs therefore run at once; a big one waits for room.
* **A lease is a TCP connection.** Holding the connection open *is* holding the
  lease. The client never sends heartbeats — if it exits or crashes, the socket
  closes, the broker sees EOF, and the VRAM is freed immediately. Crash-safety
  falls out of the transport for free.
* **Priority with cooperative preemption.** Waiters are served highest-priority
  first, FIFO within a priority. If the front waiter does not fit, the broker
  asks lower-priority *preemptible* holders to release (it never kills them),
  then grants as soon as they do.

The whole thing is stdlib: one accept loop, one thread per connection, and a
single lock + condition variable guarding the state.
"""
import itertools
import logging
import select
import socket
import threading
import uuid

from .wire import LineReader, send_msg

log = logging.getLogger("vramlease.broker")

DEFAULT_PORT = 7781


class _Lease:
    __slots__ = ("id", "name", "vram_mb", "priority", "preemptible", "conn", "revoked")

    def __init__(self, name, vram_mb, priority, preemptible, conn):
        self.id = uuid.uuid4().hex[:12]
        self.name = name
        self.vram_mb = vram_mb
        self.priority = priority
        self.preemptible = preemptible
        self.conn = conn
        self.revoked = False


class _Waiter:
    __slots__ = ("seq", "name", "vram_mb", "priority", "preemptible", "conn",
                 "granted", "cancelled", "error", "lease_id")

    def __init__(self, seq, name, vram_mb, priority, preemptible, conn):
        self.seq = seq
        self.name = name
        self.vram_mb = vram_mb
        self.priority = priority
        self.preemptible = preemptible
        self.conn = conn
        self.granted = False
        self.cancelled = False
        self.error = None
        self.lease_id = None


class Broker:
    """A GPU VRAM broker. Construct with a budget, then call `serve()`."""

    def __init__(self, total_mb, host="127.0.0.1", port=DEFAULT_PORT):
        self.total_mb = int(total_mb)
        self.host = host
        self.port = port
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.started = threading.Event()
        self.holders = {}        # lease_id -> _Lease
        self.waiters = []        # list[_Waiter]
        self._seq = itertools.count()
        self._srv = None

    @property
    def used_mb(self):
        return sum(h.vram_mb for h in self.holders.values())

    # ----- scheduling (caller holds the lock) -----

    @staticmethod
    def _rank(w):
        # Higher priority first; ties broken by arrival order (FIFO).
        return (-w.priority, w.seq)

    def _position(self, waiter):
        return sorted(self.waiters, key=self._rank).index(waiter) + 1

    def _schedule(self):
        """Grant as many front waiters as fit; keep strict priority order."""
        self.waiters.sort(key=self._rank)
        while self.waiters:
            w = self.waiters[0]
            if w.vram_mb > self.total_mb:
                w.error = f"request of {w.vram_mb} MiB exceeds the {self.total_mb} MiB budget"
                self.waiters.pop(0)
                self.cond.notify_all()
                continue
            if self.used_mb + w.vram_mb <= self.total_mb:
                self.waiters.pop(0)
                lease = _Lease(w.name, w.vram_mb, w.priority, w.preemptible, w.conn)
                self.holders[lease.id] = lease
                w.lease_id = lease.id
                w.granted = True
                self.cond.notify_all()
                continue
            # Front waiter does not fit: try to make room, then stop. We never
            # grant a lower-priority waiter ahead of this one (no starvation of
            # high priority; the cost is head-of-line blocking, see README).
            self._request_revokes(w)
            break

    def _request_revokes(self, waiter):
        """Ask lower-priority preemptible holders to release enough room."""
        need = (self.used_mb + waiter.vram_mb) - self.total_mb
        candidates = sorted(
            (h for h in self.holders.values()
             if h.preemptible and h.priority < waiter.priority and not h.revoked),
            key=lambda h: (h.priority, -h.vram_mb),  # lowest priority, biggest first
        )
        freed = 0
        for h in candidates:
            if freed >= need:
                break
            h.revoked = True
            freed += h.vram_mb
            try:
                send_msg(h.conn, {"event": "revoke", "reason": "preempted", "lease_id": h.id})
            except OSError:
                pass

    # ----- connection handling -----

    def _handle(self, conn, addr):
        reader = LineReader(conn)
        try:
            msg = reader.read()
            if msg is None:
                return
            op = msg.get("op")
            if op == "status":
                self._send_status(conn)
            elif op == "acquire":
                self._handle_acquire(conn, reader, msg)
            else:
                send_msg(conn, {"event": "error", "message": f"unknown op {op!r}"})
        except (OSError, ValueError) as exc:
            log.debug("connection %s ended: %s", addr, exc)
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _handle_acquire(self, conn, reader, msg):
        w = _Waiter(
            next(self._seq),
            str(msg.get("name", "anon")),
            int(msg.get("vram_mb", 0)),
            int(msg.get("priority", 0)),
            bool(msg.get("preemptible", False)),
            conn,
        )
        with self.cond:
            self.waiters.append(w)
            self._schedule()
            if not (w.granted or w.error):
                try:
                    send_msg(conn, {"event": "queued", "position": self._position(w)})
                except OSError:
                    w.cancelled = True
            while not (w.granted or w.error or w.cancelled):
                self.cond.wait(0.25)
                if not (w.granted or w.error) and not _alive(conn):
                    w.cancelled = True
                    if w in self.waiters:
                        self.waiters.remove(w)
            error, granted, lease_id = w.error, w.granted, w.lease_id

        if w.cancelled:
            return
        if error:
            send_msg(conn, {"event": "error", "message": error})
            return
        if granted:
            self._hold(conn, reader, lease_id)

    def _hold(self, conn, reader, lease_id):
        """Hold the lease until the client releases or the socket closes."""
        try:
            send_msg(conn, {"event": "granted", "lease_id": lease_id, "total_mb": self.total_mb})
            while True:
                m = reader.read()
                if m is None or m.get("op") == "release":
                    break
        except (OSError, ValueError):
            pass
        finally:
            with self.cond:
                self.holders.pop(lease_id, None)
                self._schedule()

    def _send_status(self, conn):
        with self.lock:
            self.waiters.sort(key=self._rank)
            payload = {
                "event": "status",
                "total_mb": self.total_mb,
                "used_mb": self.used_mb,
                "free_mb": self.total_mb - self.used_mb,
                "holders": [
                    {"id": h.id, "name": h.name, "vram_mb": h.vram_mb,
                     "priority": h.priority, "preemptible": h.preemptible, "revoked": h.revoked}
                    for h in self.holders.values()
                ],
                "waiters": [
                    {"name": w.name, "vram_mb": w.vram_mb, "priority": w.priority}
                    for w in self.waiters
                ],
            }
        send_msg(conn, payload)

    # ----- server loop -----

    def serve(self):
        """Bind, listen, and serve forever (until `stop()` or Ctrl-C)."""
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind((self.host, self.port))
        self.port = self._srv.getsockname()[1]
        self._srv.listen(128)
        self.started.set()
        log.info("vramlease broker on %s:%d, budget %d MiB", self.host, self.port, self.total_mb)
        try:
            while True:
                try:
                    conn, addr = self._srv.accept()
                except OSError:
                    break  # socket closed by stop()
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                threading.Thread(target=self._handle, args=(conn, addr), daemon=True).start()
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self):
        srv, self._srv = self._srv, None
        if srv is not None:
            try:
                srv.close()
            except OSError:
                pass


def _alive(conn):
    """True unless the peer has closed the connection (checked without consuming)."""
    try:
        r, _, _ = select.select([conn], [], [], 0)
        if not r:
            return True
        conn.setblocking(False)
        try:
            return bool(conn.recv(1, socket.MSG_PEEK))
        finally:
            conn.setblocking(True)
    except OSError:
        return False
