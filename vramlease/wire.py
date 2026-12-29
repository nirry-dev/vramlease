"""Line protocol: one JSON object per line (UTF-8, newline-terminated).

Small enough to read in a sitting, and trivially debuggable with `nc` — you can
watch the broker talk by piping raw JSON lines at it.
"""
from __future__ import annotations

import json

MAX_LINE_BYTES = 64 * 1024


def send_msg(sock, obj):
    """Serialize `obj` to one JSON line and send it in full."""
    sock.sendall((json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8"))


class LineReader:
    """Buffers a socket and yields one decoded JSON message per call.

    Kept as an object (not a generator) so the same buffer survives being handed
    from the acquire handshake to the long-lived lease reader without dropping
    any bytes that arrived in the same packet as the `granted` reply.
    """

    def __init__(self, sock, max_line_bytes=MAX_LINE_BYTES):
        self.sock = sock
        self.max_line_bytes = max_line_bytes
        self._buf = b""

    def read(self):
        """Return the next message dict, or None at end of stream."""
        while b"\n" not in self._buf:
            if len(self._buf) > self.max_line_bytes:
                raise ValueError(f"line exceeds {self.max_line_bytes} bytes")
            chunk = self.sock.recv(4096)
            if not chunk:
                return None
            self._buf += chunk
            if b"\n" not in self._buf and len(self._buf) > self.max_line_bytes:
                raise ValueError(f"line exceeds {self.max_line_bytes} bytes")
        line, self._buf = self._buf.split(b"\n", 1)
        if len(line) > self.max_line_bytes:
            raise ValueError(f"line exceeds {self.max_line_bytes} bytes")
        return json.loads(line.decode("utf-8"))
