"""Line protocol: one JSON object per line (UTF-8, newline-terminated).

Small enough to read in a sitting, and trivially debuggable with `nc` — you can
watch the broker talk by piping raw JSON lines at it.
"""
import json


def send_msg(sock, obj):
    """Serialize `obj` to one JSON line and send it in full."""
    sock.sendall((json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8"))


class LineReader:
    """Buffers a socket and yields one decoded JSON message per call.

    Kept as an object (not a generator) so the same buffer survives being handed
    from the acquire handshake to the long-lived lease reader without dropping
    any bytes that arrived in the same packet as the `granted` reply.
    """

    def __init__(self, sock):
        self.sock = sock
        self._buf = b""

    def read(self):
        """Return the next message dict, or None at end of stream."""
        while b"\n" not in self._buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                return None
            self._buf += chunk
        line, self._buf = self._buf.split(b"\n", 1)
        return json.loads(line.decode("utf-8"))
