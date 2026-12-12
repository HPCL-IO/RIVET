"""Binary RVT/1 client and revision cursors."""
from dataclasses import dataclass
import socket
import struct
from threading import Lock


class ServerError(Exception):
    pass


class Lagged(ServerError):
    pass


@dataclass(frozen=True)
class Cursor:
    epoch: bytes
    revision: int


class Client:
    def __init__(self, sock):
        self.socket = sock
        self.reader = sock.makefile("rb")
        self.lock = Lock()
        try:
            sock.sendall(b"RVT\x01")
        except OSError:
            self.close()
            raise

    @classmethod
    def connect(cls, host="127.0.0.1", port=6380, timeout=5):
        return cls(socket.create_connection((host, port), timeout))

    def close(self):
        self.reader.close()
        self.socket.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def call(self, opcode, *args):
        if isinstance(opcode, str):
            args = (opcode, *args)
            opcode = 0
        if not 0 <= opcode <= 255 or (opcode == 0 and not args) or len(args) > 4096 + (opcode == 0):
            raise ValueError("invalid opcode or argument count")
        frame = bytearray(struct.pack(">BH", opcode, len(args)))
        for arg in args:
            if isinstance(arg, str):
                arg = arg.encode()
            if not isinstance(arg, bytes):
                raise TypeError("arguments must be bytes or strings")
            if len(frame) + 4 + len(arg) > 16 << 20:
                raise ValueError("frame too large")
            frame += struct.pack(">I", len(arg))
            frame += arg
        with self.lock:
            try:
                self.socket.sendall(frame)
                reply = self._reply()
            except (EOFError, OSError, ValueError):
                self.close()
                raise
        if isinstance(reply, ServerError):
            raise reply
        return reply

    def _reply(self):
        left = 64 << 20

        def read(size):
            nonlocal left
            if size > left:
                raise ValueError("reply too large")
            left -= size
            data = self.reader.read(size)
            if len(data) != size:
                raise EOFError("incomplete reply")
            return data

        def item(depth):
            if depth > 32:
                raise ValueError("reply too deep")
            tag = read(1)[0]
            if tag == 0:
                return None
            if tag == 3:
                return int.from_bytes(read(8), "big", signed=True)
            if tag not in (1, 2, 4, 5, 6, 7, 8):
                raise ValueError("unknown reply tag")
            n = int.from_bytes(read(4), "big")
            if tag in (1, 2, 4):
                data = read(n)
                if tag == 4:
                    return data
                text = data.decode("utf8", "replace")
                if tag == 1:
                    return text
                return Lagged(text) if text.startswith("LAGGED ") else ServerError(text)
            if n > min(left, 1 << 20):
                raise ValueError("too many reply items")
            if tag == 6:
                return {item(depth+1): item(depth+1) for _ in range(n)}
            values = [item(depth+1) for _ in range(n)]
            return set(values) if tag == 7 else values

        return item(0)

    def cursor(self):
        return Cursor(*self.call(65))

    def snapshot(self):
        epoch, revision, values = self.call(82)
        return Cursor(epoch, revision), values

    def changes(self, cursor, limit=256, pattern=None):
        args = () if pattern is None else ("MATCH", pattern)
        for _ in range(33):
            try:
                response = self.call(
                    66, cursor.epoch, str(cursor.revision), str(limit), *args
                )
            except ServerError as error:
                parts = str(error).split()
                if (
                    len(parts) != 3
                    or parts[0] != "HISTORY"
                    or parts[2] != str(cursor.revision)
                ):
                    raise
                cursor = Cursor(parts[1].encode("ascii"), cursor.revision)
                continue
            if pattern is None:
                rows = response
                revision = rows[-1][0] if rows else cursor.revision
            else:
                revision, rows = response
            return Cursor(cursor.epoch, revision), rows
        raise Lagged("LAGGED too many database promotions")
