"""Мінімальний клієнт WebSocket (RFC 6455) на stdlib для дослідів ЛР5.

Бібліотеки клієнта ховають саме те, що треба показати: тут видно HTTP-відповідь рукостискання (403),
код закриття (1008, 1013, 4000), і можна навмисно не читати сокет (повільний клієнт, Д5.6) або мовчати
на ping (розірване з'єднання, Д5.5).
"""

import base64
import json
import os
import socket
import struct
import time
import zlib
from urllib.parse import urlsplit


class Rejected(Exception):
    """Рукостискання відхилено: сервер відповів не 101."""

    def __init__(self, status: int) -> None:
        super().__init__(f"handshake rejected: HTTP {status}")
        self.status = status


class Closed(Exception):
    def __init__(self, code: int | None, reason: str = "") -> None:
        super().__init__(f"closed {code} {reason}")
        self.code = code
        self.reason = reason


class WS:
    def __init__(self, url: str, origin: str | None = "http://localhost:8081", rcvbuf: int | None = None,
                 timeout: float = 10.0, auto_pong: bool = True, deflate: bool = False) -> None:
        parts = urlsplit(url)
        self.auto_pong = auto_pong
        self._inflate = zlib.decompressobj(-15) if deflate else None  # стиснення кадрів, як у браузері (Д5.4)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if rcvbuf:  # малий буфер прийому — повільний клієнт швидше впирається в TCP-вікно
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.sock.settimeout(timeout)
        self.sock.connect((parts.hostname, parts.port or 80))
        key = base64.b64encode(os.urandom(16)).decode()
        target = parts.path + (f"?{parts.query}" if parts.query else "")
        lines = [f"GET {target} HTTP/1.1", f"Host: {parts.hostname}:{parts.port or 80}", "Upgrade: websocket",
                 "Connection: Upgrade", f"Sec-WebSocket-Key: {key}", "Sec-WebSocket-Version: 13"]
        if deflate:
            lines.append("Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits")
        if origin:
            lines.append(f"Origin: {origin}")
        self.sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
        head = b""
        while b"\r\n\r\n" not in head:
            chunk = self.sock.recv(1)
            if not chunk:
                raise Rejected(0)
            head += chunk
        status = int(head.split(b" ", 2)[1])
        if status != 101:
            self.sock.close()
            raise Rejected(status)
        self._buf = b""
        self.closed: Closed | None = None

    def _read(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise Closed(None, "eof")
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def _frame(self) -> tuple[int, bytes]:
        b1, b2 = self._read(2)
        length = b2 & 0x7F
        if length == 126:
            length = struct.unpack(">H", self._read(2))[0]
        elif length == 127:
            length = struct.unpack(">Q", self._read(8))[0]
        mask = self._read(4) if b2 & 0x80 else None
        data = self._read(length)
        if mask:
            data = bytes(c ^ mask[i % 4] for i, c in enumerate(data))
        if b1 & 0x40:  # RSV1: стиснутий кадр
            data = self._inflate.decompress(data + b"\x00\x00\xff\xff")
        return b1 & 0x0F, data

    def _send(self, opcode: int, data: bytes) -> None:
        mask = os.urandom(4)
        n = len(data)
        head = bytes([0x80 | opcode])
        if n < 126:
            head += bytes([0x80 | n])
        elif n < 65536:
            head += bytes([0x80 | 126]) + struct.pack(">H", n)
        else:
            head += bytes([0x80 | 127]) + struct.pack(">Q", n)
        self.sock.sendall(head + mask + bytes(c ^ mask[i % 4] for i, c in enumerate(data)))

    def send(self, obj: dict) -> None:
        self._send(0x1, json.dumps(obj).encode())

    def recv(self, timeout: float | None = None) -> dict:
        """Наступне прикладне повідомлення; Closed — сервер закрив з'єднання (з кодом) або обрив."""
        if self.closed:
            raise self.closed
        self.sock.settimeout(timeout)
        try:
            while True:
                opcode, data = self._frame()
                if opcode == 0x8:
                    code = struct.unpack(">H", data[:2])[0] if len(data) >= 2 else None
                    self.closed = Closed(code, data[2:].decode(errors="replace"))
                    raise self.closed
                if opcode == 0x9:
                    self._send(0xA, data)
                    continue
                if opcode == 0x1:
                    message = json.loads(data)
                    if self.auto_pong and message.get("type") == "ping":
                        self.send({"type": "pong"})
                    return message
        except (ConnectionError, OSError) as exc:
            if isinstance(exc, TimeoutError):
                raise
            self.closed = Closed(None, type(exc).__name__)
            raise self.closed from None

    def drain(self, seconds: float) -> list[dict]:
        """Усі повідомлення, що прийшли за seconds (без ping)."""
        out, deadline = [], time.monotonic() + seconds
        while (left := deadline - time.monotonic()) > 0:
            try:
                message = self.recv(timeout=left)
            except TimeoutError:
                break
            if message.get("type") != "ping":
                out.append(message)
        return out

    def close(self, code: int = 1000) -> None:
        try:
            self._send(0x8, struct.pack(">H", code))
        except OSError:
            pass
        self.sock.close()
