"""A WebSocket echo for the e2e, with the standard library only. `serve PORT` runs inside an
agent and answers each text frame with "echo <text>"; `client SOCKET HOST PATH` connects
through the daemon's Unix socket with that Host, sends "hi" and prints the answer."""
import base64
import hashlib
import os
import socket
import struct
import sys

GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def exactly(s, n):
    data = b""
    while len(data) < n:
        more = s.recv(n - len(data))
        if not more:
            raise EOFError
        data += more
    return data


def recv_frame(s):
    head = exactly(s, 2)
    n = head[1] & 0x7F
    if n == 126:
        n = struct.unpack(">H", exactly(s, 2))[0]
    elif n == 127:
        n = struct.unpack(">Q", exactly(s, 8))[0]
    mask = exactly(s, 4) if head[1] & 0x80 else b""
    data = exactly(s, n)
    if mask:
        data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
    return data


def send_frame(s, data, masked):
    # Clients mask their frames, servers don't (RFC 6455 5.1); short frames are enough here.
    if masked:
        mask = os.urandom(4)
        body = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        s.sendall(bytes([0x81, 0x80 | len(data)]) + mask + body)
    else:
        s.sendall(bytes([0x81, len(data)]) + data)


def read_head(s):
    buf = b""
    while b"\r\n\r\n" not in buf:
        buf += exactly(s, 1)
    return buf.decode()


if sys.argv[1] == "serve":
    listener = socket.create_server(("127.0.0.1", int(sys.argv[2])))
    while True:
        c, _ = listener.accept()
        try:
            head = read_head(c)
            key = next(
                line.split(":", 1)[1].strip()
                for line in head.split("\r\n")
                if line.lower().startswith("sec-websocket-key:")
            )
            accept = base64.b64encode(hashlib.sha1(key.encode() + GUID).digest()).decode()
            c.sendall(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                f"Connection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n".encode()
            )
            send_frame(c, b"echo " + recv_frame(c), False)
        except (EOFError, StopIteration, OSError):
            pass
        c.close()
else:
    s = socket.socket(socket.AF_UNIX)
    s.connect(sys.argv[2])
    key = base64.b64encode(os.urandom(16)).decode()
    s.sendall(
        f"GET {sys.argv[4]} HTTP/1.1\r\nHost: {sys.argv[3]}\r\nUpgrade: websocket\r\n"
        f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n".encode()
    )
    status = read_head(s).split("\r\n")[0]
    if " 101 " not in status:
        sys.exit(f"no upgrade: {status}")
    send_frame(s, b"hi", True)
    print(recv_frame(s).decode())
