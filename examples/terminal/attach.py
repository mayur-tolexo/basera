"""A terminal in an agent over Basera's `attach` WebSocket, standard library only (Unix).

It does what `basera shell` does: your keys go to the program in the agent, its output comes
back, the window size follows yours, and the script exits with the program's exit code. Piped
input works too. docs/GUIDE.md explains the protocol.

    python3 attach.py demo                 # a shell in agent "demo"
    python3 attach.py demo -- python3      # any program
    printf 'echo hi\\nexit 3\\n' | python3 attach.py demo; echo $?
"""

import base64
import json
import os
import select
import shutil
import signal
import struct
import sys
import termios
import tty
import urllib.parse

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "python"))
from basera_client import GROUP, Basera  # noqa: E402

TEXT, BINARY, CLOSE, PING, PONG = 1, 2, 8, 9, 10


class WebSocket:
    """Just enough of RFC 6455 for one client: masked frames out, whole frames in."""

    def __init__(self, sock, buffered):
        self.sock, self.buf = sock, buffered

    def send(self, opcode, data):
        n, mask = len(data), os.urandom(4)
        if n < 126:
            head = struct.pack("!BB", 0x80 | opcode, 0x80 | n)
        elif n < 1 << 16:
            head = struct.pack("!BBH", 0x80 | opcode, 0x80 | 126, n)
        else:
            head = struct.pack("!BBQ", 0x80 | opcode, 0x80 | 127, n)
        self.sock.sendall(head + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def recv(self):
        b0, b1 = self.read(2)
        n = b1 & 0x7F
        if n == 126:
            n = struct.unpack("!H", self.read(2))[0]
        elif n == 127:
            n = struct.unpack("!Q", self.read(8))[0]
        mask = self.read(4) if b1 & 0x80 else None
        data = self.read(n)
        if mask:
            data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        return b0 & 0x0F, data

    def read(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("the connection closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out


def connect(agent, command):
    cols, rows = shutil.get_terminal_size()
    query = [("cols", cols), ("rows", rows)]
    if command:
        query += [("command", command[0])] + [("arg", a) for a in command[1:]]
    path = f"{GROUP}/agents/{agent}/attach?{urllib.parse.urlencode(query)}"
    b = Basera()
    conn = b._connect()  # the local socket, or BASERA_URL with TLS when it is https
    conn.connect()
    sock = conn.sock
    auth = f"Authorization: Bearer {b.token}\r\n" if b.url and b.token else ""
    key = base64.b64encode(os.urandom(16)).decode()
    sock.sendall((f"GET {path} HTTP/1.1\r\nHost: basera\r\nUpgrade: websocket\r\n"
                  f"Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                  f"Sec-WebSocket-Key: {key}\r\n{auth}\r\n").encode())
    answer = b""
    while b"\r\n\r\n" not in answer:
        chunk = sock.recv(65536)
        if not chunk:
            sys.exit("the connection closed before the upgrade")
        answer += chunk
    head, rest = answer.split(b"\r\n\r\n", 1)
    if not head.startswith(b"HTTP/1.1 101"):
        # A refusal (no such agent, suspended, no terminals on this runtime) is a JSON error.
        sys.exit(f"{head.splitlines()[0].decode()}: {rest.decode(errors='replace')}")
    return WebSocket(sock, rest)


def main():
    args = sys.argv[1:]
    if not args:
        sys.exit("usage: attach.py AGENT [-- COMMAND...]")
    command = args[2:] if args[1:2] == ["--"] else args[1:]
    ws = connect(args[0], command)
    resized = []
    signal.signal(signal.SIGWINCH, lambda *_: resized.append(True))
    saved = termios.tcgetattr(0) if os.isatty(0) else None
    if saved:
        tty.setraw(0)  # ^C, ^Z and arrow keys go to the remote program
    code, reading = 255, True
    try:
        while True:
            if resized:
                resized.clear()
                cols, rows = shutil.get_terminal_size()
                ws.send(TEXT, json.dumps({"type": "resize", "cols": cols, "rows": rows}).encode())
            fds = [ws.sock] + ([0] if reading else [])
            # Bytes already read past the last frame won't wake select.
            ready = [ws.sock] if ws.buf else select.select(fds, [], [], 0.2)[0]
            if 0 in ready:
                data = os.read(0, 4096)
                if data:
                    ws.send(BINARY, data)
                else:
                    reading = False
            if ws.sock in ready:
                op, data = ws.recv()
                if op == BINARY:
                    os.write(1, data)
                elif op == TEXT:
                    event = json.loads(data)
                    if event.get("type") == "exit":
                        code = event["code"]
                        break
                    if "error" in event:
                        sys.stderr.write(f"{event['error']['message']}\n")
                        break
                elif op == PING:
                    ws.send(PONG, data)
                elif op == CLOSE:
                    break
    finally:
        if saved:
            termios.tcsetattr(0, termios.TCSADRAIN, saved)
    sys.exit(code)


if __name__ == "__main__":
    main()
