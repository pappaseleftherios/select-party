"""One-shot test client for the custom event-loop echo server (port 8766)."""
import socket
import sys

HOST, PORT = "localhost", 8766
MSG = b"hello"

s = socket.create_connection((HOST, PORT), timeout=5)
s.sendall(MSG)
s.settimeout(5)
reply = s.recv(4096)
s.close()

if reply == MSG:
    print(f"sent: {MSG!r}")
    print(f"recv: {reply!r}")
    print("SUCCESS: echo verified")
    sys.exit(0)
else:
    print(f"FAIL: expected {MSG!r}, got {reply!r}")
    sys.exit(1)
