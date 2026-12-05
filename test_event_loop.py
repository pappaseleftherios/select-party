"""Self-contained end-to-end test for the custom event-loop echo server.

Spawns `event_loop.py` as a subprocess, waits for it to listen, then:
  1. single-client echo check
  2. concurrent multi-client check (3 clients, distinct messages)
"""
import os
import socket
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable
PORT = 8766
MSG = b"hello"

server = subprocess.Popen(
    [PY, "-u", os.path.join(HERE, "event_loop.py")],
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    text=True,
)

ok = True
try:
    # Wait for the server to start listening.
    deadline = time.time() + 10
    connected = False
    while time.time() < deadline:
        try:
            probe = socket.create_connection(("localhost", PORT), timeout=1)
            probe.close()
            connected = True
            break
        except OSError:
            time.sleep(0.2)
    if not connected:
        print("FAIL: server did not start listening on port", PORT)
        ok = False
    else:
        # --- 1. single-client echo ------------------------------------- #
        try:
            s = socket.create_connection(("localhost", PORT), timeout=5)
            s.sendall(MSG)
            s.settimeout(5)
            reply = s.recv(4096)
            s.close()
            print(f"sent: {MSG!r}")
            print(f"recv: {reply!r}")
            if reply == MSG:
                print("SUCCESS: echo verified")
            else:
                print("FAIL: echo mismatch")
                ok = False
        except Exception as e:
            print(f"FAIL: client error: {e!r}")
            ok = False

        # --- 2. concurrent multi-client echo --------------------------- #
        clients = []
        try:
            for i in range(3):
                c = socket.create_connection(("localhost", PORT), timeout=5)
                clients.append((i, c))
            # All three are now open simultaneously.
            for i, c in clients:
                c.sendall(f"msg-{i}".encode())
            for i, c in clients:
                c.settimeout(5)
                got = c.recv(4096)
                expected = f"msg-{i}".encode()
                if got == expected:
                    print(f"[concurrent] client {i}: OK ({got!r})")
                else:
                    print(f"[concurrent] client {i}: MISMATCH expected {expected!r} got {got!r}")
                    ok = False
        except Exception as e:
            print(f"FAIL: concurrent client error: {e!r}")
            ok = False
        finally:
            for _, c in clients:
                try:
                    c.close()
                except OSError:
                    pass
finally:
    server.terminate()
    try:
        out, _ = server.communicate(timeout=3)
    except subprocess.TimeoutExpired:
        server.kill()
        out, _ = server.communicate()

print("--- server output ---")
print(out)
print("--- end server output ---")
sys.exit(0 if ok else 1)


