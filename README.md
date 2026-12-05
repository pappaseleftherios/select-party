# Custom Event-Loop Echo Server

A minimal, from-scratch **event loop** that can `await` client connections,
built directly on OS-level file-descriptor notification. It uses **epoll** on
Linux and transparently falls back to the platform default selector
(`select`) on Windows, so the *same code* runs on both.

The repo also ships a **concurrency test client** that proves the loop can
multiplex several simultaneous connections.

---

## Project Layout

| File | Role |
|------|------|
| `event_loop.py` | The custom event loop + a TCP echo server driven by it (port **8766**) |
| `event_loop_client.py` | One-shot test client: connects, sends `hello`, verifies the echo |
| `test_event_loop.py` | **Concurrency test client**: spawns the server, runs a single-client echo check and a 3-client concurrent check |

---

## Requirements

- Python 3.8+ (no third-party packages required).

No build step is required.

---

## How the Event Loop Works

### Backend selection (epoll with fallback)

`EventLoop.__init__` tries `selectors.EpollSelector()` first. On Linux this
succeeds and the loop is driven by `epoll_wait`. On Windows `EpollSelector`
raises `NotImplementedError`, so the loop falls back to
`selectors.DefaultSelector()` (`select`). The selected backend is reported at
startup:

- Linux: `backend=epoll`
- Windows: `backend=default selector (epoll is Linux-only on this platform)`

### Coroutine support

A tiny `Future` class is `__await__`-able. `EventLoop._step()` advances a
coroutine one step; when the coroutine yields a `Future`, the loop registers a
done-callback that re-schedules `_step` with the resolved value (or exception)
once the underlying I/O completes. This is what makes `await loop.accept()`,
`await loop.recv(...)`, and `await loop.send(...)` possible.

### Awaitable primitives

| Primitive | Returns | Notes |
|-----------|---------|-------|
| `loop.listen(host, port)` | listening socket | Registers the listening socket for read events |
| `await loop.accept()` | `(client_sock, addr)` | Parks a `Future` until the OS reports a readable listening fd |
| `await loop.recv(sock)` | `bytes` | `b""` means the peer closed the connection |
| `await loop.send(sock, data)` | `None` | Handles partial writes by staying registered until writable |

### The run loop

`run_forever()` repeatedly:
1. drains the ready-queue (callbacks scheduled via `call_soon`), then
2. blocks in `selector.select(timeout=0.05)` until the OS reports a ready fd.

The small timeout keeps `stop()` and periodic checks responsive.

### Concurrency model

The loop uses **one pending operation per socket at a time**
(register → complete → unregister). Each accepted connection is handed to its
own `handle_client` task via `loop.create_task(...)`, so multiple connections
are serviced concurrently within a single thread.

---

## Running the Server

```bash
python event_loop.py
```

Expected startup output:

```
[server] backend=default selector (epoll is Linux-only on this platform)
[server] listening on tcp://localhost:8766
```

The server echoes back every byte it receives from each client.

---

## Running the Concurrency Test Client

`test_event_loop.py` is self-contained: it spawns `event_loop.py` as a
subprocess, waits for it to listen on port 8766, then runs two checks.

```bash
python test_event_loop.py
```

### What it does

1. **Single-client echo** — connects, sends `b"hello"`, and verifies the reply
   is `b"hello"`.
2. **Concurrent multi-client echo** — opens **3 simultaneous** connections,
   sends a distinct message to each (`msg-0`, `msg-1`, `msg-2`), and verifies
   each client receives *its own* message back. This proves the loop multiplexes
   multiple connections at once.

### Expected output

```
sent: b'hello'
recv: b'hello'
SUCCESS: echo verified
[concurrent] client 0: OK (b'msg-0')
[concurrent] client 1: OK (b'msg-1')
[concurrent] client 2: OK (b'msg-2')
--- server output ---
[server] backend=default selector (epoll is Linux-only on this platform)
[server] listening on tcp://localhost:8766
[server] connection from ('127.0.0.1', <port>)
[server] closed ('127.0.0.1', <port>)
...
--- end server output ---
```

The test exits `0` on success and `1` on any failure.

---

## One-Shot Client

For a quick manual check against an already-running server:

```bash
python event_loop_client.py
```

It connects to `localhost:8766`, sends `b"hello"`, and prints
`SUCCESS: echo verified` if the echo matches.

---

## Design Notes & Limitations

- **One pending op per socket.** The simplest correct design for an echo
  server. A production server would add a proper task scheduler, per-socket I/O
  buffers, and edge-triggered epoll handling.
- **No backpressure / flow control** beyond what the OS socket buffer provides.
- **Single-threaded.** All I/O is multiplexed in one thread via the selector;
  there are no worker threads or processes.
- **epoll is Linux-only.** The fallback is intentional and automatic — the same
  source runs on Windows via `select`.
