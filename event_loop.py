"""
A minimal custom event loop built directly on OS-level file-descriptor
notification, with coroutine support so you can `await` connections.

Backend selection:
  * Linux            -> epoll   (selectors.EpollSelector)
  * Windows / other  -> the platform default selector (select on Windows)

epoll is a Linux kernel interface; it does not exist on Windows. The loop
tries epoll first and falls back transparently, so this exact code runs on
both platforms.

Awaitable primitives exposed on the loop:
    loop.listen(host, port)      register a listening socket
    await loop.accept()          -> (client_sock, addr)
    await loop.recv(sock)        -> bytes (b"" means the peer closed)
    await loop.send(sock, data)  -> None
"""

import selectors
import socket
from collections import deque


class Future:
    """A tiny awaitable future. `await fut` pauses the coroutine and hands
    the loop the future so it can resume the coroutine when it resolves."""

    def __init__(self):
        self._done = False
        self._result = None
        self._exception = None
        self._callbacks = deque()

    def __await__(self):
        yield self
        if self._exception is not None:
            raise self._exception
        return self._result

    def done(self):
        return self._done

    def result(self):
        if self._exception is not None:
            raise self._exception
        return self._result

    def add_done_callback(self, cb):
        if self._done:
            cb(self)
        else:
            self._callbacks.append(cb)

    def _resolve(self, result):
        if self._done:
            return
        self._done = True
        self._result = result
        for cb in self._callbacks:
            cb(self)

    def _resolve_exception(self, exc):
        if self._done:
            return
        self._done = True
        self._exception = exc
        for cb in self._callbacks:
            cb(self)


class EventLoop:
    def __init__(self):
        # Prefer epoll; fall back to the platform default selector elsewhere.
        try:
            self._selector = selectors.EpollSelector()
            self.backend = "epoll"
        except (NotImplementedError, AttributeError):
            self._selector = selectors.DefaultSelector()
            self.backend = "default selector (epoll is Linux-only on this platform)"

        self._ready = deque()          # callbacks ready to run
        self._running = False
        self._accept_queue = deque()   # (sock, addr) pairs with no waiter yet
        self._accept_futures = deque() # coroutines waiting for a connection

    # ------------------------------------------------------------------ #
    # Scheduling                                                          #
    # ------------------------------------------------------------------ #
    def call_soon(self, callback, *args):
        self._ready.append(lambda: callback(*args))

    def create_task(self, coro):
        """Start driving a coroutine."""
        self.call_soon(self._step, coro, None, None)

    def _step(self, coro, value, exc):
        """Advance a coroutine one step and track whatever it awaits."""
        try:
            if exc is None:
                yieldable = coro.send(value)
            else:
                yieldable = coro.throw(exc)
        except StopIteration:
            return  # coroutine finished
        except Exception as e:
            print(f"[loop] coroutine error in {getattr(coro, '__name__', '?')}: {e!r}")
            return

        if isinstance(yieldable, Future):
            def on_done(f):
                if f._exception is not None:
                    self.call_soon(self._step, coro, None, f._exception)
                else:
                    self.call_soon(self._step, coro, f._result, None)
            yieldable.add_done_callback(on_done)
        else:
            raise RuntimeError(f"loop cannot await {yieldable!r}")

    # ------------------------------------------------------------------ #
    # Run loop                                                            #
    # ------------------------------------------------------------------ #
    def run_forever(self):
        self._running = True
        while self._running:
            # 1. Run everything that is already ready.
            while self._ready:
                self._ready.popleft()()
            # 2. Block until the OS reports a ready fd (epoll_wait / select).
            #    Small timeout so stop() and periodic checks stay responsive.
            for key, mask in self._selector.select(timeout=0.05):
                key.data(mask)

    def stop(self):
        self._running = False

    # ------------------------------------------------------------------ #
    # Listening / accepting                                               #
    # ------------------------------------------------------------------ #
    def listen(self, host, port):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((host, port))
        sock.listen(16)
        sock.setblocking(False)
        self._selector.register(
            sock, selectors.EVENT_READ, lambda mask, s=sock: self._on_accept(s)
        )
        return sock

    def _on_accept(self, sock):
        while True:
            try:
                client, addr = sock.accept()
            except BlockingIOError:
                break
            client.setblocking(False)
            if self._accept_futures:
                self._accept_futures.popleft()._resolve((client, addr))
            else:
                self._accept_queue.append((client, addr))

    def accept(self):
        """Await this to get the next (client_sock, addr)."""
        fut = Future()
        if self._accept_queue:
            fut._resolve(self._accept_queue.popleft())
        else:
            self._accept_futures.append(fut)
        return fut

    # ------------------------------------------------------------------ #
    # Per-connection I/O (one pending operation per socket at a time)    #
    # ------------------------------------------------------------------ #
    def recv(self, sock, size=4096):
        fut = Future()
        self._selector.register(
            sock, selectors.EVENT_READ,
            lambda mask, s=sock, f=fut: self._on_read(s, f),
        )
        return fut

    def _on_read(self, sock, fut):
        self._selector.unregister(sock)
        try:
            data = sock.recv(4096)
        except (BlockingIOError, ConnectionError, OSError):
            data = b""
        fut._resolve(data)  # b"" means the peer closed the connection

    def send(self, sock, data):
        state = {"buf": data}
        fut = Future()
        self._selector.register(
            sock, selectors.EVENT_WRITE,
            lambda mask, s=sock, st=state, f=fut: self._on_write(s, st, f),
        )
        return fut

    def _on_write(self, sock, state, fut):
        try:
            while state["buf"]:
                n = sock.send(state["buf"])
                state["buf"] = state["buf"][n:]
            self._selector.unregister(sock)
            fut._resolve(None)
        except BlockingIOError:
            pass  # partial write; stay registered until writable again
        except OSError as exc:
            self._selector.unregister(sock)
            fut._resolve_exception(exc)


# ---------------------------------------------------------------------- #
# Demo: a TCP echo server driven by the loop above                       #
# ---------------------------------------------------------------------- #
async def handle_client(loop, sock, addr):
    print(f"[server] connection from {addr}")
    while True:
        data = await loop.recv(sock)
        if not data:
            break
        await loop.send(sock, data)  # echo it straight back
    sock.close()
    print(f"[server] closed {addr}")


async def main(loop):
    loop.listen("localhost", 8766)
    print(f"[server] backend={loop.backend}")
    print("[server] listening on tcp://localhost:8766")
    while True:
        sock, addr = await loop.accept()
        loop.create_task(handle_client(loop, sock, addr))


if __name__ == "__main__":
    loop = EventLoop()
    loop.create_task(main(loop))
    loop.run_forever()
