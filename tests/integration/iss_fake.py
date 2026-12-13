from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from time import sleep


@dataclass(frozen=True)
class FakeResponse:
    body: bytes
    status: int = 200
    headers: tuple[tuple[str, str], ...] = (("Content-Type", "application/json"),)
    header_delay: float = 0
    chunk_size: int | None = None
    chunk_delay: float = 0
    chunked: bool = False
    trailers: tuple[tuple[str, str], ...] = ()
    trailer_delay: float = 0


class _Server(ThreadingHTTPServer):
    daemon_threads = False
    block_on_close = True


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        index = len(self.server.requests)
        self.server.requests.append(self.path)
        reply = self.server.responses[min(index, len(self.server.responses) - 1)]
        protocol = "HTTP/1.1" if reply.chunked else "HTTP/1.0"
        self.protocol_version = protocol
        if reply.chunked:
            framing = (("Transfer-Encoding", "chunked"), ("Connection", "close"))
        else:
            framing = (("Content-Length", str(len(reply.body))),)
        headers = (*reply.headers, *framing)
        try:
            if reply.header_delay:
                self.wfile.write(f"{protocol} {reply.status} ISS\r\n".encode())
                self.wfile.flush()
                for name, value in headers:
                    sleep(reply.header_delay)
                    self.wfile.write(f"{name}: {value}\r\n".encode())
                    self.wfile.flush()
                sleep(reply.header_delay)
                self.wfile.write(b"\r\n")
                self.wfile.flush()
            else:
                self.send_response(reply.status)
                for name, value in headers:
                    self.send_header(name, value)
                self.end_headers()
        except OSError:
            return
        chunk_size = reply.chunk_size or len(reply.body) or 1
        for offset in range(0, len(reply.body), chunk_size):
            if reply.chunk_delay:
                sleep(reply.chunk_delay)
            chunk = reply.body[offset:offset + chunk_size]
            if reply.chunked:
                chunk = f"{len(chunk):X}\r\n".encode() + chunk + b"\r\n"
            try:
                self.wfile.write(chunk)
                self.wfile.flush()
            except OSError:
                break
        if reply.chunked:
            try:
                self.wfile.write(b"0\r\n")
                self.wfile.flush()
                for name, value in reply.trailers:
                    sleep(reply.trailer_delay)
                    self.wfile.write(f"{name}: {value}\r\n".encode())
                    self.wfile.flush()
                sleep(reply.trailer_delay)
                self.wfile.write(b"\r\n")
                self.wfile.flush()
            except OSError:
                return

    def log_message(self, format, *args):
        pass


class HttpFake:
    def __init__(self, responses: list[FakeResponse]) -> None:
        if not responses:
            raise ValueError("Нужен хотя бы один ответ")
        self._server = _Server(("127.0.0.1", 0), _Handler)
        self._server.responses = responses
        self._server.requests = []
        self._thread = Thread(target=self._server.serve_forever, daemon=True)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_port}"

    @property
    def requests(self) -> list[str]:
        return self._server.requests

    def __enter__(self) -> "HttpFake":
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()
