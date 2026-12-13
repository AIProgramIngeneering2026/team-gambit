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


class _Server(ThreadingHTTPServer):
    daemon_threads = False
    block_on_close = True


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        index = len(self.server.requests)
        self.server.requests.append(self.path)
        reply = self.server.responses[min(index, len(self.server.responses) - 1)]
        try:
            if reply.header_delay:
                self.wfile.write(f"HTTP/1.0 {reply.status} ISS\r\n".encode())
                self.wfile.flush()
                headers = (*reply.headers, ("Content-Length", str(len(reply.body))))
                for name, value in headers:
                    sleep(reply.header_delay)
                    self.wfile.write(f"{name}: {value}\r\n".encode())
                    self.wfile.flush()
                sleep(reply.header_delay)
                self.wfile.write(b"\r\n")
                self.wfile.flush()
            else:
                self.send_response(reply.status)
                for name, value in reply.headers:
                    self.send_header(name, value)
                self.send_header("Content-Length", len(reply.body))
                self.end_headers()
        except OSError:
            return
        chunk_size = reply.chunk_size or len(reply.body) or 1
        for offset in range(0, len(reply.body), chunk_size):
            if reply.chunk_delay:
                sleep(reply.chunk_delay)
            try:
                self.wfile.write(reply.body[offset:offset + chunk_size])
                self.wfile.flush()
            except OSError:
                break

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
