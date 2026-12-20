"""A small local HTTP server with scripted answers, for unit tests. Standard library only."""

from __future__ import annotations

import json
import select
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit


@dataclass
class Recorded:
    method: str
    target: str  # as sent on the request line
    path: str
    query: str  # raw, still encoded
    params: dict[str, str]
    headers: dict[str, str]  # names in lower case
    body: bytes


@dataclass
class Answer:
    status: int = 200
    json: Any = None
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    delay: float = 0.0  # seconds before answering; ends early when the client disconnects
    cut: bool = False  # close the connection without any answer
    raw: bytes | None = None  # written as is instead of an HTTP response
    #: An SSE answer: steps ("send", bytes), ("pause", seconds), ("hold", seconds) or ("cut",); after the last step
    #: the connection ends cleanly (end of body). The status line and headers are written by hand.
    stream: list[tuple[Any, ...]] | None = None
    chunked: bool = True
    date: bool = True  # send a Date header with the stream
    before: Callable[[Recorded], None] | None = None  # runs in the server thread when the request arrives


Responder = Callable[[Recorded], Answer]


class FakeAPI:
    def __init__(self) -> None:
        self.requests: list[Recorded] = []
        self.disconnected = threading.Event()  # a client closed its connection while we delayed the answer
        self._answers: list[Answer | Responder] = []
        self._lock = threading.Lock()
        handler = type("Handler", (_Handler,), {"api": self})
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self._server.handle_error = lambda request, address: None  # a client that gave up is expected here
        self._server.daemon_threads = True
        self._server.block_on_close = False
        self.port = self._server.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self._server.serve_forever, args=(0.01,), daemon=True)

    def start(self) -> FakeAPI:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def answer(self, status: int = 200, json: Any = None, **kwargs: Any) -> None:
        """Queue one answer; answers are used in order."""
        self._answers.append(Answer(status=status, json=json, **kwargs))

    def respond_with(self, responder: Responder) -> None:
        """Queue a function that builds the answer from the request (used once)."""
        self._answers.append(responder)

    def _next(self, recorded: Recorded) -> Answer:
        with self._lock:
            self.requests.append(recorded)
            item = self._answers.pop(0) if self._answers else Answer(status=599, body=b"no scripted answer")
        return item(recorded) if callable(item) else item


class _Handler(BaseHTTPRequestHandler):
    api: FakeAPI

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _handle(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        parts = urlsplit(self.path)
        recorded = Recorded(
            method=self.command,
            target=self.path,
            path=parts.path,
            query=parts.query,
            params={k: v[0] for k, v in parse_qs(parts.query, keep_blank_values=True).items()},
            headers={k.lower(): v for k, v in self.headers.items()},
            body=body,
        )
        answer = self.api._next(recorded)
        if answer.before is not None:
            answer.before(recorded)
        if answer.delay and not self._wait_or_disconnect(answer.delay):
            self.api.disconnected.set()
            self.close_connection = True
            return
        if answer.cut:
            self.close_connection = True
            return
        if answer.raw is not None:
            self.wfile.write(answer.raw)
            self.close_connection = True
            return
        if answer.stream is not None:
            self._stream(answer)
            return
        payload = json.dumps(answer.json).encode() if answer.json is not None else answer.body
        self.send_response(answer.status)
        if answer.json is not None:
            self.send_header("Content-Type", "application/json")
        for name, value in answer.headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _stream(self, answer: Answer) -> None:
        self.close_connection = True
        head = [f"HTTP/1.1 {answer.status} OK", "Content-Type: text/event-stream", "Cache-Control: no-cache"]
        head.append("Transfer-Encoding: chunked" if answer.chunked else "Connection: close")
        if answer.date:
            head.append("Date: " + self.date_time_string())
        head += [f"{name}: {value}" for name, value in answer.headers.items()]
        try:
            self.wfile.write(("\r\n".join(head) + "\r\n\r\n").encode())
            self.wfile.flush()
            for step in answer.stream or []:
                if step[0] == "send":
                    data = step[1]
                    self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n" if answer.chunked else data)
                    self.wfile.flush()
                elif step[0] == "pause":
                    if not self._wait_or_disconnect(step[1]):
                        self.api.disconnected.set()
                        return
                elif step[0] == "hold":
                    if not self._wait_or_disconnect(step[1]):
                        self.api.disconnected.set()
                    return  # then the connection is closed without the last chunk: a cut
                elif step[0] == "cut":
                    return
            if answer.chunked:
                self.wfile.write(b"0\r\n\r\n")
        except OSError:
            self.api.disconnected.set()

    def _wait_or_disconnect(self, seconds: float) -> bool:
        """Sleep; False as soon as the client closes the connection."""
        end = time.monotonic() + seconds
        while (left := end - time.monotonic()) > 0:
            readable, _, _ = select.select([self.connection], [], [], min(left, 0.02))
            if readable and not self.connection.recv(1, socket.MSG_PEEK):
                return False
        return True

    do_GET = do_POST = do_DELETE = do_CONNECT = _handle
