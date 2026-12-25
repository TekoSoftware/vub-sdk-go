"""Тестовый сервер по контракту публичного API «Видео» для проверки библиотек клиента.

Сервер выполняет сценарий из `scenarios.json`: у каждого метода (`uploads`, `put`, `confirm`, `status`, `cancel`,
`cancel_many`, `quote`, `balance`, `projects`, `download`) есть список шагов; n-й запрос получает n-й шаг, последний шаг
повторяется.
Шаг - ответ `{status, headers, body}` или обрыв связи `{fault}`; `times` повторяет шаг несколько раз.
Шаг `{echo: true}` у `cancel_many` отменяет присланные номера, у `download` отдаёт готовый файл.
Режим `auto` ведёт задания сам: пул потоков, очередь `waiting`, готово со второго опроса. Ключи `confirm_limit` и
`upload_limit` - предел подтверждений и адресов в окне `window` секунд: сверх него 429 `rate_limited` или
`too_many_uploads` с `retry_after` до конца окна.

Все запросы записываются: скрипт проверки по ним смотрит, что библиотека не прислала хэш, размер, тип и ключ повтора.
Сервер слушает только адрес 127.0.0.1.
"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import json
import re
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast

READY = b"ready video bytes"
API = "/api/v1"
_CHUNK = 1 << 20


def _fill(value: object, base: str) -> Any:  # noqa: ANN401 - разобранный JSON
    """Подставляет `{base}` во все строки."""
    if isinstance(value, str):
        return value.replace("{base}", base)
    if isinstance(value, list):
        return [_fill(item, base) for item in cast("list[Any]", value)]
    if isinstance(value, dict):
        return {key: _fill(item, base) for key, item in cast("dict[str, Any]", value).items()}
    return value


class Request:
    """Один принятый запрос (в том числе оборванный)."""

    def __init__(self, method: str, path: str, headers: dict[str, str]) -> None:
        self.method = method
        self.path = path[len(API) :] if path.startswith(API) else path
        self.headers = headers
        self.body: Any = None
        self.length = 0
        self.sha256 = ""
        self.fault = ""
        self.at = time.monotonic()  # когда принят: проверка пауз между запросами хода

    @property
    def label(self) -> str:
        return f"{self.method} {self.path}"


class Stub:
    """Тестовый сервер на свободном порту. `record=False` не копит запросы (проверка памяти на длинной череде)."""

    def __init__(self, server: dict[str, Any], fixtures: dict[str, Any], *, record: bool = True) -> None:
        self.fixtures = fixtures
        self.record = record
        self.requests: list[Request] = []
        self.lock = threading.Lock()
        self.steps: dict[str, list[dict[str, Any]]] = {}
        self.counters: dict[str, int] = {}
        for route, steps in server.items():
            if route == "auto":
                continue
            expanded: list[dict[str, Any]] = []
            for step in steps:
                expanded.extend([step] * int(step.get("times", 1)))
            self.steps[route] = expanded
        self.auto: dict[str, Any] | None = server.get("auto")
        self.running = 0
        self.waiting: list[str] = []
        self.polls: dict[str, int] = {}
        self.opened = 0
        self.open_now: set[str] = set()
        self.max_open = 0
        #: Окно предела: когда началось, сколько принято по каждому пределу, кому отказано.
        self.window_from = 0.0
        self.taken: dict[str, int] = {}
        self.refused: set[str] = set()
        self.max_refused = 0
        self.not_scripted: list[str] = []
        stub = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            #: Заголовки и тело уходят одним пакетом: при повторном использовании соединения две записи подряд ждут
            #: отложенного подтверждения клиента около 40 мс на запрос.
            wbufsize = 1 << 16

            def log_message(self, format: str, *args: object) -> None:
                pass

            def do_GET(self) -> None:
                stub.handle(self)

            def do_POST(self) -> None:
                stub.handle(self)

            def do_PUT(self) -> None:
                stub.handle(self)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.daemon_threads = True
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()

    # --- разбор запроса -------------------------------------------------------------------------------------------

    @staticmethod
    def route_of(method: str, path: str) -> str:
        path = path.split("?", 1)[0]
        short = path[len(API) :] if path.startswith(API) else path
        if method == "PUT" and short.startswith("/put/"):
            return "put"
        if method == "GET" and short.startswith("/get/"):
            return "download"
        if method == "GET" and short in {"/balance", "/projects"}:
            return short[1:]
        if method == "POST" and short == "/uploads":
            return "uploads"
        if method == "POST" and short == "/quote":
            return "quote"
        if method == "POST" and short == "/tasks/cancel":
            return "cancel_many"
        if method == "POST" and re.fullmatch(r"/tasks/[^/]+/confirm", short):
            return "confirm"
        if method == "POST" and re.fullmatch(r"/tasks/[^/]+/cancel", short):
            return "cancel"
        if method == "GET" and re.fullmatch(r"/tasks/[^/]+", short):
            return "status"
        return "unknown"

    def next_step(self, route: str) -> dict[str, Any] | None:
        steps = self.steps.get(route)
        if not steps:
            return None
        index = self.counters.get(route, 0)
        self.counters[route] = index + 1
        return steps[min(index, len(steps) - 1)]

    def body_of(self, step: dict[str, Any]) -> object:
        raw: Any = copy.deepcopy(step.get("body"))
        given: dict[str, Any] = cast("dict[str, Any]", raw) if isinstance(raw, dict) else {}
        if "@" in given:
            merged: dict[str, Any] = copy.deepcopy(self.fixtures[given["@"]])
            merged.update({key: value for key, value in given.items() if key != "@"})
            return _fill(merged, self.base)
        return _fill(raw, self.base)  # pyright: ignore[reportUnknownArgumentType]  # разобранный JSON

    # --- обработка ------------------------------------------------------------------------------------------------

    def handle(self, handler: BaseHTTPRequestHandler) -> None:
        headers = {name.lower(): value for name, value in handler.headers.items()}
        request = Request(handler.command, handler.path, headers)
        route = self.route_of(handler.command, handler.path)
        with self.lock:
            step = self.next_step(route)
            if self.record:
                self.requests.append(request)
        fault = (step or {}).get("fault", "")
        request.fault = fault
        if fault == "drop_before":
            self.drop(handler)
            return
        length = int(headers.get("content-length") or 0)
        if route == "put":
            self.read_put(handler, request, length, half=fault == "drop_mid_put")
            if fault in {"drop_mid_put", "drop_after"}:
                self.drop(handler)
                return
        elif length:
            raw = handler.rfile.read(length)
            request.length = len(raw)
            try:
                request.body = json.loads(raw)
            except ValueError:
                request.body = None
        if fault == "drop_after":
            self.drop(handler)
            return
        status, extra, payload = self.answer(route, request, step)
        self.send(handler, status, extra, payload)

    def read_put(self, handler: BaseHTTPRequestHandler, request: Request, length: int, *, half: bool) -> None:
        digest = hashlib.sha256()
        left = length // 2 if half else length
        total = 0
        while left > 0:
            chunk = handler.rfile.read(min(_CHUNK, left))
            if not chunk:
                break
            digest.update(chunk)
            total += len(chunk)
            left -= len(chunk)
        request.length = total
        request.sha256 = digest.hexdigest()

    @staticmethod
    def drop(handler: BaseHTTPRequestHandler) -> None:
        handler.close_connection = True
        with contextlib.suppress(OSError):
            handler.connection.shutdown(socket.SHUT_RDWR)

    @staticmethod
    def send(handler: BaseHTTPRequestHandler, status: int, extra: dict[str, str], payload: bytes) -> None:
        handler.send_response(status)
        for name, value in extra.items():
            handler.send_header(name, value)
        handler.send_header("Content-Length", str(len(payload)))
        handler.end_headers()
        handler.wfile.write(payload)

    def answer(self, route: str, request: Request, step: dict[str, Any] | None) -> tuple[int, dict[str, str], bytes]:
        if route == "download" and (step is None or step.get("echo")):
            return 200, {"Content-Type": "video/mp4"}, READY
        if self.auto is not None and step is None:
            return self.auto_answer(route, request)
        if route == "cancel_many" and (step is None or step.get("echo")):
            return self.echo_cancel_many(request)
        if step is None:
            with self.lock:
                self.not_scripted.append(request.label)
            return 500, {}, json.dumps({"error": {"code": "not_scripted", "message": request.label}}).encode()
        body = self.body_of(step)
        payload = b"" if body is None else json.dumps(body).encode()
        extra = dict(step.get("headers", {}))
        if payload:
            extra.setdefault("Content-Type", "application/json")
        return int(step.get("status", 200)), extra, payload

    def echo_cancel_many(self, request: Request) -> tuple[int, dict[str, str], bytes]:
        sent: dict[str, Any] = request.body or {}
        tasks: list[Any] = sent.get("tasks", [])
        results: list[dict[str, Any]] = []
        for task in tasks:
            if str(task).startswith("x"):
                results.append({"task": task, "error": {"code": "not_found"}})
            else:
                results.append({"task": task, "state": "cancelled", "refunded": 0.5})
        body = {"results": results, "balance": 99.0}
        return 200, {"Content-Type": "application/json"}, json.dumps(body).encode()

    # --- режим `auto`: задания ведёт сам сервер ---------------------------------------------------------------------

    def over_limit(self, name: str, code: str, who: str) -> tuple[int, dict[str, str], bytes] | None:
        """Отказ по пределу окна (вызывается под замком) или `None`: запрос принят и засчитан."""
        auto = self.auto or {}
        limit = auto.get(f"{name}_limit")
        if limit is None:
            return None
        window = float(auto["window"])
        now = time.monotonic()
        if now - self.window_from >= window:
            self.window_from, self.taken, self.refused = now, {}, set()
        if self.taken.get(name, 0) < int(limit):
            self.taken[name] = self.taken.get(name, 0) + 1
            return None
        self.refused.add(who)
        self.max_refused = max(self.max_refused, len(self.refused))
        left = round(self.window_from + window - now, 3)
        body = {"error": {"code": code, "message": "the limit of the window", "retry_after": max(left, 0.001)}}
        return 429, {"Content-Type": "application/json"}, json.dumps(body).encode()

    def auto_answer(self, route: str, request: Request) -> tuple[int, dict[str, str], bytes]:
        pool = int((self.auto or {}).get("pool", 100))
        head = {"Content-Type": "application/json"}
        with self.lock:
            if route == "uploads":
                # Кто получил отказ в адресе, ещё не назван: один отказ - одна попытка.
                if refusal := self.over_limit("upload", "too_many_uploads", f"address {len(self.refused)}"):
                    return refusal
                self.opened += 1
                task = f"a{self.opened}"
                self.open_now.add(task)
                self.max_open = max(self.max_open, len(self.open_now))
                slot: dict[str, Any] = {"url": f"{self.base}/put/{task}-video", "method": "PUT", "headers": {}}
                body: Any = {"task": task, "state": "awaiting_upload", "expires_at": "2099-01-01T00:00:00Z",
                             "upload": {"video": slot, "files": {}}}  # fmt: skip
                return 201, head, json.dumps(body).encode()
            if route == "put":
                return 200, {}, b""
            task = request.path.split("/")[2] if request.path.startswith("/tasks/") else ""
            if route == "confirm":
                if refusal := self.over_limit("confirm", "rate_limited", task):
                    return refusal
                base: dict[str, Any] = {"task": task, "price": 1.0, "balance": 50.0, "warnings": [], "retry_after": 0}
                if self.running < pool:
                    self.running += 1
                    return 200, head, json.dumps({**base, "state": "queued"}).encode()
                self.waiting.append(task)
                position = len(self.waiting)
                return 202, head, json.dumps({**base, "state": "waiting", "queue_position": position}).encode()
            if route == "status":
                seen = self.polls.get(task, 0) + 1
                self.polls[task] = seen
                body = dict(self.fixtures["status"])
                body.update(task=task, progress=50 if seen == 1 else 100, state="processing" if seen == 1 else "done")
                if seen > 1:
                    body.update(url=f"{self.base}/get/{task}-result", file_name=f"{task}.mp4")
                    self.open_now.discard(task)
                    if task in self.waiting:
                        self.waiting.remove(task)
                    else:
                        self.running = max(0, self.running - 1)
                return 200, head, json.dumps(body).encode()
        return 404, head, json.dumps({"error": {"code": "not_found", "message": request.label}}).encode()
