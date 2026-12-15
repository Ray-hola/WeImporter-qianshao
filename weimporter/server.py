"""server：HTTP（标准库 ThreadingHTTPServer）。收发端推的批次，给前哨取批、收回执。

检查顺序：路径 → 令牌 → Content-Length → 体。每个回应都是 JSON（501 的标准库错误页除外），
带 Cache-Control: no-store。日志一行一条：时间、方法、路径、状态码、令牌名、batch_id、条数，
从不写记录内容和令牌。

POST 在读体之前就回应（404 / 401 / 413）时：先回应，再把声明的体读掉丢弃（最多 MAX_DRAIN，
总时限 REQUEST_TIMEOUT）再关。不读就关，内核会发 RST，对方收不到刚回的状态码。
"""
from __future__ import annotations

import json
import socket
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable

from . import taipei
from .envelope import BATCH_ID, MAX_BODY
from .store import Store

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 18813
MAX_RECEIPT_BODY = 16384  # 前哨回执体上限（字节）
REQUEST_TIMEOUT = 30  # 单次读写超时（秒）；排空体的总时限也是这个数
MAX_DRAIN = 2_000_000  # 提前回应后，最多读掉丢弃这么多字节的体

LOOPBACK = ("127.0.0.1", "::1", "localhost")
PUSH = "/v1/records/batches"
NEXT = "/v1/consumer/next"
RECEIPTS = "/v1/consumer/receipts"
# (方法, 路径) → 要哪种令牌；对不上的一律 404
ROUTES = {("POST", PUSH): "upload", ("GET", NEXT): "consumer", ("POST", RECEIPTS): "consumer"}


class _Gone(Exception):
    """对方断了或读超时：没什么可回的，安静结束。"""


def _stderr_log(line: str) -> None:
    sys.stderr.write(line + "\n")
    sys.stderr.flush()


def _clean(text: object, limit: int = 100) -> str:
    """进日志的字段：不可打印字符和空白换成 _，截短（防日志注入）。"""
    return "".join(c if c.isprintable() and not c.isspace() else "_" for c in str(text))[:limit]


def _parse(data: bytes) -> object:
    """严格按 UTF-8 解码再解析（不让 json 自己去猜 UTF-16/32）；不合法抛 ValueError。"""
    try:
        return json.loads(data.decode("utf-8"))
    except RecursionError:  # 嵌套太深（3.9 上 json 抛这个）
        raise ValueError("嵌套太深") from None


_ERROR_TEXT = {400: "请求格式不对", 414: "地址太长", 431: "请求头太长或太多", 505: "不支持这个 HTTP 版本"}


def make_handler(store: Store, log: Callable[[str], None] | None = None) -> type[BaseHTTPRequestHandler]:
    emit = log if log is not None else _stderr_log

    def write_log(line: str) -> None:
        try:
            emit(line)
        except Exception:  # 日志写不出去不能连累请求
            pass

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"  # 回完就关
        server_version = "WeImporter"
        sys_version = ""

        def setup(self):
            super().setup()
            self.connection.settimeout(REQUEST_TIMEOUT)  # 运行时才读，测试里可以改小
            self._token = self._batch = self._count = "-"  # 进日志的东西
            self._sent = False

        def handle(self):
            try:
                super().handle()
            except OSError:  # 请求行读到一半断了、读超时：不回应，不打 traceback
                self.close_connection = True

        # ---- 日志：send_response 每回一次就走这里一次，标准库自己回的错误页也算 ----

        def log_message(self, *args):  # 关掉标准库自带的请求日志
            pass

        def log_request(self, code="-", size="-"):
            path = (getattr(self, "path", None) or "-").split("?", 1)[0]  # 查询串里可能带令牌，不记
            write_log(" ".join((taipei(int(time.time())), _clean(self.command or "-", 16), _clean(path),
                                str(getattr(code, "value", code)), _clean(self._token, 64),
                                self._batch, str(self._count))))

        # ---- 分派 ----

        def do_GET(self):
            self._dispatch("GET")

        def do_POST(self):
            self._dispatch("POST")

        def send_error(self, code, message=None, explain=None):
            """标准库在解析请求时回的错误页（400 / 414 / 431 …）改走 JSON；501 保留标准库的页（spec §7）。
            文字固定，不带标准库拼进去的请求行。"""
            if code == 501:
                return super().send_error(code, message, explain)
            if self.request_version == "HTTP/0.9":  # 请求行都没解析出来：照样回带状态行和头的正经回应
                self.request_version = "HTTP/1.0"
            self._reply(int(code), {"error": _ERROR_TEXT.get(int(code), "请求不对")})

        def _dispatch(self, method: str) -> None:
            try:
                self._serve(method)
            except _Gone:
                self.close_connection = True
            except Exception as e:  # 没料到的错：只记异常类名，回应里不带细节
                write_log("%s 内部错误 %s" % (taipei(int(time.time())), type(e).__name__))
                if not self._sent:
                    self._reply(500, {"error": "服务出了点意外，请重试。"})

        def _serve(self, method: str) -> None:
            path = self.path.split("?", 1)[0]
            kind = ROUTES.get((method, path))
            if kind is None:
                return self._refuse(method, 404, {"error": "没有这个接口"})
            auth = self.headers.get("Authorization", "")
            name = store.check_token(kind, auth[7:]) if auth.startswith("Bearer ") else None
            if name is None:  # 没带、不对、吊销、种类不对，一律这一句
                return self._refuse(method, 401, {"error": "令牌不对"}, {"WWW-Authenticate": "Bearer"})
            self._token = name
            if method == "GET":
                batch = store.next_batch()
                if batch is not None:
                    self._batch, self._count = batch["batch_id"], batch["total"]
                return self._reply(200, {"batch": batch})
            data = self._read_body(MAX_BODY if path == PUSH else MAX_RECEIPT_BODY)
            if data is None:
                return
            if path == PUSH:
                self._push(name, data)
            else:
                self._receipt(data)

        def _declared(self) -> int | None:
            """请求声明的体长；没带、重复、不是十进制数字返回 None。长得离谱的数字按 10**12 算（一定超限）。"""
            values = self.headers.get_all("Content-Length") or []
            text = values[0].strip() if len(values) == 1 else ""
            if not (text.isascii() and text.isdigit()):
                return None
            digits = text.lstrip("0") or "0"
            return int(digits) if len(digits) <= 12 else 10 ** 12

        def _read_body(self, limit: int) -> bytes | None:
            """Content-Length 不对或太大就回应并返回 None（太大：先回 413，再排空体）；对方断了抛 _Gone。"""
            size = self._declared()
            if size is None:
                self._reply(400, {"error": "要带数字的 Content-Length"})
                return None
            if size > limit:
                self._refuse("POST", 413, {"error": "体太大了"})
                return None
            try:
                data = self.rfile.read(size)
            except OSError:
                raise _Gone from None
            if len(data) < size:  # 没发够就断了
                raise _Gone
            return data

        def _refuse(self, method: str, status: int, obj: object, extra: dict | None = None) -> None:
            """体还没读就拒绝：先回应；POST 再把体排空（回应先到，才不会被 RST 吃掉）。"""
            self._reply(status, obj, extra)
            if method == "POST":
                self._drain()

        def _drain(self) -> None:
            """读掉并丢弃声明的体（最多 MAX_DRAIN 字节），总时限 REQUEST_TIMEOUT 秒，然后关连接。
            总时限不只是单次读的超时：慢慢滴的客户端也只能占住线程这么久。没声明长度就没得排。"""
            self.close_connection = True
            left = min(self._declared() or 0, MAX_DRAIN)
            deadline = time.monotonic() + REQUEST_TIMEOUT
            try:
                while left > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    self.connection.settimeout(remaining)
                    chunk = self.rfile.read1(min(left, 65536))
                    if not chunk:  # 对方发完关了写端
                        break
                    left -= len(chunk)
            except OSError:  # 超时或对方断了：回应已经发出去了，不用再说什么
                pass

        def _push(self, origin: str, data: bytes) -> None:
            try:
                envelope = _parse(data)
            except ValueError:
                return self._reply(400, {"error": "体不是合法的 JSON"})
            if isinstance(envelope, dict):  # 日志只要 batch_id 和条数；batch_id 格式对才记
                bid = envelope.get("batch_id")
                if isinstance(bid, str) and BATCH_ID.fullmatch(bid):
                    self._batch = bid
                if isinstance(envelope.get("records"), list):
                    self._count = len(envelope["records"])
            try:
                status, body = store.ingest(envelope, origin)
            except RecursionError:  # 解析勉强过了、验信封时爆栈：同样算坏 JSON，不是服务的错
                return self._reply(400, {"error": "体不是合法的 JSON"})
            self._reply(status, body)

        def _receipt(self, data: bytes) -> None:
            try:
                obj = _parse(data)
            except ValueError:
                obj = None
            if not (isinstance(obj, dict) and set(obj) == {"batch_id", "imported"}
                    and isinstance(obj["batch_id"], str) and BATCH_ID.fullmatch(obj["batch_id"])
                    and type(obj["imported"]) is int):
                return self._reply(400, {"error": "回执格式不对"})
            self._batch = obj["batch_id"]
            status, body = store.confirm(obj["batch_id"], obj["imported"])
            if status == 200:
                self._count = body["imported"]
            self._reply(status, body)

        def _reply(self, status: int, obj: object, extra: dict | None = None) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self._sent = True
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                for key, value in (extra or {}).items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(body)
            except OSError:  # 对方已经走了
                self.close_connection = True

    return Handler


class _Server(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        """handle() 里漏出来的异常：只记类名。默认实现会把 traceback 打到 stderr。"""
        try:
            _stderr_log("%s 内部错误 %s" % (taipei(int(time.time())), type(sys.exc_info()[1]).__name__))
        except Exception:  # 日志写不出去也不能再抛
            pass


class _Server6(_Server):
    address_family = socket.AF_INET6


def make_server(store: Store, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> ThreadingHTTPServer:
    """只听回环；host 不对在绑端口之前就拒绝。"""
    if host not in LOOPBACK:
        raise ValueError("只能听回环地址（127.0.0.1、::1、localhost）")
    cls = _Server6 if host == "::1" else _Server
    return cls((host, port), make_handler(store))
