"""server 的测试：HTTP 一律走 socketpair 交给真 Handler，不绑也不连任何真端口。"""
from __future__ import annotations

import contextlib
import http.client
import io
import json
import re
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from unittest import mock

from tests.helpers import make_envelope
from weimporter import server
from weimporter.envelope import MAX_BODY
from weimporter.store import Store

UNSET = object()
A_IDS = ["10000001@chatroom:1", "10000001@chatroom:2"]
B_IDS = ["10000001@chatroom:7"]
HEX64 = "a" * 64


class ServerTestBase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(Path(tmp.name) / "weimporter.sqlite3")
        self.up = self.store.add_token("upload", "发端甲")
        self.co = self.store.add_token("consumer", "前哨")
        self.lines: list[str] = []
        self.errors: list[BaseException] = []  # Handler 里漏出来的异常（不该有）
        self.seen: list[tuple[str, int, dict, bytes]] = []  # 每个回应：(路径, 状态, 头, 体)
        self.Handler = server.make_handler(self.store, log=self.lines.append)
        self.addCleanup(lambda: self.assertEqual(self.errors, []))

    def _serve(self, handler, sock):
        try:
            handler(sock, ("127.0.0.1", 1), None)
        except BaseException as e:  # noqa: BLE001 — 记下来，由 cleanup 断言没有
            self.errors.append(e)
        finally:
            sock.close()

    def call(self, method, path, body=None, token=None, headers=None, length=UNSET, raw=None,
             half_close=False, handler=None, wait=10, wire=None):
        """经 socketpair 发一个请求给真 Handler。POST 默认带 Content-Length；length=None 不带，
        给数字就按这个数声明。wire 给了就原样发这串字节（不拼请求头）。
        服务端提前回应时会把体排空再关：声明的比发的多时要 half_close=True，否则它会等到超时。
        返回 (状态, 头, 体字节)；服务端没回应时状态是 0。"""
        a, b = socket.socketpair()
        a.settimeout(20)  # 万一哪里写错了，别让测试挂住
        t = threading.Thread(target=self._serve, args=(handler or self.Handler, b))
        t.start()
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else b"")
        head = "%s %s HTTP/1.1\r\nHost: 127.0.0.1\r\n" % (method, path)
        if token is not None:
            head += "Authorization: Bearer %s\r\n" % token
        for k, v in (headers or {}).items():
            head += "%s: %s\r\n" % (k, v)
        if length is UNSET:
            length = len(data) if method == "POST" else None
        if length is not None:
            head += "Content-Length: %d\r\n" % length
        try:
            a.sendall(wire if wire is not None else head.encode("latin-1") + b"\r\n" + data)  # 头按 latin-1 发，和服务端解码一致
            if half_close:
                a.shutdown(socket.SHUT_WR)
        except OSError:  # 服务端不读体就回了、关了连接：回应还在缓冲里，照样读
            pass
        out = b""
        while True:
            chunk = a.recv(65536)
            if not chunk:
                break
            out += chunk
        t.join(wait)
        self.assertFalse(t.is_alive(), "处理线程没结束")
        a.close()
        if not out:
            return 0, {}, b""
        top, _, content = out.partition(b"\r\n\r\n")
        lines = top.decode("latin-1").split("\r\n")
        hdrs = {k.lower(): v.strip() for k, _, v in (ln.partition(":") for ln in lines[1:])}
        status = int(lines[0].split(" ", 2)[1])
        self.seen.append((path, status, hdrs, content))
        return status, hdrs, content

    # ---- 分步客户端：先发头、读回应、再发体，看服务端是不是先回应后排空 ----

    def open_conn(self):
        """开一条连接，真 Handler 在另一个线程里跑；返回 (客户端 socket, 线程)。"""
        a, b = socket.socketpair()
        a.settimeout(20)
        t = threading.Thread(target=self._serve, args=(self.Handler, b))
        t.start()
        self.addCleanup(a.close)
        return a, t

    @staticmethod
    def head(path, token, length):
        return ("POST %s HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer %s\r\n"
                "Content-Length: %d\r\n\r\n" % (path, token, length)).encode("latin-1")

    @staticmethod
    def read_response(a):
        """按 Content-Length 读一个回应，不等 EOF；返回 (状态, 头, 体字节)。"""
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = a.recv(65536)
            assert chunk, "回应头还没读完连接就断了"
            buf += chunk
        top, _, content = buf.partition(b"\r\n\r\n")
        lines = top.decode("latin-1").split("\r\n")
        hdrs = {k.lower(): v.strip() for k, _, v in (ln.partition(":") for ln in lines[1:])}
        while len(content) < int(hdrs["content-length"]):
            chunk = a.recv(65536)
            assert chunk, "回应体还没读完连接就断了"
            content += chunk
        return int(lines[0].split(" ", 2)[1]), hdrs, content

    def assert_eof(self, a, t):
        """读到 EOF（服务端关了连接），处理线程也结束了。"""
        self.assertEqual(a.recv(65536), b"")
        t.join(10)
        self.assertFalse(t.is_alive(), "处理线程没结束")

    def jcall(self, method, path, body=None, token=None, **kw):
        """返回 (状态, 解析后的 JSON 体)。"""
        s, h, c = self.call(method, path, body, token=token, **kw)
        return s, json.loads(c)

    def push(self, envelope=None, token=UNSET, **kw):
        envelope = make_envelope(ids=A_IDS) if envelope is None else envelope
        return self.jcall("POST", server.PUSH, envelope, token=self.up if token is UNSET else token, **kw)

    def next(self, token=UNSET, **kw):
        return self.jcall("GET", server.NEXT, token=self.co if token is UNSET else token, **kw)

    def receipt(self, body, token=UNSET, **kw):
        return self.jcall("POST", server.RECEIPTS, body, token=self.co if token is UNSET else token, **kw)


class PushTest(ServerTestBase):
    def test_push_202_and_resend(self):
        env = make_envelope(ids=A_IDS)
        want = {"batch_id": env["batch_id"], "total": 2, "imported": 0, "status": "received"}
        self.assertEqual(self.push(env), (202, want))
        self.assertEqual(self.push(env), (202, want))  # 重发：同一份回执
        self.assertEqual(self.store.stats()["batches"], 1)

    def test_push_status_table(self):
        good = make_envelope(ids=A_IDS)
        bad_schema = dict(good, schema="wechat-message/2")
        bad_id = dict(good, batch_id="0" * 64)
        no_records = dict(good, records=[])
        test_batch = make_envelope(ids=B_IDS, kind="test")
        U, C = self.up, self.co
        P, Cj = server.PUSH, "application/json"
        cases = [  # (名字, 请求参数, 状态, 错误文案或 None)
            ("错路径", ("POST", "/nope", good, U), 404, "没有这个接口"),
            ("GET 推送路径", ("GET", P, None, U), 404, "没有这个接口"),
            ("POST 前哨 next", ("POST", server.NEXT, good, C), 404, "没有这个接口"),
            ("GET 前哨 receipts", ("GET", server.RECEIPTS, None, C), 404, "没有这个接口"),
            ("结尾多斜杠", ("POST", P + "/", good, U), 404, "没有这个接口"),
            ("先看路径：没令牌的错路径也是 404", ("POST", "/nope", good, None), 404, "没有这个接口"),
            ("没令牌", ("POST", P, good, None), 401, "令牌不对"),
            ("令牌不对", ("POST", P, good, "x" * 43), 401, "令牌不对"),
            ("拿消费令牌推", ("POST", P, good, C), 401, "令牌不对"),
            ("先看令牌：没令牌又没长度", ("POST", P, good, None, {"length": None}), 401, "令牌不对"),
            ("没 Content-Length", ("POST", P, good, U, {"length": None}), 400, "要带数字的 Content-Length"),
            ("Content-Length 是 abc", ("POST", P, good, U, {"length": None, "headers": {"Content-Length": "abc"}}),
             400, "要带数字的 Content-Length"),
            ("Content-Length 是负数", ("POST", P, good, U, {"length": None, "headers": {"Content-Length": "-5"}}),
             400, "要带数字的 Content-Length"),
            ("Content-Length 带小数", ("POST", P, good, U, {"length": None, "headers": {"Content-Length": "1.5"}}),
             400, "要带数字的 Content-Length"),
            ("Content-Length 是上标数字（isdigit 为真、int 会抛）",
             ("POST", P, good, U, {"length": None, "headers": {"Content-Length": "\xb2"}}),
             400, "要带数字的 Content-Length"),
            ("Content-Length 重复", ("POST", P, good, U, {"length": 10, "headers": {"Content-Length": "10"}}),
             400, "要带数字的 Content-Length"),
            ("Content-Length 为空", ("POST", P, good, U, {"length": None, "headers": {"Content-Length": ""}}),
             400, "要带数字的 Content-Length"),
            ("体超 1,000,000 字节", ("POST", P, None, U, {"raw": b"{}", "length": MAX_BODY + 1, "half_close": True}),
             413, "体太大了"),
            ("体大得离谱", ("POST", P, None, U, {"raw": b"{}", "length": 10 ** 30, "half_close": True}),
             413, "体太大了"),
            ("体不是 JSON", ("POST", P, None, U, {"raw": b"not json"}), 400, "体不是合法的 JSON"),
            ("体是 JSON 数组", ("POST", P, None, U, {"raw": b"[1, 2]"}), 400, "信封必须是 JSON 对象"),
            ("体是 null", ("POST", P, None, U, {"raw": b"null"}), 400, "信封必须是 JSON 对象"),
            ("格式不对", ("POST", P, no_records, U), 400, None),
            ("schema 不认识", ("POST", P, bad_schema, U), 422, None),
            ("batch_id 对不上", ("POST", P, bad_id, U), 409, "batch_id 和内容对不上"),
            ("测试批", ("POST", P, test_batch, U), 202, None),
            ("收下", ("POST", P, good, U), 202, None),
            ("重发", ("POST", P, good, U), 202, None),
            ("带查询串照样认", ("POST", P + "?a=1", good, U), 202, None),
        ]
        for case in cases:
            name, req, status, error = case
            with self.subTest(name):
                method, path, body, token = req[:4]
                kw = req[4] if len(req) > 4 else {}
                s, h, c = self.call(method, path, body, token=token, **kw)
                self.assertEqual(s, status, c)
                payload = json.loads(c)
                if error is not None:
                    self.assertEqual(payload, {"error": error})
                if status == 401:
                    self.assertEqual(h["www-authenticate"], "Bearer")
                else:
                    self.assertNotIn("www-authenticate", h)
                if status == 202:
                    self.assertEqual(set(payload), {"batch_id", "total", "imported", "status"})

    def test_test_batch_is_202_and_not_stored(self):
        env = make_envelope(ids=B_IDS, kind="test")
        self.assertEqual(self.push(env), (202, {"batch_id": env["batch_id"], "total": 1,
                                                "imported": 0, "status": "test"}))
        self.assertEqual(self.store.stats()["batches"], 0)

    def test_body_limit_is_inclusive(self):
        # 恰好 1,000,000 字节照读（内容不是 JSON，所以是 400）；多一个字节才 413
        s, _, c = self.call("POST", server.PUSH, token=self.up, raw=b" " * MAX_BODY)
        self.assertEqual((s, json.loads(c)), (400, {"error": "体不是合法的 JSON"}))
        s, _, c = self.call("POST", server.PUSH, token=self.up, raw=b"{}", length=MAX_BODY + 1, half_close=True)
        self.assertEqual((s, json.loads(c)), (413, {"error": "体太大了"}))

    def test_413_replies_before_body_then_drains(self):
        # 只发头：413 先到（不等体）；体随后发完，服务端读掉丢弃，之后才关连接（R7）
        a, t = self.open_conn()
        a.sendall(self.head(server.PUSH, self.up, MAX_BODY + 1))
        s, h, c = self.read_response(a)  # 按 Content-Length 读完回应，没等 EOF
        self.assertEqual((s, json.loads(c)), (413, {"error": "体太大了"}))
        self.assertEqual(h["cache-control"], "no-store")
        self.assertTrue(t.is_alive())  # 回完应还在等体，没有急着关
        a.sendall(b" " * (MAX_BODY + 1))  # 服务端在排空，所以发得完
        self.assert_eof(a, t)
        self.assertEqual(self.store.stats()["batches"], 0)  # 体没被当成批收下

    def test_garbage_bodies_are_400(self):
        bodies = {"非法 UTF-8（像 UTF-16 的 BOM）": b"\xff\xfe",
                  "UTF-16 编码的 JSON": '{"a": 1}'.encode("utf-16"),
                  "UTF-8 BOM": b"\xef\xbb\xbf{}",
                  "1 万个左方括号": b"[" * 10000,
                  "10 万个左方括号": b"[" * 100000,
                  "空体": b"",
                  "只有空白": b"  \n",
                  "截断的 JSON": b'{"schema": "wechat-message/1", ',
                  "NUL 字节": b"\x00\x00",
                  "大整数": b"1" * 5000}
        for name, raw in bodies.items():
            with self.subTest("推送：" + name):
                s, payload = self.push(raw=raw, envelope={})  # raw 优先，envelope 不会被发
                self.assertEqual(s, 400, payload)
                self.assertIn("error", payload)
            if len(raw) > server.MAX_RECEIPT_BODY:  # 回执体有 16 KB 上限，更大的是 413（别处测）
                continue
            with self.subTest("回执：" + name):
                s, payload = self.receipt(None, raw=raw)
                self.assertEqual((s, payload), (400, {"error": "回执格式不对"}))

    def test_body_must_be_utf8_json(self):
        # 合法信封换成 UTF-16 / 带 BOM 的 UTF-8：不能被 json 自己猜出来收下
        text = json.dumps(make_envelope(ids=A_IDS))
        for name, raw in (("UTF-16", text.encode("utf-16")), ("UTF-16LE", text.encode("utf-16-le")),
                          ("UTF-32", text.encode("utf-32")), ("UTF-8 BOM", b"\xef\xbb\xbf" + text.encode())):
            with self.subTest(name):
                s, payload = self.push(raw=raw, envelope={})
                self.assertEqual(s, 400, payload)
        self.assertEqual(self.store.stats()["batches"], 0)
        self.assertEqual(self.push(raw=text.encode(), envelope={})[0], 202)  # 对照：UTF-8 就收

    def test_deep_nesting_never_500(self):
        # 嵌套深度在各解释器的递归上限附近：解析、验信封都不能把它变成 500
        head = json.dumps(make_envelope(ids=A_IDS))[:-1]
        # 3.9 的递归上限 1000 上下有一段「解析过了、验信封爆栈」的深度，所以把整段扫一遍
        depths = [50, 400, 900] + list(range(960, 1010)) + [1100, 1500, 5000, 100000]
        for depth in depths:
            with self.subTest(depth=depth):
                raw = (head + ', "x": ' + "[" * depth + "]" * depth + "}").encode()
                s, payload = self.push(raw=raw, envelope={})
                self.assertIn(s, (202, 400), payload)

    def test_client_gone_mid_body_is_silent(self):
        # 声明 100 字节、只发 10 字节就关了写端：不回应、不抛异常（cleanup 里查 errors）
        s, _, c = self.call("POST", server.PUSH, token=self.up, raw=b"0123456789", length=100, half_close=True)
        self.assertEqual((s, c), (0, b""))

    def test_short_body_times_out(self):
        # 声明 100 字节、只发 10 字节、也不关：读体超时后直接结束，不回应、不打 traceback
        err = io.StringIO()
        with mock.patch.object(server, "REQUEST_TIMEOUT", 1), contextlib.redirect_stderr(err):
            t0 = time.monotonic()
            s, _, c = self.call("POST", server.PUSH, token=self.up, raw=b"0123456789", length=100, wait=3)
            elapsed = time.monotonic() - t0
        self.assertEqual((s, c), (0, b""))
        self.assertLess(elapsed, 3)
        self.assertNotIn("Traceback", err.getvalue())
        self.assertEqual(err.getvalue(), "")

    def test_silent_connection_times_out(self):
        # 连上来什么都不发：读请求行超时，同样安静结束
        err = io.StringIO()
        with mock.patch.object(server, "REQUEST_TIMEOUT", 1), contextlib.redirect_stderr(err):
            a, b = socket.socketpair()
            a.settimeout(10)
            t = threading.Thread(target=self._serve, args=(self.Handler, b))
            t.start()
            self.assertEqual(a.recv(10), b"")  # 服务端 1 秒后关连接
            t.join(3)
            a.close()
        self.assertFalse(t.is_alive())
        self.assertEqual(err.getvalue(), "")


class DrainTest(ServerTestBase):
    """POST 在读体之前就回应（401 / 404 / 413）：先回应，再排空声明的体，才不会被 RST 吃掉回应。"""

    def test_early_replies_reply_first_then_drain_whole_body(self):
        big = 600_000
        cases = [  # (名字, 路径, 令牌, 声明的体长, 状态)
            ("推送 413", server.PUSH, self.up, MAX_BODY + 1, 413),
            ("回执 413", server.RECEIPTS, self.co, server.MAX_RECEIPT_BODY + 1, 413),
            ("令牌不对 401", server.PUSH, "x" * 43, big, 401),
            ("拿消费令牌推 401", server.PUSH, self.co, big, 401),
            ("回执口令牌不对 401", server.RECEIPTS, "x" * 43, big, 401),
            ("路径不对 404", "/nope", self.up, big, 404),
            ("前哨 next 上 POST 404", server.NEXT, self.co, big, 404),
        ]
        for name, path, token, length, status in cases:
            with self.subTest(name):
                a, t = self.open_conn()
                a.sendall(self.head(path, token, length))
                s, h, c = self.read_response(a)
                self.assertEqual(s, status, c)
                self.assertEqual(h["cache-control"], "no-store")
                self.assertTrue(t.is_alive())
                a.sendall(b" " * length)  # 整个体都发得出去：服务端在读
                self.assert_eof(a, t)
        self.assertEqual(self.store.stats()["batches"], 0)

    def test_drain_stops_at_cap(self):
        # 声明 10**30：只读掉 MAX_DRAIN 字节就关，不傻等剩下的
        self.assertEqual(server.MAX_DRAIN, 2_000_000)
        a, t = self.open_conn()
        a.sendall(self.head(server.PUSH, self.up, 10 ** 30))
        self.assertEqual(self.read_response(a)[0], 413)
        a.sendall(b" " * server.MAX_DRAIN)  # 不半关：只要读够了，服务端自己关
        self.assert_eof(a, t)
        with self.assertRaises(OSError):  # 服务端已经关了
            a.sendall(b" " * 10)

    def test_drain_counts_body_bytes_already_buffered(self):
        # 头和一部分体一起到的（体已经进了缓冲区）：算在声明的长度里，不会多等
        a, t = self.open_conn()
        a.sendall(self.head(server.PUSH, "x" * 43, 5000) + b" " * 4000)
        self.assertEqual(self.read_response(a)[0], 401)
        a.sendall(b" " * 1000)
        self.assert_eof(a, t)

    def test_drain_ends_when_client_half_closes(self):
        a, t = self.open_conn()
        a.sendall(self.head(server.PUSH, self.up, 10 ** 30))
        self.assertEqual(self.read_response(a)[0], 413)
        a.sendall(b" " * 1000)
        a.shutdown(socket.SHUT_WR)
        self.assert_eof(a, t)

    def test_drain_stall_is_cut_off_by_deadline(self):
        # 声明了、一个字节也不发、也不关：排空等到总时限就放弃，回应早就发出去了
        with mock.patch.object(server, "REQUEST_TIMEOUT", 1):
            t0 = time.monotonic()
            s, _, c = self.call("POST", server.PUSH, token=self.up, raw=b"", length=MAX_BODY + 1, wait=5)
            elapsed = time.monotonic() - t0
        self.assertEqual((s, json.loads(c)), (413, {"error": "体太大了"}))
        self.assertGreaterEqual(elapsed, 0.8)  # 确实等了（排空了）
        self.assertLess(elapsed, 4)

    def test_drain_slow_drip_is_cut_off_by_overall_deadline(self):
        # 每 0.2 秒滴一个字节：单次读从不超时，只有总时限能把它掐掉
        with mock.patch.object(server, "REQUEST_TIMEOUT", 1):
            a, t = self.open_conn()
            a.sendall(self.head(server.PUSH, self.up, MAX_BODY + 1))
            self.assertEqual(self.read_response(a)[0], 413)
            t0 = time.monotonic()
            try:
                while time.monotonic() - t0 < 6:
                    a.sendall(b"x")
                    time.sleep(0.2)
            except OSError:  # 服务端到点关了连接
                pass
            elapsed = time.monotonic() - t0
            t.join(3)
        self.assertFalse(t.is_alive())
        self.assertLess(elapsed, 4)  # 没有总时限的话，会一直陪它滴到 6 秒

    def test_only_post_is_drained(self):
        # GET 声明了体也不等：回完就关
        with mock.patch.object(server, "REQUEST_TIMEOUT", 5):
            t0 = time.monotonic()
            s, _, _ = self.call("GET", "/nope", length=100)
            elapsed = time.monotonic() - t0
        self.assertEqual(s, 404)
        self.assertLess(elapsed, 3)

    def test_missing_or_bad_content_length_is_nothing_to_drain(self):
        # 没声明体长：没得排，回完就关（401 / 404 在读 Content-Length 之前）
        with mock.patch.object(server, "REQUEST_TIMEOUT", 5):
            t0 = time.monotonic()
            for path, token in ((server.PUSH, "x" * 43), ("/nope", self.up)):
                for extra in ({"length": None}, {"length": None, "headers": {"Content-Length": "abc"}}):
                    s, _, _ = self.call("POST", path, token=token, raw=b"", **extra)
                    self.assertIn(s, (401, 404))
            self.assertLess(time.monotonic() - t0, 3)


class InteropTest(ServerTestBase):
    """拿 http.client（发端 urllib 底下的库）当客户端：它先把整个体发完才读回应。
    服务端提前回应后不读体就关的话，发送途中连接就断了，状态码永远读不到——
    发端会把 413 / 401 当成网络错误重试，而不是搁置 / 报「令牌不对」。"""

    def send(self, path, token, body):
        a, b = socket.socketpair()
        t = threading.Thread(target=self._serve, args=(self.Handler, b))
        t.start()
        conn = http.client.HTTPConnection("weimporter.invalid", 80, timeout=20)
        conn.sock = a  # 不会真连：sock 已设好
        try:
            conn.request("POST", path, body=body, headers={"Authorization": "Bearer " + token,
                                                           "Content-Type": "application/json"})
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read())
        finally:
            conn.close()
            t.join(10)
            self.assertFalse(t.is_alive(), "处理线程没结束")

    def test_oversized_push_reads_413(self):
        self.assertEqual(self.send(server.PUSH, self.up, b" " * (MAX_BODY + 1)), (413, {"error": "体太大了"}))

    def test_oversized_receipt_reads_413(self):
        body = b" " * (server.MAX_RECEIPT_BODY + 1)
        self.assertEqual(self.send(server.RECEIPTS, self.co, body), (413, {"error": "体太大了"}))

    def test_large_body_with_wrong_token_reads_401(self):
        self.assertEqual(self.send(server.PUSH, "x" * 43, b" " * 500_000), (401, {"error": "令牌不对"}))
        revoked = self.store.add_token("upload", "旧的")
        self.store.revoke_token("旧的")
        self.assertEqual(self.send(server.PUSH, revoked, b" " * MAX_BODY), (401, {"error": "令牌不对"}))

    def test_large_body_on_wrong_path_reads_404(self):
        self.assertEqual(self.send("/nope", self.up, b" " * 500_000), (404, {"error": "没有这个接口"}))

    def test_control_normal_push_still_works(self):
        env = make_envelope(ids=A_IDS)
        s, payload = self.send(server.PUSH, self.up, json.dumps(env).encode())
        self.assertEqual((s, payload["status"]), (202, "received"))


class ConsumerTest(ServerTestBase):
    def test_consumer_next_and_receipts(self):
        env = make_envelope(ids=A_IDS)
        self.assertEqual(self.next(), (200, {"batch": None}))  # 还没有
        self.push(env)
        s, payload = self.next()
        self.assertEqual(s, 200)
        batch = payload["batch"]
        self.assertEqual((batch["batch_id"], batch["source_id"], batch["total"], batch["kind"]),
                         (env["batch_id"], "wechat-05ff5a4fa2a2", 2, "live"))
        self.assertEqual(batch["group"], {"id": "8f7a0b44", "name": "情报"})
        self.assertEqual(batch["records"], env["records"])  # 原样给
        self.assertEqual(self.next(), (200, payload))  # 没回报之前还是这一批
        s, rec = self.receipt({"batch_id": env["batch_id"], "imported": 2})
        self.assertEqual((s, rec), (200, {"batch_id": env["batch_id"], "total": 2, "imported": 2,
                                          "status": "imported"}))
        self.assertEqual(self.next(), (200, {"batch": None}))
        # 发端再推同一批，看到前哨已收下
        self.assertEqual(self.push(env), (202, {"batch_id": env["batch_id"], "total": 2, "imported": 2,
                                                "status": "imported"}))

    def test_next_skips_batch_with_bad_body(self):
        # 正文坏了的批排在最前面：next 不 500，跳过它给下一批；这批记成放弃
        bad, good = make_envelope(ids=A_IDS), make_envelope(ids=B_IDS)
        self.push(bad)
        self.push(good)
        with contextlib.closing(sqlite3.connect(self.store.path)) as db, db:
            db.execute("UPDATE records SET body = '{\"坏' WHERE owner_batch = ?", (bad["batch_id"],))
        s, payload = self.next()
        self.assertEqual((s, payload["batch"]["batch_id"]), (200, good["batch_id"]))
        self.assertEqual([(b["batch_id"], b["given_up"]) for b in self.store.given_up_batches()],
                         [(bad["batch_id"], "bad_body")])
        self.assertEqual(self.receipt({"batch_id": good["batch_id"], "imported": 1})[0], 200)
        self.assertEqual(self.next(), (200, {"batch": None}))

    def test_partial_receipt(self):
        env = make_envelope(ids=A_IDS)
        self.push(env)
        s, rec = self.receipt({"batch_id": env["batch_id"], "imported": 1})
        self.assertEqual((s, rec["status"], rec["imported"]), (200, "pending", 1))
        self.assertEqual(self.next(), (200, {"batch": None}))  # 15 分钟后才再给

    def test_consumer_errors(self):
        env = make_envelope(ids=A_IDS)
        self.push(env)
        bid = env["batch_id"]
        shape = {"error": "回执格式不对"}
        # 令牌：上传令牌不能用在前哨口
        self.assertEqual(self.next(token=self.up), (401, {"error": "令牌不对"}))
        self.assertEqual(self.receipt({"batch_id": bid, "imported": 0}, token=self.up), (401, {"error": "令牌不对"}))
        self.assertEqual(self.next(token=None)[0], 401)
        # 回执的形状：全是 400，且没碰库（批还在）
        bad = {"多一个键": {"batch_id": bid, "imported": 1, "extra": 1},
               "少 imported": {"batch_id": bid},
               "少 batch_id": {"imported": 1},
               "空对象": {},
               "imported 是 True": {"batch_id": bid, "imported": True},
               "imported 是 False": {"batch_id": bid, "imported": False},
               "imported 是 1.0": {"batch_id": bid, "imported": 1.0},
               "imported 是字符串": {"batch_id": bid, "imported": "1"},
               "imported 是 null": {"batch_id": bid, "imported": None},
               "batch_id 太短": {"batch_id": "abc", "imported": 1},
               "batch_id 大写": {"batch_id": "A" * 64, "imported": 1},
               "batch_id 后面带换行": {"batch_id": bid + "\n", "imported": 1},
               "batch_id 不是字符串": {"batch_id": 123, "imported": 1}}
        for name, body in bad.items():
            with self.subTest(name):
                self.assertEqual(self.receipt(body), (400, shape))
        for name, raw in {"数组": b"[1]", "字符串": b'"x"', "null": b"null", "不是 JSON": b"xx"}.items():
            with self.subTest("体是" + name):
                s, _, c = self.call("POST", server.RECEIPTS, token=self.co, raw=raw)
                self.assertEqual((s, json.loads(c)), (400, shape))
        # imported 超范围由 store 判：400 另一句话
        self.assertEqual(self.receipt({"batch_id": bid, "imported": 3}), (400, {"error": "imported 超出范围"}))
        self.assertEqual(self.receipt({"batch_id": bid, "imported": -1}), (400, {"error": "imported 超出范围"}))
        self.assertEqual(self.receipt({"batch_id": bid, "imported": 10 ** 20}), (400, {"error": "imported 超出范围"}))
        # 不存在的批
        self.assertEqual(self.receipt({"batch_id": HEX64, "imported": 0}), (404, {"error": "没有这一批"}))
        # 体 16385 字节：413（先回应、再排空体）；16384 字节照读
        s, _, c = self.call("POST", server.RECEIPTS, token=self.co, raw=b"x" * 10, length=server.MAX_RECEIPT_BODY + 1,
                            half_close=True)
        self.assertEqual((s, json.loads(c)), (413, {"error": "体太大了"}))
        s, _, c = self.call("POST", server.RECEIPTS, token=self.co, raw=b" " * server.MAX_RECEIPT_BODY)
        self.assertEqual((s, json.loads(c)), (400, shape))
        s, _, c = self.call("POST", server.RECEIPTS, token=self.co, length=None)
        self.assertEqual((s, json.loads(c)), (400, {"error": "要带数字的 Content-Length"}))
        # 前面所有错的回报都没动这一批
        self.assertEqual(self.next()[1]["batch"]["batch_id"], bid)

    def test_receipt_413_with_real_body(self):
        # 真发 16385 字节：回应在，体被排空
        s, _, c = self.call("POST", server.RECEIPTS, token=self.co, raw=b"x" * (server.MAX_RECEIPT_BODY + 1))
        self.assertEqual((s, json.loads(c)), (413, {"error": "体太大了"}))

    def test_receipt_repeat_is_harmless(self):
        env = make_envelope(ids=A_IDS)
        self.push(env)
        body = {"batch_id": env["batch_id"], "imported": 2}
        first = self.receipt(body)
        self.assertEqual(self.receipt(body), first)

    def test_next_ignores_query_string(self):
        self.push(make_envelope(ids=A_IDS))
        s, payload = self.jcall("GET", server.NEXT + "?limit=1", token=self.co)
        self.assertEqual((s, payload["batch"]["total"]), (200, 2))

    def test_revoke_takes_effect(self):
        env = make_envelope(ids=A_IDS)
        self.assertEqual(self.push(env)[0], 202)
        self.assertEqual(self.next()[0], 200)
        self.store.revoke_token("发端甲")
        self.assertEqual(self.push(env), (401, {"error": "令牌不对"}))  # 同一令牌，马上不行
        self.store.revoke_token("前哨")
        self.assertEqual(self.next(), (401, {"error": "令牌不对"}))


class ProtocolTest(ServerTestBase):
    def test_auth_header_variants(self):
        env = make_envelope(ids=A_IDS)
        t = self.up
        variants = ["bearer " + t, "Bearer  " + t, "Bearer ", "Bearer", "BEARER " + t, t,
                    "Basic " + t, "Token " + t, "Bearer " + t + " ", "Bearer " + t + "x", "Bearer x" + t[1:]]
        for value in variants:
            with self.subTest(value.replace(t, "<t>")):
                s, h, c = self.call("POST", server.PUSH, env, headers={"Authorization": value})
                self.assertEqual((s, json.loads(c), h["www-authenticate"]), (401, {"error": "令牌不对"}, "Bearer"))
        s, _, _ = self.call("POST", server.PUSH, env, headers={"Authorization": "Bearer " + t})
        self.assertEqual(s, 202)  # 对照：写对了就行
        # 令牌只认请求头：放在查询串或别的头里都不行
        for path, headers in ((server.PUSH + "?token=" + t, None), (server.PUSH, {"X-Token": t}),
                              (server.PUSH, {"Cookie": "token=" + t})):
            with self.subTest(path + str(headers)):
                self.assertEqual(self.call("POST", path, env, headers=headers)[0], 401)

    def test_every_response_no_store(self):
        env = make_envelope(ids=A_IDS)
        self.push(env)  # 202
        self.push(env, token=None)  # 401
        self.push(dict(env, batch_id="0" * 64))  # 409
        self.push(dict(env, schema="x/2"))  # 422
        self.push(raw=b"{", envelope={})  # 400
        self.call("POST", server.PUSH, token=self.up, raw=b"{}", length=MAX_BODY + 1, half_close=True)  # 413
        self.call("GET", "/nope")  # 404
        self.next()  # 200
        self.next(token=None)  # 401
        self.receipt({"batch_id": env["batch_id"], "imported": 1})  # 200
        self.receipt({"batch_id": HEX64, "imported": 0})  # 404
        with mock.patch.object(self.store, "ingest", side_effect=sqlite3.OperationalError("x")):
            self.push(env)  # 500
        self.assertEqual({s for _, s, _, _ in self.seen}, {200, 202, 400, 401, 404, 409, 413, 422, 500})
        for path, status, h, content in self.seen:
            with self.subTest(path=path, status=status):
                self.assertEqual(h["cache-control"], "no-store")
                self.assertEqual(h["content-type"], "application/json; charset=utf-8")
                self.assertEqual(int(h["content-length"]), len(content))
                self.assertIsInstance(json.loads(content.decode("utf-8")), dict)
                self.assertEqual(h["server"], "WeImporter")
                self.assertNotIn("python", json.dumps(h).lower())  # 不报 Python 版本

    def test_stdlib_parse_errors_are_json_no_store(self):
        # 请求行 / 请求头坏了，标准库自己回的错误页（400 / 414 / 431 / 505）也走 JSON + no-store
        head = b"GET /x HTTP/1.1\r\nHost: h\r\n"
        cases = [
            ("请求行只有一个词", b"SECRETXYZ\r\n\r\n", 400),
            ("请求行四个词", b"GET /x HTTP/1.1 SECRETXYZ\r\n\r\n", 400),
            ("版本写坏", b"GET /x HTTP/SECRETXYZ\r\n\r\n", 400),
            ("版本太高", b"GET /x HTTP/9.9\r\n\r\n", 505),
            ("请求行太长", b"GET /" + b"a" * 70000 + b" HTTP/1.1\r\n\r\n", 414),
            ("请求头太多", head + b"A: SECRETXYZ\r\n" * 150 + b"\r\n", 431),
            ("一行请求头太长", head + b"A: " + b"b" * 70000 + b"\r\n\r\n", 431),
        ]
        for name, wire, status in cases:
            with self.subTest(name):
                self.seen.clear()
                s, h, c = self.call("GET", "/", wire=wire)
                self.assertEqual(s, status, c)
                self.assertEqual(h["cache-control"], "no-store")
                self.assertEqual(h["content-type"], "application/json; charset=utf-8")
                self.assertEqual(int(h["content-length"]), len(c))
                self.assertEqual(h["server"], "WeImporter")
                payload = json.loads(c.decode("utf-8"))
                self.assertEqual(set(payload), {"error"})
                self.assertRegex(payload["error"], "[一-鿿]")  # 中文说明
                self.assertNotIn("SECRETXYZ", c.decode("utf-8"))  # 标准库拼进去的请求行不回显
        text = "\n".join(self.lines)
        self.assertNotIn("SECRETXYZ", text)
        self.assertEqual(len(self.lines), len(cases))  # 每个回应一行日志
        for line in self.lines:
            self.assertRegex(line, LogTest.LINE)

    def test_501_keeps_the_stdlib_page(self):
        s, h, c = self.call("PUT", server.PUSH, token=self.up, length=None)
        self.assertEqual(s, 501)
        self.assertTrue(h["content-type"].startswith("text/html"))  # spec §7：501 除外

    def test_unsupported_methods_are_501(self):
        for method in ("PUT", "DELETE", "HEAD", "OPTIONS", "PATCH"):
            with self.subTest(method):
                s, h, c = self.call(method, server.PUSH, token=self.up, length=None)
                self.assertEqual(s, 501)

    def test_handler_class_settings(self):
        H = self.Handler
        self.assertTrue(issubclass(H, BaseHTTPRequestHandler))
        self.assertEqual((H.protocol_version, H.server_version, H.sys_version), ("HTTP/1.0", "WeImporter", ""))
        self.assertEqual((server.DEFAULT_HOST, server.DEFAULT_PORT, server.MAX_RECEIPT_BODY, server.REQUEST_TIMEOUT),
                         ("127.0.0.1", 18813, 16384, 30))

    def test_500_without_detail(self):
        env = make_envelope(ids=A_IDS)
        boom = sqlite3.OperationalError("disk I/O error")
        for target, call in (("ingest", lambda: self.push(env)),
                             ("next_batch", lambda: self.next()),
                             ("confirm", lambda: self.receipt({"batch_id": HEX64, "imported": 0})),
                             ("check_token", lambda: self.push(env))):
            with self.subTest(target), mock.patch.object(self.store, target, side_effect=boom):
                s, payload = call()
                self.assertEqual((s, payload), (500, {"error": "服务出了点意外，请重试。"}))
        text = "\n".join(self.lines)
        self.assertNotIn("disk", text)  # 日志里也没有异常细节
        self.assertIn("OperationalError", text)  # 只有异常类名，运维能知道是库的事
        self.assertTrue(any(" 500 " in line for line in self.lines))

    def test_500_for_non_sqlite_errors(self):
        with mock.patch.object(self.store, "ingest", side_effect=RuntimeError("张三 一段文字")):
            s, payload = self.push()
        self.assertEqual((s, payload), (500, {"error": "服务出了点意外，请重试。"}))
        self.assertNotIn("张三", "\n".join(self.lines))


class LogTest(ServerTestBase):
    LINE = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d (\S+) (\S+) (\d{3}) (\S+) (\S+) (\S+)$")

    def parse(self, line):
        m = self.LINE.match(line)
        self.assertIsNotNone(m, line)
        return m.groups()

    def test_log_has_no_content_or_token(self):
        env = make_envelope(ids=A_IDS)
        self.assertEqual(self.push(env)[0], 202)
        self.next()
        self.receipt({"batch_id": env["batch_id"], "imported": 2})
        self.push(env, token="x" * 43)
        self.jcall("GET", server.NEXT + "?token=" + self.co, token=self.co)  # 查询串里带令牌：路径只记问号前
        text = "\n".join(self.lines)
        self.assertIn(env["batch_id"], text)
        for secret in ("一段文字", "张三", "群名", "情报", "wxid_abc", self.up, self.co, "x" * 43):
            self.assertNotIn(secret, text)
        self.assertEqual(len(self.lines), 5)  # 一个请求一行
        rows = [self.parse(line) for line in self.lines]
        bid = env["batch_id"]
        self.assertEqual(rows[0], ("POST", server.PUSH, "202", "发端甲", bid, "2"))
        self.assertEqual(rows[1], ("GET", server.NEXT, "200", "前哨", bid, "2"))
        self.assertEqual(rows[2], ("POST", server.RECEIPTS, "200", "前哨", bid, "2"))
        self.assertEqual(rows[3], ("POST", server.PUSH, "401", "-", "-", "-"))  # 令牌这关就挡了：体还没读
        self.assertEqual(rows[4], ("GET", server.NEXT, "200", "前哨", "-", "-"))  # 取空了

    def test_log_lines_for_failures(self):
        self.push(dict(make_envelope(ids=A_IDS), batch_id="0" * 64))  # 409：batch_id 格式对，记
        self.push(raw=b"{", envelope={})  # 400：没 batch_id
        self.call("GET", "/nope?x=1")
        self.call("PUT", server.PUSH, length=None)  # 标准库回的 501 也有一行
        rows = [self.parse(line) for line in self.lines]
        self.assertEqual(rows[0], ("POST", server.PUSH, "409", "发端甲", "0" * 64, "2"))
        self.assertEqual(rows[1], ("POST", server.PUSH, "400", "发端甲", "-", "-"))
        self.assertEqual(rows[2], ("GET", "/nope", "404", "-", "-", "-"))
        self.assertEqual(rows[3], ("PUT", server.PUSH, "501", "-", "-", "-"))

    def test_log_does_not_trust_client_text(self):
        # 路径里的控制字符不原样进日志；batch_id 格式不对不记
        env = dict(make_envelope(ids=A_IDS), batch_id="张三\n一段文字")
        self.push(env)
        self.call("GET", "/\x1b[31m" + "a" * 500)
        text = "\n".join(self.lines)
        self.assertNotIn("\x1b", text)
        self.assertNotIn("张三", text)
        self.assertEqual(len(self.lines), 2)
        for line in self.lines:
            self.assertLess(len(line), 200)

    def test_log_failure_does_not_break_request(self):
        def broken(line):
            raise OSError("stderr 关了")
        handler = server.make_handler(self.store, log=broken)
        s, _, c = self.call("POST", server.PUSH, make_envelope(ids=A_IDS), token=self.up, handler=handler)
        self.assertEqual(s, 202)

    def test_default_log_goes_to_stderr(self):
        handler = server.make_handler(self.store)  # 不给 log：写 stderr
        err = io.StringIO()
        env = make_envelope(ids=A_IDS)
        with contextlib.redirect_stderr(err):
            s, _, _ = self.call("POST", server.PUSH, env, token=self.up, handler=handler)
        self.assertEqual(s, 202)
        out = err.getvalue()
        self.assertEqual(len(out.splitlines()), 1)
        self.assertIn(env["batch_id"], out)
        self.assertNotIn(self.up, out)
        self.assertNotIn("一段文字", out)


class HandleErrorTest(ServerTestBase):
    def make(self):
        # 不真绑端口：和 test_make_server_builds_loopback_servers 一样把绑定、监听换成空操作
        with mock.patch("http.server.HTTPServer.server_bind"), mock.patch("socketserver.TCPServer.server_activate"):
            srv = server.make_server(self.store, "127.0.0.1", 0)
        self.addCleanup(srv.server_close)
        return srv

    def test_handle_error_logs_only_the_class_name(self):
        srv = self.make()

        class Boom(BaseHTTPRequestHandler):
            def __init__(self, *args, **kwargs):
                raise RuntimeError("张三 一段文字 令牌")  # 异常文字里有内容：不该出现在任何输出里

        srv.RequestHandlerClass = Boom
        a, b = socket.socketpair()
        self.addCleanup(a.close)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            srv.process_request_thread(b, ("127.0.0.1", 1))  # 和真请求同一条路：异常漏出 handle → handle_error
        out = err.getvalue()
        self.assertIn("RuntimeError", out)
        self.assertEqual(len(out.splitlines()), 1)  # 一行，不是 traceback
        for bad in ("Traceback", "张三", "一段文字", "令牌", "File "):
            self.assertNotIn(bad, out)

    def test_handle_error_survives_a_broken_stderr(self):
        srv = self.make()

        class Closed(io.StringIO):
            def write(self, text):
                raise OSError("stderr 关了")
        with contextlib.redirect_stderr(Closed()):
            try:
                raise RuntimeError("x")
            except RuntimeError:
                srv.handle_error(None, ("127.0.0.1", 1))  # 不再抛


class MakeServerTest(ServerTestBase):
    def test_make_server_rejects_non_loopback(self):
        # host 先验后建：这些都不会走到绑端口
        with mock.patch("http.server.HTTPServer.server_bind", side_effect=AssertionError("不该绑端口")):
            for host in ("0.0.0.0", "::", "", "192.168.1.5", "example.com", "127.0.0.2", "LOCALHOST", "127.0.0.1 "):
                with self.subTest(host=host):
                    with self.assertRaises(ValueError) as cm:
                        server.make_server(self.store, host, 0)
                    self.assertEqual(str(cm.exception), "只能听回环地址（127.0.0.1、::1、localhost）")

    def test_make_server_builds_loopback_servers(self):
        # 把绑定和监听换成空操作：只看构造出来的服务器对不对，不占真端口
        with mock.patch("http.server.HTTPServer.server_bind") as bind, \
                mock.patch("socketserver.TCPServer.server_activate"):
            for host, family in (("127.0.0.1", socket.AF_INET), ("localhost", socket.AF_INET),
                                 ("::1", socket.AF_INET6)):
                with self.subTest(host=host):
                    try:
                        srv = server.make_server(self.store, host, 0)
                    except OSError:  # 这台机器没有 IPv6
                        if family == socket.AF_INET6:
                            self.skipTest("没有 IPv6")
                        raise
                    self.addCleanup(srv.server_close)
                    self.assertEqual(bind.call_count, 1)  # 走的是被换掉的绑定，没有真绑
                    bind.reset_mock()
                    self.assertEqual(srv.address_family, family)
                    self.assertTrue(srv.daemon_threads)
                    self.assertTrue(issubclass(srv.RequestHandlerClass, BaseHTTPRequestHandler))
                    self.assertEqual(srv.RequestHandlerClass.protocol_version, "HTTP/1.0")

    def test_make_server_defaults(self):
        import inspect
        params = inspect.signature(server.make_server).parameters
        self.assertEqual((params["host"].default, params["port"].default), ("127.0.0.1", 18813))


if __name__ == "__main__":
    unittest.main()
