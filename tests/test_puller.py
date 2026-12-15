"""puller 的测试：假拉取口跑在 socketpair 的另一端（不 bind、不 connect 真端口）。"""
from __future__ import annotations

import contextlib
import fcntl
import http.client
import io
import json
import os
import socket
import sqlite3
import ssl
import stat
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, urlsplit

from tests.helpers import make_envelope
from weimporter import puller
from weimporter.store import Store

TOKEN = "feed-token-0123456789"
URL = "http://127.0.0.1:8766"


class _Handler(BaseHTTPRequestHandler):
    """一次连接只处理一个请求（HTTP/1.0，回完就关）；self.server 是 FakeFeed。"""
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def _reply(self, status, body: bytes, length=True):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        if length:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _handle(self, body_obj):
        feed = self.server
        parts = urlsplit(self.path)
        query = {k: v[0] for k, v in parse_qs(parts.query).items()}
        feed.log.append((self.command, parts.path, query, body_obj, self.headers.get("Authorization")))
        if len(feed.log) > 40:  # 拉取器要是死循环，这里掐断，免得测试挂住
            return self._reply(500, b'{"error": "loop"}')
        if self.headers.get("Authorization") != "Bearer " + feed.token:
            return self._reply(401, '{"error": "令牌不对"}'.encode())
        if feed.mode == "drop":  # 收了请求不回就关
            return
        if feed.mode == "hang":  # 收了请求不回，等测试放行
            feed.release.wait(5)
            return
        if parts.path == "/v1/feed/next":
            if feed.next_reply is not None:
                status, body, length = feed.next_reply
                return self._reply(status, body, length)
            page = feed.pages.get(int(query["after"]), {"batches": [], "next_after": int(query["after"]),
                                                        "has_more": False})
            return self._reply(200, json.dumps(page, ensure_ascii=False).encode())
        if parts.path == "/v1/feed/ack":
            if feed.ack_status != 200:
                return self._reply(feed.ack_status, b'{"error": "x"}')
            return self._reply(200, json.dumps({"acked": len(body_obj["batch_ids"])}).encode())
        return self._reply(404, b'{"error": "x"}')

    def do_GET(self):
        self._handle(None)

    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        self._handle(json.loads(self.rfile.read(n)))


class FakeFeed:
    """假拉取口。pages 是依次的页：第 1 页给 after=0，后一页给前一页 next_after 那个 after。"""

    def __init__(self, pages=(), token: str = TOKEN):
        self.token = token
        self.pages = {}
        after = 0
        for page in pages:
            self.pages[after] = page
            after = page["next_after"]
        self.log = []          # (方法, 路径, 查询, 体, Authorization)
        self.mode = None       # None 正常；"drop" 不回就关；"hang" 不回、挂住
        self.next_reply = None  # (状态码, 体字节, 是否带 Content-Length)：盖掉 next 的正常回应
        self.ack_status = 200
        self.release = threading.Event()
        self.threads = []
        self.urls = []
        self.sock_timeout = None

    def connect(self, url: str) -> http.client.HTTPConnection:
        self.urls.append(url)
        client, server = socket.socketpair()
        if self.sock_timeout is not None:
            client.settimeout(self.sock_timeout)
        t = threading.Thread(target=self._serve, args=(server,), daemon=True)
        t.start()
        self.threads.append(t)
        conn = http.client.HTTPConnection("feed.invalid", 80)  # 不会真连：sock 已设好
        conn.sock = client
        return conn

    def _serve(self, sock):
        try:
            _Handler(sock, ("127.0.0.1", 0), self)
        except OSError:
            pass
        finally:
            sock.close()

    def close(self):
        self.release.set()
        for t in self.threads:
            t.join(10)

    def requests(self):
        """(方法, 路径, 查询, 体) 的序列。"""
        return [r[:4] for r in self.log]

    def next_afters(self):
        return [q["after"] for m, p, q, b in self.requests() if p == "/v1/feed/next"]

    def acks(self):
        return [b["batch_ids"] for m, p, q, b in self.requests() if p == "/v1/feed/ack"]


def page(batches, next_after, has_more):
    return {"batches": batches, "next_after": next_after, "has_more": has_more}


def env(n: int, seq: int | None = None) -> dict:
    """第 n 批：一条记录，id 互不相同，所以 batch_id 互不相同。"""
    return make_envelope(ids=["10000001@chatroom:%d" % n], seq=n if seq is None else seq)


def bad_409(n: int = 90) -> dict:
    return dict(env(n), batch_id="0" * 64)  # 格式对、内容对不上


def bad_422(n: int = 91) -> dict:
    return dict(env(n), schema="wechat-message/2")


class NormalizeUrlTest(unittest.TestCase):
    def test_ok(self):
        ok = {
            "https://feed.example.org/": "https://feed.example.org",
            "https://Feed.Example.org:8443": "https://feed.example.org:8443",
            "http://100.101.1.2:8766": "http://100.101.1.2:8766",
            "http://127.0.0.1:8766": "http://127.0.0.1:8766",
            "http://127.9.9.9": "http://127.9.9.9",
            "http://192.168.1.5:8766": "http://192.168.1.5:8766",
            "http://10.0.0.2": "http://10.0.0.2",
            "http://172.20.0.1": "http://172.20.0.1",
            "http://172.31.255.255/": "http://172.31.255.255",
            "http://100.64.0.1": "http://100.64.0.1",
            "http://100.127.255.255": "http://100.127.255.255",
            "http://localhost:8766": "http://localhost:8766",
            "http://LOCALHOST": "http://localhost",
            "http://[::1]:8766": "http://[::1]:8766",
            "https://[2001:db8::1]/": "https://[2001:db8::1]",
        }
        for given, want in ok.items():
            with self.subTest(given):
                self.assertEqual(puller.normalize_url(given), want)

    def test_bad(self):
        bad = ["http://example.org", "http://8.8.8.8:8766", "ftp://x", "https://u:p@x", "https://x/path",
               "https://x?q=1", "https://x#f", "x", "", "https://", "http://", "https://x:99999",
               "https://x:0", "https://x:abc", "https://x ", " https://x", "https://x\n.com",
               "https://a b.example.org", "https://x//", "https://@x", "https://x?", "https://x#",
               # http 的网段边界：不在 spec 列的几段都不收
               "http://11.0.0.1", "http://172.15.0.1", "http://172.32.0.1", "http://100.63.255.255",
               "http://100.128.0.1", "http://192.169.0.1", "http://169.254.1.1", "http://0.0.0.0",
               "http://[fc00::1]", "http://[fe80::1]", "http://[::ffff:127.0.0.1]",
               "http://localhost.example.org", "http://localhost."]
        for given in bad:
            with self.subTest(given):
                with self.assertRaises(ValueError):
                    puller.normalize_url(given)
        with self.assertRaises(ValueError):
            puller.normalize_url(None)  # type: ignore[arg-type]

    def test_messages_are_chinese_and_never_echo_the_input(self):
        with self.assertRaises(ValueError) as cm:
            puller.normalize_url("http://example.org")
        self.assertIn("明文", str(cm.exception))  # 说明原因：令牌和记录会被同一网络里的人看到
        self.assertIn("https://", str(cm.exception))
        for given in ("https://user:secret@x", "https://x/secret-path", "http://8.8.8.8", "https://x?k=secret"):
            with self.subTest(given):
                with self.assertRaises(ValueError) as cm:
                    puller.normalize_url(given)
                self.assertNotIn("secret", str(cm.exception))
                self.assertNotIn("8.8.8.8", str(cm.exception))


class CheckTokenTest(unittest.TestCase):
    def test_ok(self):
        for token in ("a" * 32, "A" * 128, "feed-token_0123456789abcdefABCDEF-xyz", "-" * 32, "_" * 40):
            with self.subTest(len(token)):
                puller.check_token(token)  # 不抛

    def test_bad(self):
        for token in ("", "a" * 31, "a" * 129, "a" * 31 + " ", " " + "a" * 32, "a" * 16 + " " + "a" * 16,
                      "a" * 31 + "\n", "a" * 32 + "\n", "a" * 31 + "ａ", "令牌" * 20, "a" * 31 + ".", "a" * 31 + "=",
                      "Bearer " + "a" * 32, None, 123):
            with self.subTest(repr(token)[:20]):
                with self.assertRaises(ValueError) as cm:
                    puller.check_token(token)  # type: ignore[arg-type]
                self.assertRegex(str(cm.exception), "[一-鿿]")
                self.assertIn("令牌", str(cm.exception))
                self.assertNotIn("aaa", str(cm.exception))  # 不回显


class DefaultConnectTest(unittest.TestCase):
    def test_http_and_https(self):
        c = puller._default_connect("http://127.0.0.1:8766")
        self.assertIs(type(c), http.client.HTTPConnection)
        self.assertEqual((c.host, c.port, c.timeout), ("127.0.0.1", 8766, puller.TIMEOUT))
        c = puller._default_connect("https://feed.example.org")
        self.assertIs(type(c), http.client.HTTPSConnection)
        self.assertEqual((c.host, c.port, c.timeout), ("feed.example.org", 443, puller.TIMEOUT))
        c = puller._default_connect("http://[::1]:9")
        self.assertEqual((c.host, c.port), ("::1", 9))

    def test_https_verifies_certificates(self):
        c = puller._default_connect("https://feed.example.org")
        ctx = c._context  # type: ignore[attr-defined]
        self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(ctx.check_hostname)

    def test_constants(self):
        self.assertEqual((puller.LIMIT, puller.MAX_RESPONSE, puller.TIMEOUT), (50, 60_000_000, 30))


class PullerTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = Path(self._tmp.name) / "weimporter.sqlite3"
        self.store = Store(self.path)

    def feed(self, pages=(), token: str = TOKEN, name: str = "mac") -> FakeFeed:
        """假拉取口，并在库里加一个叫 name 的拉取源（令牌是 TOKEN；feed 的令牌可以故意不同）。"""
        feed = FakeFeed(pages, token)
        self.addCleanup(feed.close)
        self.store.add_source(name, URL, TOKEN)
        return feed

    def case(self, pages=(), token: str = TOKEN):
        """新建一个叫 sN 的源和对应的假拉取口（给 subTest 循环用），返回 (feed, 源)。"""
        self._n = getattr(self, "_n", 0) + 1
        name = "s%d" % self._n
        feed = FakeFeed(pages, token)
        self.addCleanup(feed.close)
        self.store.add_source(name, URL, TOKEN)
        return feed, self.target(name)

    def target(self, name: str = "mac") -> dict:
        return self.store.pull_targets(name)[0]

    def source(self, name: str = "mac") -> dict:
        return [s for s in self.store.list_sources() if s["name"] == name][0]

    def batch_rows(self):
        with contextlib.closing(sqlite3.connect(self.path)) as db:
            return db.execute("SELECT batch_id, origin FROM batches ORDER BY seq").fetchall()

    def run_source(self, feed: FakeFeed, name: str = "mac", now: int = 1000):
        return puller.pull_source(self.store, self.target(name), feed.connect, now=now)


class PullSourceTest(PullerTestBase):
    def test_two_pages_ack_by_ids(self):
        a, b, c = env(1), env(2), env(3)
        feed = self.feed([page([a, b], 5, True), page([c], 6, False)])
        self.assertIsNone(self.run_source(feed))
        self.assertEqual(self.batch_rows(), [(a["batch_id"], "pull:mac"), (b["batch_id"], "pull:mac"),
                                             (c["batch_id"], "pull:mac")])
        self.assertEqual(feed.requests(), [
            ("GET", "/v1/feed/next", {"after": "0", "limit": "50"}, None),
            ("POST", "/v1/feed/ack", {}, {"batch_ids": [a["batch_id"], b["batch_id"]]}),
            ("GET", "/v1/feed/next", {"after": "5", "limit": "50"}, None),
            ("POST", "/v1/feed/ack", {}, {"batch_ids": [c["batch_id"]]}),
        ])
        # 每个请求都带令牌；连的是源的地址
        self.assertEqual({r[4] for r in feed.log}, {"Bearer " + TOKEN})
        self.assertEqual(set(feed.urls), {URL})
        # 结果记进了源：成功、时间是传进去的 now
        s = self.source()
        self.assertEqual((s["last_run_at"], s["last_ok_at"], s["last_error"]), (1000, 1000, None))

    def test_empty_page_no_ack(self):
        feed = self.feed([page([], 0, False)])
        self.assertIsNone(self.run_source(feed))
        self.assertEqual([r[1] for r in feed.requests()], ["/v1/feed/next"])

    def test_starts_from_zero_each_run(self):
        feed = self.feed([page([env(1)], 5, True), page([env(2)], 6, False)])
        self.assertIsNone(self.run_source(feed))
        self.assertIsNone(self.run_source(feed))  # 假拉取口不记确认：同样的批再来一遍，幂等
        self.assertEqual(feed.next_afters(), ["0", "5", "0", "5"])
        self.assertEqual(len(self.batch_rows()), 2)

    def test_rejected_batches_not_acked(self):
        good = env(1)
        feed = self.feed([page([good, bad_409(), "不是对象"], 3, False)])
        err = self.run_source(feed)
        self.assertEqual(err, "有 2 批收不下：400 ×1、409 ×1")
        self.assertEqual(feed.acks(), [[good["batch_id"]]])
        self.assertEqual(len(self.batch_rows()), 1)
        s = self.source()
        self.assertEqual((s["last_run_at"], s["last_ok_at"], s["last_error"]), (1000, None, err))

    def test_rejected_counts_accumulate_across_pages_and_sort_by_status(self):
        feed = self.feed([page([bad_422(), bad_409(), bad_422(92)], 5, True),
                          page([env(1), bad_409(93)], 9, False)])
        err = self.run_source(feed)
        self.assertEqual(err, "有 4 批收不下：409 ×2、422 ×2")
        self.assertEqual(feed.next_afters(), ["0", "5"])  # 有收不下的批不影响翻页
        self.assertEqual(len(feed.acks()), 1)  # 第 1 页什么都没收下，不 ack；第 2 页只有好的那批

    def test_all_rejected_page_skips_ack(self):
        feed = self.feed([page([bad_409()], 1, False)])
        self.assertEqual(self.run_source(feed), "有 1 批收不下：409 ×1")
        self.assertEqual(feed.acks(), [])

    def test_test_batch_is_accepted_and_acked(self):
        t = make_envelope(ids=["10000001@chatroom:7"], kind="test", seq=7)
        feed = self.feed([page([t], 7, False)])
        self.assertIsNone(self.run_source(feed))
        self.assertEqual(feed.acks(), [[t["batch_id"]]])
        self.assertEqual(self.batch_rows(), [])  # 测试批不落库

    def test_non_dict_elements_never_crash(self):
        for junk in (None, 42, "x", [1], True):
            with self.subTest(junk):
                feed, t = self.case([page([junk], 1, False)])
                err = puller.pull_source(self.store, t, feed.connect)
                self.assertEqual(err, "有 1 批收不下：400 ×1")
                self.assertEqual(feed.acks(), [])

    def test_401(self):
        feed = self.feed([page([env(1)], 1, False)], token="另一个令牌")
        self.assertEqual(self.run_source(feed), "令牌不对")
        self.assertEqual([r[1] for r in feed.requests()], ["/v1/feed/next"])  # 没发 ack
        self.assertEqual(self.batch_rows(), [])
        s = self.source()
        self.assertEqual((s["last_ok_at"], s["last_error"]), (None, "令牌不对"))

    def test_401_on_later_page_is_also_token_error_and_keeps_earlier_acks(self):
        feed = self.feed([page([env(1)], 5, True)])
        real = feed.connect
        calls = []

        def connect(url):
            calls.append(1)
            if len(calls) == 3:  # 第 3 个请求（第 2 页的 next）令牌失效
                feed.token = "换了"
            return real(url)
        self.assertEqual(puller.pull_source(self.store, self.target(), connect, now=5), "令牌不对")
        self.assertEqual(len(feed.acks()), 1)

    def test_other_http_status_and_redirect_not_followed(self):
        for status, want in ((500, "拉取口回 HTTP 500"), (404, "拉取口回 HTTP 404"),
                             (302, "拉取口回 HTTP 302"), (204, "拉取口回 HTTP 204")):
            with self.subTest(status):
                feed, t = self.case()
                feed.next_reply = (status, b"", True)
                self.assertEqual(puller.pull_source(self.store, t, feed.connect), want)
                self.assertEqual(len(feed.requests()), 1)  # 没跟随重定向

    def test_bad_shapes(self):
        good = env(1)
        shapes = {
            "batches 不是列表": {"batches": "x", "next_after": 1, "has_more": False},
            "batches 是对象": {"batches": {}, "next_after": 1, "has_more": False},
            "batches 缺失": {"next_after": 1, "has_more": False},
            "next_after 是字符串": {"batches": [], "next_after": "1", "has_more": False},
            "next_after 是布尔": {"batches": [], "next_after": True, "has_more": False},
            "next_after 是小数": {"batches": [], "next_after": 1.5, "has_more": False},
            "next_after 缺失": {"batches": [], "has_more": False},
            "has_more 缺失": {"batches": [good], "next_after": 1},
            "has_more 是数字": {"batches": [good], "next_after": 1, "has_more": 1},
            "has_more 是字符串": {"batches": [good], "next_after": 1, "has_more": "false"},
            "体是列表": [],
            "体是字符串": "x",
            "体是 null": None,
        }
        for label, body in shapes.items():
            with self.subTest(label):
                feed, t = self.case()
                feed.next_reply = (200, json.dumps(body).encode(), True)
                self.assertEqual(puller.pull_source(self.store, t, feed.connect), "拉取口回的格式不对")
                self.assertEqual(feed.acks(), [])  # 形状不对，一条都不收
                self.assertEqual(self.batch_rows(), [])

    def test_bad_bodies(self):
        for label, raw in (("不是 JSON", b"<html>"), ("空体", b""), ("不是 UTF-8", b"\xff\xfe\x00{"),
                           ("嵌套太深", b"[" * 200000)):
            with self.subTest(label):
                feed, t = self.case()
                feed.next_reply = (200, raw, True)
                self.assertEqual(puller.pull_source(self.store, t, feed.connect), "拉取口回的格式不对")

    def test_next_after_stuck(self):
        a = env(1)
        for label, na in (("没变", 0), ("倒退", -3)):
            with self.subTest(label):
                feed, t = self.case([page([a], na, True)])
                err = puller.pull_source(self.store, t, feed.connect)
                self.assertEqual(err, "拉取口的 next_after 没往前走")
                # 这一页已经收下的照样 ack，然后才停；不会再取下一页
                self.assertEqual(feed.acks(), [[a["batch_id"]]])
                self.assertEqual(feed.next_afters(), ["0"])
                self.assertEqual(self.source(t["name"])["last_error"], err)

    def test_stuck_on_second_page(self):
        feed = self.feed([page([env(1)], 5, True), page([env(2)], 5, True)])
        self.assertEqual(self.run_source(feed), "拉取口的 next_after 没往前走")
        self.assertEqual(feed.next_afters(), ["0", "5"])
        self.assertEqual(len(feed.acks()), 2)

    def test_has_more_false_ignores_next_after(self):
        feed = self.feed([page([env(1)], 0, False)])
        self.assertIsNone(self.run_source(feed))

    def test_ingest_crash_acks_then_stops(self):
        a, b, c = env(1), env(2), env(3)
        feed = self.feed([page([a, b, c], 3, True), page([env(4)], 4, False)])
        real = self.store.ingest
        calls = []

        def flaky(envelope, origin, now=None):
            calls.append(origin)
            if len(calls) == 2:
                raise sqlite3.OperationalError("database is locked: 一段文字 张三")
            return real(envelope, origin, now=now)
        self.store.ingest = flaky  # type: ignore[method-assign]
        err = self.run_source(feed)
        self.assertEqual(err, "本地库出错：OperationalError")  # 只有异常类名，没有异常里的文字
        self.assertEqual(feed.acks(), [[a["batch_id"]]])  # 第 1 批已收下，先 ack
        self.assertEqual(feed.next_afters(), ["0"])  # 没取下一页
        self.assertEqual(len(calls), 2)  # 出错那批之后的不再试
        self.assertEqual(self.source()["last_error"], err)

    def test_recursion_error_in_ingest_is_a_400_rejection(self):
        # 嵌套深得验信封爆栈（推送那头同样回 400）：这批永远收不下，不能让它堵住后面的批
        a, b, c = env(1), env(2), env(3)
        feed = self.feed([page([a, b], 2, True), page([c], 3, False)])
        real = self.store.ingest
        seen = []

        def deep(envelope, origin, now=None):
            seen.append(envelope["batch_id"])
            if envelope["batch_id"] == b["batch_id"]:
                raise RecursionError("maximum recursion depth exceeded: 一段文字 张三")
            return real(envelope, origin, now=now)
        self.store.ingest = deep  # type: ignore[method-assign]
        err = self.run_source(feed)
        self.assertEqual(err, "有 1 批收不下：400 ×1")  # 记成被拒，不是「本地库出错」
        self.assertEqual(seen, [a["batch_id"], b["batch_id"], c["batch_id"]])  # 继续往后走
        self.assertEqual(feed.acks(), [[a["batch_id"]], [c["batch_id"]]])  # 坏的那批不确认
        self.assertEqual(feed.next_afters(), ["0", "2"])
        self.assertEqual(self.source()["last_error"], err)
        self.assertNotIn("一段文字", err)
        self.assertEqual(len(self.batch_rows()), 2)

    def test_recursion_error_only_batch_sends_no_ack_and_exits_1(self):
        feed = self.feed([page([env(1)], 1, False)])
        self.store.ingest = mock.Mock(side_effect=RecursionError())  # type: ignore[method-assign]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = puller.pull(self.store, connect=feed.connect)
        self.assertEqual(code, 1)
        self.assertIn("有 1 批收不下：400 ×1", out.getvalue())
        self.assertEqual(feed.acks(), [])

    def test_ingest_crash_on_first_batch_sends_no_ack(self):
        feed = self.feed([page([env(1)], 1, False)])
        self.store.ingest = mock.Mock(side_effect=RuntimeError("boom"))  # type: ignore[method-assign]
        self.assertEqual(self.run_source(feed), "本地库出错：RuntimeError")
        self.assertEqual(feed.acks(), [])

    def test_ingest_crash_wins_over_ack_failure(self):
        feed = self.feed([page([env(1), env(2)], 2, False)])
        feed.ack_status = 500
        real = self.store.ingest
        calls = []

        def flaky(envelope, origin, now=None):
            calls.append(1)
            if len(calls) == 2:
                raise sqlite3.OperationalError("x")
            return real(envelope, origin, now=now)
        self.store.ingest = flaky  # type: ignore[method-assign]
        self.assertEqual(self.run_source(feed), "本地库出错：OperationalError")

    def test_ack_failure_stops(self):
        feed = self.feed([page([env(1)], 5, True), page([env(2)], 6, False)])
        feed.ack_status = 500
        self.assertEqual(self.run_source(feed), "确认失败：HTTP 500")
        self.assertEqual(feed.next_afters(), ["0"])  # 确认没成，不往下翻
        self.assertEqual(len(self.batch_rows()), 1)  # 已落库的留着，下次重复取到时幂等

    def test_ack_non_200_variants(self):
        for status in (401, 400, 413, 302):
            with self.subTest(status):
                feed, t = self.case([page([env(1)], 1, False)])
                feed.ack_status = status
                self.assertEqual(puller.pull_source(self.store, t, feed.connect), "确认失败：HTTP %d" % status)

    def test_connect_errors(self):
        errors = [ConnectionRefusedError(), socket.timeout("timed out"), socket.gaierror("x"),
                  OSError("x"), http.client.BadStatusLine("x")]
        _, t = self.case()
        for exc in errors:
            with self.subTest(type(exc).__name__):
                def connect(url, exc=exc):
                    raise exc
                self.assertEqual(puller.pull_source(self.store, t, connect, now=7),
                                 "连不上：" + type(exc).__name__)
        self.assertEqual(self.source(t["name"])["last_error"], "连不上：BadStatusLine")

    def test_ssl_error_is_network_error(self):
        _, t = self.case()

        def connect(url):
            raise ssl.SSLCertVerificationError("证书不对 一段文字")
        err = puller.pull_source(self.store, t, connect)
        self.assertEqual(err, "连不上：SSLCertVerificationError")

    def test_server_drops_connection(self):
        feed = self.feed([])
        feed.mode = "drop"
        self.assertEqual(self.run_source(feed), "连不上：RemoteDisconnected")

    def test_read_timeout(self):
        feed = self.feed([])
        feed.mode = "hang"
        feed.sock_timeout = 0.2
        self.assertEqual(self.run_source(feed), "连不上：" + socket.timeout.__name__)

    def test_ack_network_error(self):
        feed = self.feed([page([env(1)], 1, False)])
        real = feed.connect
        calls = []

        def connect(url):
            calls.append(1)
            if len(calls) == 2:  # ack 那次连不上
                raise ConnectionResetError()
            return real(url)
        self.assertEqual(puller.pull_source(self.store, self.target(), connect), "连不上：ConnectionResetError")

    def test_bad_token_chars_do_not_crash(self):
        self.store.add_source("s", URL, "令牌\n含换行")
        feed = FakeFeed()
        self.addCleanup(feed.close)
        err = puller.pull_source(self.store, self.target("s"), feed.connect)
        self.assertTrue(err.startswith("连不上："), err)
        self.assertNotIn("含换行", err)

    def test_response_too_big(self):
        feed = self.feed([])
        for length in (True, False):  # 有 Content-Length 和没有（读到关连接为止）都要拦
            with self.subTest(length=length):
                feed.next_reply = (200, b"x" * 500, length)
                with mock.patch.object(puller, "MAX_RESPONSE", 100):
                    self.assertEqual(self.run_source(feed), "回应太大")

    def test_read_does_not_allocate_the_cap_per_response(self):
        # HTTPResponse.read(n) 会先开 n 字节的缓冲区：别每个 200 回应都要 MAX_RESPONSE 那么多
        real = http.client.HTTPResponse.read
        amts = []

        def spy(resp, amt=None):
            amts.append(amt)
            return real(resp, amt)
        for length in (True, False):  # 带 Content-Length 的，和读到关连接为止的
            with self.subTest(length=length):
                amts.clear()
                feed, target = self.case([page([env(1)], 1, False)])
                feed.next_reply = (200, json.dumps(page([env(1)], 1, False)).encode(), length)
                with mock.patch.object(http.client.HTTPResponse, "read", spy):
                    self.assertIsNone(puller.pull_source(self.store, target, feed.connect, now=1000))
                self.assertGreaterEqual(len(amts), 2)  # next 和 ack 都读了
                self.assertNotIn(None, amts)
                self.assertLessEqual(max(amts), 65536, amts)

    def test_known_length_reads_exactly_that_much(self):
        feed = self.feed([])
        body = json.dumps(page([], 0, False)).encode()
        feed.next_reply = (200, body, True)
        amts = []
        real = http.client.HTTPResponse.read

        def spy(resp, amt=None):
            amts.append(amt)
            return real(resp, amt)
        with mock.patch.object(http.client.HTTPResponse, "read", spy):
            self.assertIsNone(self.run_source(feed))
        self.assertEqual(amts, [len(body)])

    def test_unknown_length_over_the_cap_reads_in_chunks_and_stops(self):
        # 没有 Content-Length：分块读，到上限 + 1 字节就停，报回应太大
        feed = self.feed([])
        feed.next_reply = (200, b"x" * 200_000, False)
        amts, got = [], []
        real = http.client.HTTPResponse.read

        def spy(resp, amt=None):
            amts.append(amt)
            data = real(resp, amt)
            got.append(len(data))
            return data
        with mock.patch.object(puller, "MAX_RESPONSE", 100_000), \
                mock.patch.object(http.client.HTTPResponse, "read", spy):
            self.assertEqual(self.run_source(feed), "回应太大")
        self.assertLessEqual(max(amts), 65536)
        self.assertEqual(sum(got), 100_001)  # 读到上限 + 1 字节就停，没把 200,000 字节读完

    def test_response_at_limit_is_fine(self):
        body = json.dumps(page([], 0, False)).encode()
        feed = self.feed([])
        feed.next_reply = (200, body, True)
        with mock.patch.object(puller, "MAX_RESPONSE", len(body)):
            self.assertIsNone(self.run_source(feed))

    def test_success_clears_previous_error(self):
        feed = self.feed([page([env(1)], 1, False)], token="错的")
        self.assertEqual(self.run_source(feed, now=10), "令牌不对")
        feed.token = TOKEN
        self.assertIsNone(self.run_source(feed, now=20))
        s = self.source()
        self.assertEqual((s["last_run_at"], s["last_ok_at"], s["last_error"]), (20, 20, None))

    def test_failure_keeps_last_ok(self):
        feed = self.feed([page([], 0, False)])
        self.assertIsNone(self.run_source(feed, now=10))
        feed.token = "换了"
        self.assertEqual(self.run_source(feed, now=20), "令牌不对")
        s = self.source()
        self.assertEqual((s["last_run_at"], s["last_ok_at"], s["last_error"]), (20, 10, "令牌不对"))

    def test_records_default_now(self):
        feed = self.feed([page([], 0, False)])
        with mock.patch.object(puller.time, "time", return_value=1234.9):
            self.assertIsNone(puller.pull_source(self.store, self.target(), feed.connect))
        self.assertEqual(self.source()["last_run_at"], 1234)

    def test_origin_is_pull_plus_name(self):
        feed = self.feed([page([env(1)], 1, False)], name="发端 甲")
        self.assertIsNone(self.run_source(feed, name="发端 甲"))
        self.assertEqual([o for _, o in self.batch_rows()], ["pull:发端 甲"])


class PullTest(PullerTestBase):
    def run_pull(self, *args, **kwargs):
        """返回 (退出码, stdout)；stderr 的内容放在 self.err。"""
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = puller.pull(self.store, *args, **kwargs)
        self.err = err.getvalue()
        return code, out.getvalue()

    def test_no_sources(self):
        code, out = self.run_pull(connect=FakeFeed().connect)
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), "还没有拉取源（用 source add 加）")

    def test_unknown_name(self):
        self.feed([], name="mac")
        code, out = self.run_pull("没有的", connect=FakeFeed().connect)
        self.assertEqual(code, 1)
        self.assertEqual(out, "")  # 报错走 stderr，和 CLI 其他命令一致
        self.assertEqual(self.err.strip(), "没有这个拉取源：没有的")

    def test_unknown_name_when_no_sources_at_all(self):
        code, out = self.run_pull("x", connect=FakeFeed().connect)
        self.assertEqual((code, out, self.err.strip()), (1, "", "没有这个拉取源：x"))

    def test_pull_all_ok(self):
        feed = self.feed([page([env(1), env(2)], 2, False)], name="mac")
        self.store.add_source("alpha", URL, TOKEN)
        code, out = self.run_pull(connect=feed.connect)
        self.assertEqual(code, 0)
        lines = out.strip().splitlines()
        self.assertEqual(len(lines), 2)  # 每个源一行
        self.assertTrue(lines[0].startswith("alpha"), lines)  # 按名字排
        self.assertTrue(lines[1].startswith("mac") and "收下 2 批" in lines[1], lines)
        self.assertNotIn("出错", out)
        self.assertEqual(self.source("mac")["last_error"], None)

    def test_pull_exit_codes(self):
        # 一个源好、一个 401 → 1；两个都记了结果
        good = FakeFeed([page([env(1)], 1, False)], token=TOKEN)
        bad = FakeFeed([], token="别的令牌")
        self.addCleanup(good.close)
        self.addCleanup(bad.close)
        self.store.add_source("good", "http://127.0.0.1:1", TOKEN)
        self.store.add_source("bad", "http://127.0.0.1:2", TOKEN)

        def connect(url):
            return (good if url.endswith(":1") else bad).connect(url)
        code, out = self.run_pull(connect=connect)
        self.assertEqual(code, 1)
        self.assertEqual(self.source("good")["last_error"], None)
        self.assertIsNotNone(self.source("good")["last_ok_at"])
        self.assertEqual(self.source("bad")["last_error"], "令牌不对")
        self.assertIsNotNone(self.source("bad")["last_run_at"])
        self.assertIsNone(self.source("bad")["last_ok_at"])
        lines = out.strip().splitlines()
        self.assertEqual(len(lines), 2)
        bad_line = [ln for ln in lines if ln.startswith("bad")][0]
        good_line = [ln for ln in lines if ln.startswith("good")][0]
        self.assertIn("收下 0 批", bad_line)
        self.assertIn("令牌不对", bad_line)
        self.assertIn("收下 1 批", good_line)

    def test_failure_of_one_source_does_not_skip_next(self):
        feed = self.feed([page([env(1)], 1, False)], name="b")
        self.store.add_source("a", "http://127.0.0.1:1", TOKEN)

        def connect(url):
            if url.endswith(":1"):
                raise ConnectionRefusedError()
            return feed.connect(url)
        code, out = self.run_pull(connect=connect)
        self.assertEqual(code, 1)
        self.assertEqual(self.source("a")["last_error"], "连不上：ConnectionRefusedError")
        self.assertEqual(self.source("b")["last_error"], None)
        self.assertEqual(len(self.batch_rows()), 1)

    def test_only_named_source(self):
        feed = self.feed([page([env(1)], 1, False)], name="mac")
        self.store.add_source("other", URL, TOKEN)
        code, out = self.run_pull("mac", connect=feed.connect)
        self.assertEqual(code, 0)
        self.assertEqual(len(out.strip().splitlines()), 1)
        self.assertIsNone(self.source("other")["last_run_at"])

    def test_rejected_batches_exit_1_and_are_printed(self):
        feed = self.feed([page([env(1), bad_409()], 2, False)])
        code, out = self.run_pull(connect=feed.connect)
        self.assertEqual(code, 1)
        self.assertIn("有 1 批收不下：409 ×1", out)
        self.assertIn("收下 1 批", out)

    def test_output_never_has_token_or_record_content(self):
        feed = self.feed([page([env(1), bad_409()], 2, False)])
        code, out = self.run_pull(connect=feed.connect)
        for secret in (TOKEN, "一段文字", "张三", "群名", "wxid_abc"):
            self.assertNotIn(secret, out)
        # 出错文案同样不带令牌：401
        feed2 = FakeFeed([], token="x")
        self.addCleanup(feed2.close)
        code, out = self.run_pull(connect=feed2.connect)
        self.assertNotIn(TOKEN, out)
        for s in self.store.list_sources():
            self.assertNotIn(TOKEN, json.dumps(s, ensure_ascii=False))

    def test_pull_lock(self):
        feed = self.feed([page([env(1)], 1, False)])
        lock_path = self.path.with_name(self.path.name + ".pull.lock")
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            code, out = self.run_pull(connect=feed.connect)
            self.assertEqual(code, 0)
            self.assertEqual(out.strip(), "上一次 pull 还没跑完")
            self.assertEqual(feed.log, [])  # 什么请求都没发
            self.assertIsNone(self.source()["last_run_at"])  # 也没记结果
            self.assertEqual(self.batch_rows(), [])
        finally:
            os.close(fd)
        # 锁放了以后能正常跑
        code, out = self.run_pull(connect=feed.connect)
        self.assertEqual(code, 0)
        self.assertEqual(len(self.batch_rows()), 1)

    def test_lock_file_is_private_and_released(self):
        feed = self.feed([page([], 0, False)])
        lock_path = self.path.with_name(self.path.name + ".pull.lock")
        self.run_pull(connect=feed.connect)
        self.assertEqual(stat.S_IMODE(os.stat(lock_path).st_mode) & 0o077, 0)
        # 跑完锁已放：别人能立刻拿到
        fd = os.open(lock_path, os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)

    def test_lock_released_after_exception(self):
        self.feed([page([], 0, False)])

        def connect(url):
            raise KeyboardInterrupt  # 不是 Exception：不会被当网络错误吞掉，要原样往上冒
        with self.assertRaises(KeyboardInterrupt):
            self.run_pull(connect=connect)
        fd = os.open(self.path.with_name(self.path.name + ".pull.lock"), os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)

    def test_no_sources_message_not_printed_when_locked(self):
        lock_path = self.path.with_name(self.path.name + ".pull.lock")
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            code, out = self.run_pull()
        finally:
            os.close(fd)
        self.assertEqual((code, out.strip()), (0, "上一次 pull 还没跑完"))


if __name__ == "__main__":
    unittest.main()
