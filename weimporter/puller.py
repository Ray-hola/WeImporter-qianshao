"""puller：去发端的拉取口取批次（next / ack），收进库（spec §9）。

收批次走和推送同一个幂等的 store.ingest；任何输出和错误文案里都不带记录内容和令牌。
"""
from __future__ import annotations

import fcntl
import functools
import http.client
import ipaddress
import json
import os
import re
import ssl
import sys
import time
from collections import Counter
from typing import Callable
from urllib.parse import urlsplit

from .store import Store

LIMIT = 50                  # 一次最多取几批（协议 5.1 的上限）
MAX_RESPONSE = 60_000_000   # 一个回应最多读这么多字节：50 批 × 1 MB 再留点余量
TIMEOUT = 30                # 单次读写超时（秒）

# 明文 http:// 只给这些网段（不用 is_private：它比 spec 宽）；另外主机名 localhost
_HTTP_NETS = [ipaddress.ip_network(n) for n in (
    "127.0.0.0/8", "::1/128", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10")]
_HOSTNAME = re.compile(r"[a-z0-9_-]+(\.[a-z0-9_-]+)*")
_TOKEN = re.compile(r"[A-Za-z0-9_-]{32,128}")  # 发端令牌的样子（wechat_cli.TOKEN）
_BAD_SHAPE = "拉取口回的格式不对"


class _PullError(Exception):
    """这个源这次要停；args[0] 是写进 last_error 的文案。"""


def normalize_url(url: str) -> str:
    """spec §9.1：规范成 scheme://host[:port]。不合格抛 ValueError（中文，不回显输入，免得带出账号密码）。"""
    if not isinstance(url, str) or not url:
        raise ValueError("地址不能为空")
    if any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in url):
        raise ValueError("地址里不能有空白或控制字符")
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:
        raise ValueError("地址格式不对") from None
    if parts.scheme not in ("http", "https"):
        raise ValueError("地址要以 http:// 或 https:// 开头")
    if "@" in parts.netloc:
        raise ValueError("地址里不能带账号密码")
    if "?" in url or "#" in url:
        raise ValueError("地址里不能带参数或锚点")
    if parts.path not in ("", "/"):
        raise ValueError("地址里不能带路径，只写 协议://主机[:端口]")
    if not host or "%" in host:
        raise ValueError("地址里的主机不合格")
    if port == 0:
        raise ValueError("地址里的端口不合格")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
        if "[" in parts.netloc or not _HOSTNAME.fullmatch(host):
            raise ValueError("地址里的主机不合格（只收字母、数字、点、横线的主机名，或 IP）") from None
    if "[" in parts.netloc and (ip is None or ip.version != 6):
        raise ValueError("地址里的主机不合格")
    if parts.scheme == "http" and not (
            host == "localhost" or (ip is not None and any(ip in net for net in _HTTP_NETS))):
        raise ValueError("http:// 只能用在本机、内网或 Tailscale 地址：明文会让令牌和全部记录被同一网络里的人看到；"
                         "其他地址请改用 https://")
    shown = "[%s]" % ip if ip is not None and ip.version == 6 else host
    return "%s://%s%s" % (parts.scheme, shown, "" if port is None else ":%d" % port)


def check_token(token: str) -> None:
    """拉取令牌要和发端的令牌一个样。不合格抛 ValueError（中文，不回显令牌）。
    贴错的令牌（带了空白或全角字符）存进去，每次拉取都报「连不上」，会让人去查网络。"""
    if not (isinstance(token, str) and _TOKEN.fullmatch(token)):
        raise ValueError("拉取令牌不对：要 32–128 个字符，只有字母、数字、横线、下划线（和发端的令牌一样）；"
                         "是不是多贴了空白或少贴了一截？")


@functools.lru_cache(maxsize=1)
def _ssl_context() -> ssl.SSLContext:
    return ssl.create_default_context()  # 验证书、验主机名


def _default_connect(url: str) -> http.client.HTTPConnection:
    """按地址的协议开连接（还没真连）。端口写明，免得 http.client 把 IPv6 主机名拆错。"""
    parts = urlsplit(normalize_url(url))
    if parts.scheme == "https":
        return http.client.HTTPSConnection(parts.hostname, parts.port or 443, timeout=TIMEOUT,
                                           context=_ssl_context())
    return http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=TIMEOUT)


def _read_limited(resp: http.client.HTTPResponse) -> bytes:
    """读 200 的体，最多 MAX_RESPONSE + 1 字节（多出来的那一个字节用来发现超限）。
    read(n) 会先开 n 字节的缓冲区，所以别每次都要 6000 万：长度知道就按长度读，不知道就一块块读。"""
    cap = MAX_RESPONSE + 1
    if resp.length is not None:
        return resp.read(min(cap, resp.length))
    parts: list[bytes] = []
    total = 0
    while total < cap:
        chunk = resp.read(min(65536, cap - total))
        if not chunk:
            break
        parts.append(chunk)
        total += len(chunk)
    return b"".join(parts)


def _request(connect: Callable[[str], http.client.HTTPConnection], url: str, token: str, method: str,
             path: str, body: object = None) -> tuple[int, bytes]:
    """发一个请求，返回 (状态码, 回应体)；只有 200 才读体。网络层的任何错误都变成「连不上：类名」。"""
    headers = {"Authorization": "Bearer " + token, "Accept": "application/json"}
    data = None
    if body is not None:
        data = json.dumps(body, separators=(",", ":")).encode()
        headers["Content-Type"] = "application/json"
    conn = None
    try:
        conn = connect(url)
        conn.request(method, path, body=data, headers=headers)  # http.client 不跟随重定向
        resp = conn.getresponse()
        raw = _read_limited(resp) if resp.status == 200 else b""
        status = resp.status
    except (OSError, http.client.HTTPException, ValueError) as e:  # 含超时、证书错、令牌里有非法字符
        raise _PullError("连不上：" + type(e).__name__) from None
    finally:
        if conn is not None:
            conn.close()
    if len(raw) > MAX_RESPONSE:
        raise _PullError("回应太大")
    return status, raw


def _parse_page(raw: bytes) -> tuple[list, int, bool]:
    """next 的回应：{"batches": 列表, "next_after": 整数, "has_more": 布尔}，否则算格式不对。"""
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):
        raise _PullError(_BAD_SHAPE) from None
    if (not isinstance(data, dict) or not isinstance(data.get("batches"), list)
            or type(data.get("next_after")) is not int or type(data.get("has_more")) is not bool):
        raise _PullError(_BAD_SHAPE)
    return data["batches"], data["next_after"], data["has_more"]


def _ack(connect, url: str, token: str, batch_ids: list[str]) -> None:
    status, _ = _request(connect, url, token, "POST", "/v1/feed/ack", {"batch_ids": batch_ids})
    if status != 200:
        raise _PullError("确认失败：HTTP %d" % status)


def _walk(store: Store, target: dict, connect, now: int | None, counts: dict) -> str | None:
    """spec §9.2 的 1–5 步。致命的错抛 _PullError；只有收不下的批时返回汇总文案。"""
    url, token, origin = target["url"], target["token"], "pull:" + target["name"]
    rejected: Counter = Counter()
    after = 0  # 每次都从 0 开始：发端只给没确认的批
    while True:
        status, raw = _request(connect, url, token, "GET", "/v1/feed/next?after=%d&limit=%d" % (after, LIMIT))
        if status == 401:
            raise _PullError("令牌不对")
        if status != 200:
            raise _PullError("拉取口回 HTTP %d" % status)
        batches, next_after, has_more = _parse_page(raw)

        acked: list[str] = []
        crash = None
        for envelope in batches:  # 不是对象的元素也交给 ingest（它回 400），不在这里崩
            try:
                code, body = store.ingest(envelope, origin, now=now)
            except RecursionError:  # 嵌套深得验信封爆栈：和推送一样算 400，这批永远收不下，别让它堵住后面的
                code = 400
            except Exception as e:  # 库写不进去：已收下的先 ack，然后停
                crash = "本地库出错：" + type(e).__name__
                break
            if code == 202:
                acked.append(body["batch_id"])
            else:
                rejected[code] += 1  # 400 / 409 / 422：不确认，留在发端
        counts["accepted"] += len(acked)
        ack_error = None
        if acked:
            try:
                _ack(connect, url, token, acked)
            except _PullError as e:
                ack_error = e
        if crash is not None:
            raise _PullError(crash)
        if ack_error is not None:
            raise ack_error
        if not has_more:
            break
        if next_after <= after:  # 防死循环
            raise _PullError("拉取口的 next_after 没往前走")
        after = next_after
    if rejected:
        return "有 %d 批收不下：%s" % (sum(rejected.values()),
                                      "、".join("%d ×%d" % (c, n) for c, n in sorted(rejected.items())))
    return None


def _pull_one(store: Store, target: dict, connect, now: int | None) -> tuple[int, str | None]:
    """拉一个源并记结果；返回 (收下几批, 错误文案或 None)。"""
    counts = {"accepted": 0}
    try:
        error = _walk(store, target, connect or _default_connect, now, counts)
    except _PullError as e:
        error = e.args[0]
    store.record_pull(target["name"], int(time.time()) if now is None else now, error)
    return counts["accepted"], error


def pull_source(store: Store, target: dict,
                connect: Callable[[str], http.client.HTTPConnection] | None = None,
                now: int | None = None) -> str | None:
    """对一个源跑 spec §9.2；自己调 store.record_pull。返回错误文案，None 表示没问题。"""
    return _pull_one(store, target, connect, now)[1]


def pull(store: Store, name: str | None = None,
         connect: Callable[[str], http.client.HTTPConnection] | None = None) -> int:
    """逐个源拉，每个源打印一行结果；全好返回 0，有任何一个出错返回 1。"""
    lock_path = store.path.with_name(store.path.name + ".pull.lock")
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("上一次 pull 还没跑完")
            return 0
        targets = store.pull_targets(name)
        if not targets:
            if name is None:
                print("还没有拉取源（用 source add 加）")
                return 0
            print("没有这个拉取源：%s" % name, file=sys.stderr)
            return 1
        failed = False
        for target in targets:
            accepted, error = _pull_one(store, target, connect, None)
            failed = failed or error is not None
            print("%s：收下 %d 批%s" % (target["name"], accepted, "" if error is None else "，出错：" + error))
        return 1 if failed else 0
    finally:
        os.close(fd)  # 关文件就放锁
