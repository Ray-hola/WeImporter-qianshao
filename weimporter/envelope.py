"""envelope：验信封、复算 batch_id。纯函数，不碰库、不碰网络。"""
from __future__ import annotations

import hashlib
import json
import re

SCHEMA = "wechat-message/1"
MAX_RECORDS = 100
MAX_BODY = 1_000_000
BATCH_ID = re.compile(r"[0-9a-f]{64}")
SOURCE_ID = re.compile(r"[A-Za-z0-9._-]{1,128}")
INT64_MAX = 2 ** 63 - 1


class EnvelopeError(Exception):
    """信封不合格：status 是 400 / 422 / 409，message 是中文说明（不含记录内容）。"""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


def record_batch_id(schema: str, source_id: str, ids: list[str]) -> str:
    """协议 3.1：ids 按字符串排序，键排序、紧凑分隔、不转义非 ASCII。"""
    raw = json.dumps({"schema": schema, "source_id": source_id, "ids": sorted(ids)},
                     sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def _is_int(x: object) -> bool:
    return type(x) is int  # 布尔不算


def _is_str(x: object, lo: int, hi: int) -> bool:
    return isinstance(x, str) and lo <= len(x) <= hi


def _bad(message: str) -> EnvelopeError:
    return EnvelopeError(400, message)


def check(envelope: object) -> None:
    """照 spec §6 第 1–4 步的顺序验；不对就抛 EnvelopeError。不处理 kind == "test"。"""
    # 1. schema：先看是不是对象、schema 在不在，再认版本（422）
    if not isinstance(envelope, dict):
        raise _bad("信封必须是 JSON 对象")
    schema = envelope.get("schema")
    if not isinstance(schema, str):
        raise _bad("schema 缺失或不是字符串")
    if schema != SCHEMA:
        raise EnvelopeError(422, "不认识这个 schema，只收 %s" % SCHEMA)

    # 2. 格式（400）
    batch_id = envelope.get("batch_id")
    if not isinstance(batch_id, str) or not BATCH_ID.fullmatch(batch_id):
        raise _bad("batch_id 要是 64 位小写十六进制")
    seq = envelope.get("seq")
    if not _is_int(seq) or not 0 <= seq <= INT64_MAX:
        raise _bad("seq 要是 0 到 2^63-1 的整数")
    source_id = envelope.get("source_id")
    if not isinstance(source_id, str) or not SOURCE_ID.fullmatch(source_id):
        raise _bad("source_id 要是 1–128 个字符，只含 A-Za-z0-9._-")
    if not _is_str(envelope.get("kind"), 1, 32):
        raise _bad("kind 要是 1–32 个字符的字符串")
    group = envelope.get("group")
    if not isinstance(group, dict) or not isinstance(group.get("id"), str) \
            or not isinstance(group.get("name"), str):
        raise _bad("group 要是对象，id、name 都是字符串")
    records = envelope.get("records")
    if not isinstance(records, list) or not 1 <= len(records) <= MAX_RECORDS:
        raise _bad("records 要是 1–%d 条的列表" % MAX_RECORDS)
    ids: list[str] = []
    for i, rec in enumerate(records, 1):
        if not isinstance(rec, dict):
            raise _bad("第 %d 条记录不是对象" % i)
        if not _is_str(rec.get("id"), 1, 256):
            raise _bad("第 %d 条记录的 id 要是 1–256 个字符的字符串" % i)
        ts = rec.get("timestamp")
        if not _is_int(ts) or not -INT64_MAX - 1 <= ts <= INT64_MAX:
            raise _bad("第 %d 条记录的 timestamp 要是整数" % i)
        chat = rec.get("chat")
        if not isinstance(chat, dict) or not isinstance(chat.get("id"), str):
            raise _bad("第 %d 条记录的 chat 要是对象、chat.id 要是字符串" % i)
        if not isinstance(rec.get("schema"), str):
            raise _bad("第 %d 条记录的 schema 要是字符串" % i)
        ids.append(rec["id"])
    if len(set(ids)) != len(ids):
        raise _bad("同一批里记录 id 重复")
    try:  # 孤立代理字符等没法编成 UTF-8，库也存不了
        json.dumps(envelope, ensure_ascii=False).encode()
    except (UnicodeEncodeError, ValueError, TypeError):
        raise _bad("信封里有没法按 UTF-8 编码的内容") from None

    # 3. 记录的 schema 要和信封一致
    if any(rec["schema"] != schema for rec in records):
        raise EnvelopeError(422, "记录的 schema 和信封的不一致")

    # 4. 复算 batch_id
    if record_batch_id(schema, source_id, ids) != batch_id:
        raise EnvelopeError(409, "batch_id 和内容对不上")
