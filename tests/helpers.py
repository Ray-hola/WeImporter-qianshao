"""测试夹具：造一条完整的 wechat-message/1 记录和信封（所有任务的测试共用）。"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone

_TAIPEI = timezone(timedelta(hours=8))


def make_record(rid: str, ts: int = 1797133263, chat_id: str = "10000001@chatroom",
                text: str = "一段文字") -> dict:
    """一条完整记录，字段照协议第 2 节示例。"""
    return {
        "schema": "wechat-message/1",
        "id": rid,
        "server_id": "6372915648203716412",
        "chat": {"id": chat_id, "name": "群名", "kind": "group"},
        "sender": {"id": "wxid_abc", "name": "张三"},
        "time": datetime.fromtimestamp(ts, _TAIPEI).isoformat(),
        "timestamp": ts,
        "type": "text",
        "text": text,
        "links": [],
        "wechat_type": 1,
        "wechat_subtype": 0,
        "group": {"id": rid, "index": 0},
    }


def _batch_id(schema: str, source_id: str, ids) -> str:
    """独立照协议 3.1 复算，不调 envelope.record_batch_id，好交叉验证。"""
    raw = json.dumps({"schema": schema, "source_id": source_id, "ids": sorted(ids)},
                     sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def make_envelope(ids=("10000001@chatroom:1024", "10000001@chatroom:2048"),
                  source_id: str = "wechat-05ff5a4fa2a2", kind: str = "live",
                  seq: int = 1, records: list | None = None) -> dict:
    """一个信封。records 不给就按 ids 生成（时间戳依次 +60 秒）；给了 records 时 batch_id 按它们的 id 算。"""
    if records is None:
        records = [make_record(rid, ts=1797133263 + 60 * i) for i, rid in enumerate(ids)]
    return {
        "batch_id": _batch_id("wechat-message/1", source_id, [r["id"] for r in records]),
        "seq": seq,
        "schema": "wechat-message/1",
        "source_id": source_id,
        "kind": kind,
        "group": {"id": "8f7a0b44", "name": "情报"},
        "records": records,
    }
