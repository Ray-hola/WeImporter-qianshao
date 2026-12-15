"""WeImporter（前哨版）：收发端推来的微信消息批次，去重落库，交给前哨。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

TAIPEI = timezone(timedelta(hours=8))


def taipei(ts: int | None) -> str:
    """Unix 秒 → 台北时间 "YYYY-MM-DD HH:MM:SS"；None 给 "—"。"""
    if ts is None:
        return "—"
    return datetime.fromtimestamp(ts, TAIPEI).strftime("%Y-%m-%d %H:%M:%S")
