"""store：SQLite 存储。建库、幂等收批次、回执、前哨取（含放弃和重新排队）；令牌、拉取源、清理、状态。

每个公开方法自己开连接、自己提交；写路径是一个 BEGIN IMMEDIATE 事务（串行）。
"""
from __future__ import annotations

import hashlib
import json
import os
import secrets
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path

from .envelope import EnvelopeError, check

DEFAULT_DB = Path(__file__).resolve().parent.parent / "runtime" / "weimporter.sqlite3"
RETRY_SEC = 900  # 前哨没收全，多久后再给它
# 前哨回报没收全满这么多次就放弃这批，不再给。96 次：第一次之后每 15 分钟再给一次，约一天（23 小时 45 分）。
# 一天里前哨各种临时故障（断网、对方限流、发版）都该好了；还收不全的多半永远收不全（文章被删之类），
# 再给只是每天 96 次白抓（可能是付费调用），记录也永远 prune 不掉。要再给就用 batch requeue。
MAX_ATTEMPTS = 96

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS batches (
  batch_id    TEXT PRIMARY KEY,
  source_id   TEXT NOT NULL,
  schema      TEXT NOT NULL,
  kind        TEXT NOT NULL,
  grp         TEXT NOT NULL,
  seq         INTEGER NOT NULL,
  total       INTEGER NOT NULL,
  origin      TEXT NOT NULL,
  received_at INTEGER NOT NULL,
  owned       INTEGER NOT NULL,
  confirmed   INTEGER NOT NULL DEFAULT 0,
  retry_at    INTEGER NOT NULL DEFAULT 0,
  done_at     INTEGER,
  attempts    INTEGER NOT NULL DEFAULT 0,
  given_up    TEXT,
  given_up_at INTEGER
);
CREATE INDEX IF NOT EXISTS batches_todo ON batches (done_at, retry_at);

CREATE TABLE IF NOT EXISTS records (
  source_id    TEXT NOT NULL,
  record_id    TEXT NOT NULL,
  owner_batch  TEXT NOT NULL,
  timestamp    INTEGER NOT NULL,
  body         TEXT,
  delivered_at INTEGER,
  PRIMARY KEY (source_id, record_id)
);
CREATE INDEX IF NOT EXISTS records_owner ON records (owner_batch);
CREATE INDEX IF NOT EXISTS records_delivered ON records (delivered_at) WHERE body IS NOT NULL;

CREATE TABLE IF NOT EXISTS batch_records (
  batch_id  TEXT NOT NULL,
  record_id TEXT NOT NULL,
  PRIMARY KEY (batch_id, record_id)
);

CREATE TABLE IF NOT EXISTS tokens (
  name       TEXT PRIMARY KEY,
  kind       TEXT NOT NULL CHECK (kind IN ('upload', 'consumer')),
  sha256     TEXT NOT NULL UNIQUE,
  created_at INTEGER NOT NULL,
  revoked_at INTEGER
);

CREATE TABLE IF NOT EXISTS sources (
  name        TEXT PRIMARY KEY,
  url         TEXT NOT NULL,
  token       TEXT NOT NULL,
  last_run_at INTEGER,
  last_ok_at  INTEGER,
  last_error  TEXT
);
"""

# 旧库的 batches 没有这几列：建库时补上（新库在上面的 CREATE TABLE 里已经有）。
# attempts：前哨回报没收全的次数；given_up：放弃的原因（GIVE_UP 的键），NULL 是没放弃。
_ADDED_COLUMNS = (("attempts", "INTEGER NOT NULL DEFAULT 0"), ("given_up", "TEXT"), ("given_up_at", "INTEGER"))
GIVE_UP = {"attempts": "回报没收全满 %d 次" % MAX_ATTEMPTS, "bad_body": "正文坏了（解不开或转不成 JSON）"}


def _missing_columns(db: sqlite3.Connection) -> list[tuple[str, str]]:
    have = {row[1] for row in db.execute("PRAGMA table_info(batches)")}
    return [(column, decl) for column, decl in _ADDED_COLUMNS if column not in have]


def _now(now: int | None) -> int:
    return int(time.time()) if now is None else now


def _sha(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _check_name(name: object, what: str) -> None:
    if not isinstance(name, str) or not 1 <= len(name) <= 64:
        raise ValueError("%s的名字要 1–64 个字符" % what)


def _dumps(obj: object) -> str:
    """原样序列化：不转义非 ASCII、紧凑分隔。"""
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def status_of(imported: int, total: int) -> str:
    """spec §6.1：收全是 imported，一条没收是 received，其间是 pending。
    total 为 0（全是重复、没有要交给前哨的批）算收全。"""
    if imported == total:
        return "imported"
    return "received" if imported == 0 else "pending"


def _receipt(db: sqlite3.Connection, batch_id: str) -> dict | None:
    """发端回执：imported = 这批的记录里前哨已收下的条数（重复的算在拥有它的那批上）。"""
    row = db.execute(
        "SELECT b.total, COUNT(r.delivered_at) FROM batches b"
        " JOIN batch_records br ON br.batch_id = b.batch_id"
        " JOIN records r ON r.source_id = b.source_id AND r.record_id = br.record_id"
        " WHERE b.batch_id = ?", (batch_id,)).fetchone()
    if row is None or row[0] is None:  # 聚合在没有这批时也返回一行 (NULL, 0)
        return None
    total, imported = row
    return {"batch_id": batch_id, "total": total, "imported": imported,
            "status": status_of(imported, total)}


def _sources(db: sqlite3.Connection) -> list[dict]:
    rows = db.execute("SELECT name, url, last_run_at, last_ok_at, last_error FROM sources"
                      " ORDER BY name").fetchall()
    return [dict(zip(("name", "url", "last_run_at", "last_ok_at", "last_error"), r)) for r in rows]


class Store:
    def __init__(self, path: Path):
        self.path = Path(path)
        parent = self.path.parent
        try:
            parent.mkdir(parents=True, mode=0o700)
            os.chmod(parent, 0o700)  # mkdir 受 umask 影响，显式收紧
        except FileExistsError:
            pass  # 已有的目录不动
        try:
            os.close(os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600))
            os.chmod(self.path, 0o600)
        except FileExistsError:
            pass
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")  # WAL 只在建库时设一次，写在库文件里
            db.executescript(_SCHEMA_SQL)
            missing = _missing_columns(db)
        if missing:  # 只有旧库才拿写锁
            with self._tx() as db:  # 拿着写锁再看一遍，两个进程同时打开旧库也只补一次
                for column, decl in _missing_columns(db):
                    db.execute("ALTER TABLE batches ADD COLUMN %s %s" % (column, decl))

    def _connect(self) -> sqlite3.Connection:
        # isolation_level=None：不让 sqlite3 模块自己开事务，事务由下面两个方法显式管
        db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        db.execute("PRAGMA busy_timeout=5000")
        return db

    @contextmanager
    def _tx(self):
        """写事务：BEGIN IMMEDIATE 先拿写锁（别的写者在这里等），成功提交，出错回滚。"""
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                try:
                    db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            db.execute("COMMIT")

    @contextmanager
    def _read(self):
        """读事务：一个快照里读完几条查询；关连接时自动结束。"""
        with closing(self._connect()) as db:
            db.execute("BEGIN")
            yield db

    # ---- 收批次 ----

    def ingest(self, envelope: object, origin: str, now: int | None = None) -> tuple[int, dict]:
        """spec §6：验信封，落库，回发端回执。EnvelopeError 转成状态码；库错误往上抛。"""
        try:
            check(envelope)
        except EnvelopeError as e:
            return e.status, {"error": e.message}
        batch_id = envelope["batch_id"]
        records = envelope["records"]
        if envelope["kind"] == "test":  # 发测试：验过就丢，不落库
            return 202, {"batch_id": batch_id, "total": len(records), "imported": 0, "status": "test"}
        now = _now(now)
        with self._tx() as db:
            if db.execute("SELECT 1 FROM batches WHERE batch_id = ?", (batch_id,)).fetchone() is None:
                source_id = envelope["source_id"]
                owned = 0
                for rec in records:
                    cur = db.execute(
                        "INSERT OR IGNORE INTO records (source_id, record_id, owner_batch, timestamp, body)"
                        " VALUES (?, ?, ?, ?, ?)",
                        (source_id, rec["id"], batch_id, rec["timestamp"], _dumps(rec)))
                    owned += cur.rowcount
                db.executemany("INSERT INTO batch_records (batch_id, record_id) VALUES (?, ?)",
                               [(batch_id, rec["id"]) for rec in records])
                group = envelope["group"]
                db.execute(
                    "INSERT INTO batches (batch_id, source_id, schema, kind, grp, seq, total, origin,"
                    " received_at, owned, done_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (batch_id, source_id, envelope["schema"], envelope["kind"],
                     _dumps({"id": group["id"], "name": group["name"]}), envelope["seq"], len(records),
                     origin, now, owned, now if owned == 0 else None))
            receipt = _receipt(db, batch_id)
        return 202, receipt

    def receipt(self, batch_id: str) -> dict | None:
        """发端回执（spec §6.1）；没有这批返回 None。"""
        with self._read() as db:
            return _receipt(db, batch_id)

    # ---- 给前哨 ----

    def next_batch(self, now: int | None = None) -> dict | None:
        """spec §8.1：最早一批没收全、没放弃、到了重试时间的；只带这批第一次带来的记录。

        正文解不开、或者整批转不成 JSON（比如嵌套太深，回应时再包一层就超出递归深度）的批，
        记成放弃（bad_body）、接着看下一批：不然它排在最前面，/next 会一直 500，后面的批全堵住。"""
        now = _now(now)
        while True:
            with self._read() as db:
                row = db.execute(
                    "SELECT batch_id, source_id, schema, kind, grp, seq, received_at FROM batches"
                    " WHERE done_at IS NULL AND given_up IS NULL AND owned > 0 AND retry_at <= ?"
                    " ORDER BY rowid LIMIT 1", (now,)).fetchone()
                if row is None:
                    return None
                batch_id, source_id, schema, kind, grp, seq, received_at = row
                bodies = [body for (body,) in db.execute(
                    "SELECT body FROM records WHERE owner_batch = ? AND body IS NOT NULL"
                    " ORDER BY timestamp, record_id", (batch_id,))]
            try:
                records = [json.loads(body) for body in bodies]
                batch = {"batch_id": batch_id, "source_id": source_id, "schema": schema, "kind": kind,
                         "group": json.loads(grp), "seq": seq, "received_at": received_at,
                         "total": len(records), "records": records}
                _dumps({"batch": batch})  # server 回应的就是这个形状：先试一遍
            except (ValueError, RecursionError):
                with self._tx() as db:
                    db.execute("UPDATE batches SET given_up = 'bad_body', given_up_at = ?"
                               " WHERE batch_id = ? AND done_at IS NULL AND given_up IS NULL", (now, batch_id))
                continue
            return batch

    def confirm(self, batch_id: str, imported: int, now: int | None = None) -> tuple[int, dict]:
        """spec §8.2：前哨回报收下几条。进度只往前走；收全了记 done_at 和 delivered_at。

        没收全：15 分钟后再给，attempts 加一；满 MAX_ATTEMPTS 次就放弃（given_up = 'attempts'），不再给。
        只有这批已经到了可以再给的时候（retry_at <= now）才算一次：同一个回报重发（15 分钟内）不多算。
        放弃了的批又来回报：收全照样算完成；没收全只记进度，不再排重给。"""
        now = _now(now)
        with self._tx() as db:
            row = db.execute("SELECT owned, confirmed, done_at, retry_at, attempts, given_up FROM batches"
                             " WHERE batch_id = ?", (batch_id,)).fetchone()
            if row is None:
                return 404, {"error": "没有这一批"}
            owned, confirmed, done_at, retry_at, attempts, given_up = row
            if type(imported) is not int or not 0 <= imported <= owned:
                return 400, {"error": "imported 超出范围"}
            if done_at is None:
                if imported == owned:
                    confirmed = owned
                    done_at = now
                    db.execute("UPDATE batches SET confirmed = ?, done_at = ?, given_up = NULL,"
                               " given_up_at = NULL WHERE batch_id = ?", (owned, now, batch_id))
                    db.execute("UPDATE records SET delivered_at = ?"
                               " WHERE owner_batch = ? AND delivered_at IS NULL", (now, batch_id))
                elif given_up is not None:
                    confirmed = max(confirmed, imported)
                    db.execute("UPDATE batches SET confirmed = ? WHERE batch_id = ?", (confirmed, batch_id))
                else:
                    confirmed = max(confirmed, imported)
                    if retry_at <= now:
                        attempts += 1
                    if attempts >= MAX_ATTEMPTS:
                        db.execute("UPDATE batches SET confirmed = ?, attempts = ?, given_up = 'attempts',"
                                   " given_up_at = ? WHERE batch_id = ?", (confirmed, attempts, now, batch_id))
                    else:
                        db.execute("UPDATE batches SET confirmed = ?, attempts = ?, retry_at = ?"
                                   " WHERE batch_id = ?", (confirmed, attempts, now + RETRY_SEC, batch_id))
            shown = owned if done_at is not None else confirmed
        return 200, {"batch_id": batch_id, "total": owned, "imported": shown,
                     "status": status_of(shown, owned)}

    # ---- 放弃了的批 ----

    def given_up_batches(self) -> list[dict]:
        """放弃了、不再给前哨的批，按收到的先后。只有 batch_id、计数和时间，没有记录内容。"""
        with self._read() as db:
            rows = db.execute(
                "SELECT b.batch_id, b.received_at, b.given_up, b.given_up_at, b.attempts, b.owned, b.confirmed,"
                " NOT EXISTS (SELECT 1 FROM records r WHERE r.owner_batch = b.batch_id AND r.body IS NULL)"
                " FROM batches b WHERE b.given_up IS NOT NULL ORDER BY b.rowid").fetchall()
        keys = ("batch_id", "received_at", "given_up", "given_up_at", "attempts", "owned", "confirmed",
                "bodies_kept")
        return [dict(zip(keys, r[:-1] + (bool(r[-1]),))) for r in rows]

    def requeue(self, batch_id: str) -> bool:
        """把一批放弃了的重新排队：次数归零，下一次 next 就可以给（按收到的先后排）。
        没有这批返回 False；没放弃（还在排队或已经收全）、或者正文已经被 prune 清掉了，抛 ValueError。"""
        with self._tx() as db:
            row = db.execute("SELECT given_up FROM batches WHERE batch_id = ?", (batch_id,)).fetchone()
            if row is None:
                return False
            if row[0] is None:
                raise ValueError("这一批没有被放弃（还在排队，或者已经收全），不用重新排队")
            if db.execute("SELECT 1 FROM records WHERE owner_batch = ? AND body IS NULL LIMIT 1",
                          (batch_id,)).fetchone() is not None:
                raise ValueError("这一批的正文已经被 prune 清掉了，不能再给前哨")
            db.execute("UPDATE batches SET given_up = NULL, given_up_at = NULL, attempts = 0, retry_at = 0"
                       " WHERE batch_id = ?", (batch_id,))
        return True

    # ---- 令牌 ----

    def add_token(self, kind: str, name: str, now: int | None = None) -> str:
        """发一把令牌，返回原文（只此一次）；库里只存 sha256。"""
        if kind not in ("upload", "consumer"):
            raise ValueError("令牌种类只能是 upload 或 consumer")
        _check_name(name, "令牌")
        token = secrets.token_urlsafe(32)
        with self._tx() as db:
            if db.execute("SELECT 1 FROM tokens WHERE name = ?", (name,)).fetchone() is not None:
                raise ValueError("已经有叫这个名字的令牌")
            if kind == "consumer":
                # 消费进度全局只有一份（batches 上的 confirmed/retry_at/done_at），第二把消费令牌会和前哨抢批
                old = [n for (n,) in db.execute("SELECT name FROM tokens WHERE kind = 'consumer'"
                                                " AND revoked_at IS NULL ORDER BY name")]
                if old:
                    raise ValueError(
                        "已经有一把没吊销的消费令牌「%s」。只能有一个消费端：所有消费令牌共用同一个进度，"
                        "第二把会把前哨的批抢走。要换令牌，先吊销旧的（token revoke %s），再发新的。"
                        % ("」「".join(old), old[0]))
            db.execute("INSERT INTO tokens (name, kind, sha256, created_at) VALUES (?, ?, ?, ?)",
                       (name, kind, _sha(token), _now(now)))
        return token

    def check_token(self, kind: str, token: str) -> str | None:
        """种类对、没吊销就返回令牌名，否则 None。"""
        if not isinstance(token, str):
            return None
        try:
            digest = _sha(token)
        except UnicodeEncodeError:
            return None
        with self._read() as db:
            row = db.execute("SELECT name FROM tokens WHERE sha256 = ? AND kind = ? AND revoked_at IS NULL",
                             (digest, kind)).fetchone()
        return None if row is None else row[0]

    def list_tokens(self) -> list[dict]:
        with self._read() as db:
            rows = db.execute("SELECT name, kind, created_at, revoked_at FROM tokens ORDER BY name").fetchall()
        return [dict(zip(("name", "kind", "created_at", "revoked_at"), r)) for r in rows]

    def revoke_token(self, name: str, now: int | None = None) -> bool:
        """吊销，马上生效；没有这个名字返回 False。已吊销的再吊销不改时间。"""
        with self._tx() as db:
            if db.execute("SELECT 1 FROM tokens WHERE name = ?", (name,)).fetchone() is None:
                return False
            db.execute("UPDATE tokens SET revoked_at = ? WHERE name = ? AND revoked_at IS NULL",
                       (_now(now), name))
        return True

    # ---- 拉取源 ----

    def add_source(self, name: str, url: str, token: str) -> None:
        """url 由调用方先规范化；令牌存原文（要拿去请求）。"""
        _check_name(name, "拉取源")
        if not isinstance(url, str) or not url:
            raise ValueError("拉取源地址不能为空")
        if not isinstance(token, str) or not token:
            raise ValueError("拉取源令牌不能为空")
        with self._tx() as db:
            if db.execute("SELECT 1 FROM sources WHERE name = ?", (name,)).fetchone() is not None:
                raise ValueError("已经有叫这个名字的拉取源")
            db.execute("INSERT INTO sources (name, url, token) VALUES (?, ?, ?)", (name, url, token))

    def list_sources(self) -> list[dict]:
        """不含令牌。"""
        with self._read() as db:
            return _sources(db)

    def pull_targets(self, name: str | None = None) -> list[dict]:
        """要去拉的源（含令牌）；给了名字只返回那一个，没有就空列表。"""
        sql, args = "SELECT name, url, token FROM sources", ()
        if name is not None:
            sql, args = sql + " WHERE name = ?", (name,)
        with self._read() as db:
            rows = db.execute(sql + " ORDER BY name", args).fetchall()
        return [dict(zip(("name", "url", "token"), r)) for r in rows]

    def remove_source(self, name: str) -> bool:
        with self._tx() as db:
            return db.execute("DELETE FROM sources WHERE name = ?", (name,)).rowcount > 0

    def record_pull(self, name: str, now: int, error: str | None) -> None:
        """记一次拉取的结果：成功清掉上次的错，失败只记错、不动上次成功时间。"""
        with self._tx() as db:
            if error is None:
                db.execute("UPDATE sources SET last_run_at = ?, last_ok_at = ?, last_error = NULL"
                           " WHERE name = ?", (now, now, name))
            else:
                db.execute("UPDATE sources SET last_run_at = ?, last_error = ? WHERE name = ?",
                           (now, error, name))

    # ---- 清理和状态 ----

    def prune(self, keep_days: int, now: int | None = None) -> int:
        """spec §11：前哨收下早于 keep_days 天的记录，和早于 keep_days 天放弃了的批的记录，正文置空；
        id、批次、回执都留着。返回清掉的条数。"""
        if type(keep_days) is not int or keep_days < 1:
            raise ValueError("保留天数至少 1")
        cutoff = _now(now) - keep_days * 86400
        with self._tx() as db:
            return db.execute(
                "UPDATE records SET body = NULL WHERE body IS NOT NULL"
                " AND ((delivered_at IS NOT NULL AND delivered_at < ?)"
                " OR owner_batch IN (SELECT batch_id FROM batches WHERE given_up IS NOT NULL AND given_up_at < ?))",
                (cutoff, cutoff)).rowcount

    def stats(self) -> dict:
        """只有计数和时间，没有记录内容。"""
        with self._read() as db:
            batches = db.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
            waiting_batches, waiting_records = db.execute(
                "SELECT COUNT(*), COALESCE(SUM(owned), 0) FROM batches"
                " WHERE done_at IS NULL AND given_up IS NULL AND owned > 0").fetchone()
            given_up_batches, given_up_records, given_up_bad_body = db.execute(
                "SELECT COUNT(*), COALESCE(SUM(owned), 0), COALESCE(SUM(given_up = 'bad_body'), 0)"
                " FROM batches WHERE given_up IS NOT NULL").fetchone()
            stored = db.execute("SELECT COUNT(*) FROM records WHERE body IS NOT NULL").fetchone()[0]
            delivered = db.execute("SELECT COUNT(*) FROM records WHERE delivered_at IS NOT NULL").fetchone()[0]
            last_push = dict(db.execute(
                "SELECT t.name, MAX(b.received_at) FROM tokens t JOIN batches b ON b.origin = t.name"
                " WHERE t.kind = 'upload' GROUP BY t.name").fetchall())
            sources = _sources(db)
        return {"batches": batches, "waiting_batches": waiting_batches, "waiting_records": waiting_records,
                "given_up_batches": given_up_batches, "given_up_records": given_up_records,
                "given_up_bad_body": given_up_bad_body,
                "stored_bodies": stored, "delivered": delivered, "last_push": last_push,
                "sources": sources}
