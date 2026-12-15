# WeImporter（前哨版）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 做出 WeImporter 收端：幂等收 WeExporter 推来的信封、能去发端拉取口拉、按 Ray 定的规则全存（默认一直留，只有手动 `prune`）、给前哨一个 `next` / `receipts` 消费口，全部有测试。

**Architecture:** `envelope`（纯函数验信封、复算 batch_id）← `store`（SQLite，唯一碰库的模块）← `server`（HTTP：推送 + 前哨取）/ `puller`（拉取器）← `__main__`（命令行）。`serve` 是唯一常驻进程；`pull` 是定时跑的一次性命令，`prune` 是手动跑的一次性命令。

**Tech Stack:** Python 3.10+ 标准库（`sqlite3`、`http.server`、`http.client`、`unittest`），零依赖。

**Spec:** `docs/superpowers/specs/2026-12-14-weimporter-design.md`（下文「spec §n」指它的第 n 节）。

## Global Constraints

- 只用标准库；代码要能在 Python 3.10 上跑（不用 `datetime.UTC`、`tomllib`、`except*` 等 3.11+ 的东西）。
- 时间真相是 Unix 秒（`int(time.time())`）；给人看的时间一律台北 `+08:00`，用 `weimporter.taipei(ts)`。
- 所有面向人的文字（命令输出、错误体 `{"error": …}`、README、docs）用中文；代码注释跟着用中文、简短。
- **任何日志、命令输出、错误体里都不出现记录内容（发送者、正文、群名）和令牌原文。**
- 库：目录 700、文件 600、WAL、`busy_timeout` 5000 毫秒；默认 `<仓库>/runtime/weimporter.sqlite3`。
- 常量（照抄 spec）：`SCHEMA = "wechat-message/1"`；一批最多 100 条；推送体上限 1,000,000 字节；前哨回执体上限 16384 字节；重试间隔 900 秒；默认端口 18813；拉取 `limit=50`；拉取回应上限 60,000,000 字节；网络读写超时 30 秒；`prune --keep-days` 必填、没有默认值、至少 1（记录默认一直留，没有清理定时器）。
- 测试：`python3 -m unittest discover -s tests -t .`，在仓库根目录跑；HTTP 一律走 `socket.socketpair()`（Claude 的沙箱里连不上回环 TCP）。
- 提交：作者 `ray <ruixupeng@gmail.com>`（仓库已配置），提交说明中文，末尾 `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`；只在本地提交，不推。
- WeExporter 仓库（`~/Desktop/Tools/wechat-cli`）只允许改 `docs/protocol.md`，提交前要 Ray 点头。

## Review Focus

1. **两个连接同时推同一批**：两边都回 202、同一份回执，库里只有一行，`owned` 不重复算。→ Task 2 `test_concurrent_same_batch`。
2. **声明的 `Content-Length` 比实际发来的长、或客户端发一半停住**：处理线程在超时后自己结束，不挂住、不往 stderr 打 traceback。→ Task 4 `test_short_body_times_out`。
3. **体是乱码字节或嵌套极深的 JSON**：回 400，不是 500。→ Task 4 `test_garbage_bodies_are_400`。
4. **记录 id 里有中文**：复算 batch_id 时必须 `ensure_ascii=False`，和发端算出来的一致，不能误判 409。→ Task 1 `test_non_ascii_ids`。
5. **`Authorization` 头的各种写法**（小写 `bearer`、多空格、空令牌、没有 `Bearer` 前缀）：一律 401，不崩。→ Task 4 `test_auth_header_variants`。

---

## 执行顺序（并行）

| 波次 | 任务 | 说明 |
|---|---|---|
| A（顺序） | Task 1 → Task 2 → Task 3 | 地基：envelope、store。后面全靠它们的接口 |
| B（并行） | Task 4、Task 5、Task 7 | 各写各的文件，互不依赖 |
| C | Task 6 | 命令行要用到 server 和 puller |
| 收尾 | 一次整体评审 + 全量测试 | |

并行的子代理只改自己任务列出的文件，**不自己提交**；主会话在每个任务验收后替它提交。

---

### Task 1: 骨架、台北时间、envelope

**Files:**
- Create: `weimporter/__init__.py`、`weimporter/envelope.py`
- Create: `tests/__init__.py`（空）、`tests/helpers.py`、`tests/test_envelope.py`

**Interfaces:**
- Produces（`weimporter/__init__.py`）：`TAIPEI = timezone(timedelta(hours=8))`；`taipei(ts: int | None) -> str`，返回 `"%Y-%m-%d %H:%M:%S"`，`None` 返回 `"—"`。
- Produces（`weimporter/envelope.py`）：
  - `SCHEMA = "wechat-message/1"`、`MAX_RECORDS = 100`、`MAX_BODY = 1_000_000`、`BATCH_ID = re.compile(r"[0-9a-f]{64}")`
  - `class EnvelopeError(Exception)`：属性 `status: int`、`message: str`（中文）。
  - `record_batch_id(schema: str, source_id: str, ids: list[str]) -> str`：照协议 3.1（`sort_keys=True, separators=(",", ":"), ensure_ascii=False`，`ids` 按字符串排序）。
  - `check(envelope: object) -> None`：照 spec §6 第 1–4 步的顺序验，不对就 `raise EnvelopeError(status, message)`，status 是 400 / 422 / 409。不处理 `kind == "test"`（那是 store 的事）。
- Produces（`tests/helpers.py`，后面所有任务的测试都用）：
  - `make_record(rid: str, ts: int = 1797133263, chat_id: str = "10000001@chatroom", text: str = "一段文字") -> dict`：一条完整的 `wechat-message/1` 记录（字段照协议第 2 节示例，含 `sender`、`text`、`links: []`）。
  - `make_envelope(ids=("10000001@chatroom:1024", "10000001@chatroom:2048"), source_id="wechat-05ff5a4fa2a2", kind="live", seq=1, records=None) -> dict`：`records` 不给就用 `make_record` 按 `ids` 生成；`batch_id` **自己用 `hashlib` 照协议 3.1 算**（不调 `envelope.record_batch_id`，好交叉验证）。

- [ ] **Step 1: 写失败的测试 `tests/test_envelope.py`**

```python
def test_protocol_example(self):  # 协议 3.1 的可复算例子
    self.assertEqual(record_batch_id(SCHEMA, "wechat-05ff5a4fa2a2",
        ["10000001@chatroom:2048", "10000001@chatroom:1024"]),
        "b0b4b172b8727c4a5b11f00fc267b723ce15278bc2c3be37de4ca69da2d68da2")
    self.assertEqual(make_envelope()["batch_id"], "b0b4b172b8727c4a5b11f00fc267b723ce15278bc2c3be37de4ca69da2d68da2")
def test_string_sort_not_numeric(self):  # "…:1024" 排在 "…:900" 前面
def test_non_ascii_ids(self):  # Review Focus 4：id 含「测试群」，check(make_envelope(ids=[...])) 不抛
def test_valid_passes(self):  # check(make_envelope()) 不抛；多出来的信封键也不抛
def test_400_cases(self):
    # 逐项用 subTest，每个都断言 cm.exception.status == 400：
    # 不是 dict；缺 schema；schema 不是字符串；batch_id 大写 / 63 位；seq 是 True / -1 / 2**63 / "1"；
    # source_id 空 / 129 个字符 / 含空格；kind 空 / 33 个字符；group 不是对象 / group.name 不是字符串；
    # records 空 / 101 条 / 不是列表；记录不是对象；id 空 / 257 个字符 / 不是字符串；
    # timestamp 是 True / 1.5；chat 缺失 / chat.id 不是字符串；记录 schema 不是字符串；同一批 id 重复
def test_422_unknown_schema(self):  # 信封 schema "wechat-message/2" → 422（即使别的字段全不对，也先报 422）
def test_422_record_schema_mismatch(self):
def test_409_recompute_mismatch(self):  # 改掉一个 id 或 source_id 但保留原 batch_id → 409
def test_taipei(self):
    self.assertEqual(taipei(1797133263), "2026-12-13 11:41:03")
    self.assertEqual(taipei(None), "—")
```

- [ ] **Step 2: 跑测试，确认失败**

Run: `python3 -m unittest tests.test_envelope -v`
Expected: FAIL，`ModuleNotFoundError: No module named 'weimporter'` 或 ImportError

- [ ] **Step 3: 实现 `weimporter/__init__.py`、`weimporter/envelope.py`、`tests/helpers.py`**

`check` 的顺序要照 spec §6：先「是不是 dict」→「schema 存在且是字符串」→「schema 认不认识（422）」→ 其余格式（400）→ 记录 schema 不一致（422）→ 复算（409）。布尔值用 `type(x) is int` 排除。

- [ ] **Step 4: 跑测试，确认通过**

Run: `python3 -m unittest tests.test_envelope -v`
Expected: 全部 OK

- [ ] **Step 5: 提交**

```bash
git add weimporter/__init__.py weimporter/envelope.py tests/__init__.py tests/helpers.py tests/test_envelope.py
git commit -m "envelope：验信封、复算 batch_id" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: store 核心：建库、幂等收批次、回执、前哨取

**Files:**
- Create: `weimporter/store.py`
- Test: `tests/test_store.py`

**Interfaces:**
- Consumes: `envelope.check`、`EnvelopeError`、`SCHEMA`（Task 1）；`tests.helpers.make_envelope` / `make_record`。
- Produces（`weimporter/store.py`）：
  - `DEFAULT_DB = Path(__file__).resolve().parent.parent / "runtime" / "weimporter.sqlite3"`、`RETRY_SEC = 900`
  - `class Store`，构造 `Store(path: Path)`：建目录（700）、建库（600）、建 spec §5 的全部表和索引（`CREATE … IF NOT EXISTS`）、WAL、`busy_timeout`。属性 `path`。每个方法自己开连接、自己提交（同 PR #6 的 `Inbox.connect`）。
  - `ingest(envelope: object, origin: str, now: int | None = None) -> tuple[int, dict]`：spec §6。`EnvelopeError` 转成 `(e.status, {"error": e.message})`；库错误不接，往上抛。
  - `receipt(batch_id: str) -> dict | None`：spec §6.1 的 `{"batch_id", "total", "imported", "status"}`；没有这批返回 `None`。
  - `next_batch(now: int | None = None) -> dict | None`：spec §8.1 里 `"batch"` 的值。
  - `confirm(batch_id: str, imported: int, now: int | None = None) -> tuple[int, dict]`：spec §8.2。200 + 回执；没有这批 `(404, {"error": "没有这一批"})`；`imported` 不在 `0..owned` 里 `(400, {"error": "imported 超出范围"})`。（键和类型由 server 先验。）

- [ ] **Step 1: 写失败的测试 `tests/test_store.py`**（每个测试用 `tempfile.TemporaryDirectory()` 里的新库）

```python
def test_db_permissions(self):  # 库文件 0o600；目录不存在时建出来是 0o700
def test_ingest_new(self):
    st, r = store.ingest(make_envelope(), "Ray 的 Mac", now=100)
    self.assertEqual((st, r), (202, {"batch_id": B0, "total": 2, "imported": 0, "status": "received"}))
def test_resend_same_receipt_one_row(self):  # 再推一次 → 同样的 (202, 回执)；batches 只有一行
def test_resend_different_seq_kind_group_keeps_first(self):  # seq=9、kind="manual"、group 换 → 202；库里 seq/kind/grp/origin 仍是第一次的
def test_resend_changed_record_content_not_overwritten(self):  # 同 id 集合、text 改了 → 202；body 还是第一次的
def test_test_batch_not_stored(self):
    st, r = store.ingest(make_envelope(ids=["test:abcdef123456"], source_id="wechat-test", kind="test", seq=0), "x")
    self.assertEqual(st, 202); self.assertEqual(r["status"], "test"); self.assertEqual(r["imported"], 0)
    # batches、records、batch_records 都是空的；next_batch() 是 None
def test_envelope_errors_pass_through(self):  # 409 / 422 / 400 原样回 {"error": 中文}，库里什么都没写
def test_overlapping_batches_owned(self):
    # A = ids [a,b]，B = ids [b,c]：A.owned == 2、B.owned == 1；全是重复的批 C = [a] → owned 0、done_at 不为空、next 不给它
def test_next_order_and_content(self):
    # 先 A 后 B → next 给 A；records 只有 A 拥有的，按 (timestamp, id) 排；total == len(records)；带 source_id/schema/kind/group/seq/received_at
    # 不回报时再 next 还是 A
def test_confirm_full(self):
    # confirm(A, 2) → (200, {"batch_id": A, "total": 2, "imported": 2, "status": "imported"})；next 给 B；
    # A 的记录 delivered_at == now；B 的发端回执 imported == 1、status "pending"（共享的 b 已收下）
def test_confirm_partial_retry(self):
    # confirm(A, 1, now=1000) → status "pending"、imported 1；next(now=1899) 不给 A，next(now=1900) 给 A；
    # 之后 confirm(A, 0) 不会把 confirmed 降回 0
def test_confirm_errors(self):  # 没有的 batch → 404；imported = 3（> owned）或 -1 → 400
def test_confirm_done_again_is_noop(self):  # 收全后再 confirm(A, 1) → 200，仍是 imported
def test_concurrent_same_batch(self):
    # Review Focus 1：两个线程同时 ingest 同一个信封（各自的 Store 对象、同一个库文件）
    # → 都是 202、回执相同；batches 一行；records 两行；owned == 2
```

- [ ] **Step 2: 跑测试，确认失败**

Run: `python3 -m unittest tests.test_store -v`
Expected: FAIL，ImportError

- [ ] **Step 3: 实现 `weimporter/store.py` 的上述部分**

`ingest` 先 `check`（事务外），再在一个 `BEGIN IMMEDIATE` 事务里查有没有、写 `batches`、逐条 `INSERT OR IGNORE INTO records`（看 `cursor.rowcount` 算 `owned`）、写 `batch_records`。发端回执的 `imported` 用一条 SQL 算：

```sql
SELECT b.total, COUNT(r.delivered_at) FROM batches b
JOIN batch_records br ON br.batch_id = b.batch_id
JOIN records r ON r.source_id = b.source_id AND r.record_id = br.record_id
WHERE b.batch_id = ?
```

`status` 由 `(imported, total)` 推出（spec §6.1），写成一个模块级小函数，`confirm` 也用它。

- [ ] **Step 4: 跑测试，确认通过**

Run: `python3 -m unittest tests.test_store tests.test_envelope -v`
Expected: 全部 OK

- [ ] **Step 5: 提交**

```bash
git add weimporter/store.py tests/test_store.py
git commit -m "store：幂等收批次、回执、前哨取" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: store 管理：令牌、拉取源、清理、状态

**Files:**
- Modify: `weimporter/store.py`（只加方法，不改 Task 2 的）
- Test: `tests/test_store_admin.py`

**Interfaces:**
- Produces（`Store` 的方法）：
  - `add_token(kind: str, name: str, now: int | None = None) -> str`：返回令牌原文 `secrets.token_urlsafe(32)`，库里存 `hashlib.sha256(token.encode()).hexdigest()`。`kind` 不是 `upload` / `consumer`、名字不是 1–64 个字符、名字已有 → `ValueError(中文)`。
  - `check_token(kind: str, token: str) -> str | None`：种类对、没吊销就返回名字，否则 `None`。
  - `list_tokens() -> list[dict]`：键 `name, kind, created_at, revoked_at`（没有哈希），按名字排。
  - `revoke_token(name: str, now: int | None = None) -> bool`：没有这个名字返回 `False`。
  - `add_source(name: str, url: str, token: str) -> None`：`url` 由调用方先规范化；名字 1–64 个字符、已有、令牌为空 → `ValueError`。
  - `list_sources() -> list[dict]`：键 `name, url, last_run_at, last_ok_at, last_error`（没有令牌）。
  - `pull_targets(name: str | None = None) -> list[dict]`：键 `name, url, token`；给了名字只返回那一个（没有就空列表）。
  - `remove_source(name: str) -> bool`
  - `record_pull(name: str, now: int, error: str | None) -> None`：设 `last_run_at = now`；`error is None` 时 `last_ok_at = now`、`last_error = NULL`，否则 `last_error = error`。
  - `prune(keep_days: int, now: int | None = None) -> int`：spec §11；返回清掉的条数；`keep_days < 1` → `ValueError`。
  - `stats() -> dict`：键 `batches, waiting_batches, waiting_records, stored_bodies, delivered`（整数）、`last_push`（`{上传令牌名: 最近一次 received_at}`，只算 `origin` 是令牌名的）、`sources`（同 `list_sources()`）。

- [ ] **Step 1: 写失败的测试 `tests/test_store_admin.py`**

```python
def test_token_roundtrip(self):
    t = store.add_token("upload", "Ray 的 Mac")
    self.assertEqual(len(t), 43)
    self.assertEqual(store.check_token("upload", t), "Ray 的 Mac")
    self.assertIsNone(store.check_token("consumer", t))  # 种类不对
    # 库文件的字节里找不到 t（只存哈希）
def test_token_revoke(self):  # revoke 后 check_token → None；revoke 不存在的名字 → False
def test_token_errors(self):  # 重名、kind="admin"、名字空 / 65 个字符 → ValueError
def test_list_tokens_no_secret(self):  # 每项只有 name/kind/created_at/revoked_at 四个键
def test_sources(self):
    # add → list_sources 不含 token；pull_targets() 含 token；pull_targets("没有") == []；
    # record_pull(err) 后 last_error 有值、last_ok_at 不变；record_pull(None) 后清空；remove → True、再 remove → False
def test_prune(self):
    # A 在 now=0 被 confirm 收全；prune(30, now=30*86400 - 1) → 0；prune(30, now=30*86400 + 1) → 2，body 为空；
    # 没收下的 B 不清；再推一批含 A 的记录 → 那些记录不算新（owned 0）、next 不给
def test_prune_rejects_zero(self):
def test_stats(self):  # 推 A、B，确认 A：batches 2、waiting_batches 1、waiting_records == B.owned、delivered == 2、last_push 有令牌名；stats 的 repr 里没有记录 text
```

- [ ] **Step 2: 跑测试，确认失败**

Run: `python3 -m unittest tests.test_store_admin -v`
Expected: FAIL，`AttributeError: 'Store' object has no attribute 'add_token'`

- [ ] **Step 3: 在 `weimporter/store.py` 里实现上述方法**

- [ ] **Step 4: 跑测试，确认通过**

Run: `python3 -m unittest discover -s tests -t . -v`
Expected: 全部 OK

- [ ] **Step 5: 提交**

```bash
git add weimporter/store.py tests/test_store_admin.py
git commit -m "store：令牌、拉取源、清理、状态" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: server（HTTP：推送 + 前哨取）

**Files:**
- Create: `weimporter/server.py`
- Test: `tests/test_server.py`

**Interfaces:**
- Consumes: `Store.ingest / next_batch / confirm / check_token`（Task 2、3）；`envelope.MAX_BODY`、`BATCH_ID`；`weimporter.taipei`。
- Produces：
  - 常量 `DEFAULT_HOST = "127.0.0.1"`、`DEFAULT_PORT = 18813`、`MAX_RECEIPT_BODY = 16384`、`REQUEST_TIMEOUT = 30`（测试会改小）。
  - `make_handler(store: Store, log: Callable[[str], None] | None = None) -> type[BaseHTTPRequestHandler]`：`log` 默认写 stderr（一行一条，格式 `"{taipei(now)} {方法} {路径} {状态码} {令牌名或-} {batch_id或-} {条数或-}"`）。
  - `make_server(store: Store, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> ThreadingHTTPServer`：host 不是 `127.0.0.1` / `::1` / `localhost` → `ValueError("只能听回环地址（127.0.0.1、::1、localhost）")`；`daemon_threads = True`；`::1` 时 `address_family = AF_INET6`。

行为照 spec §4.1、§7、§8：路径 → 令牌 → `Content-Length` → 体；`protocol_version = "HTTP/1.0"`；`server_version = "WeImporter"`、`sys_version = ""`；关掉标准库自带的请求日志；`setup()` 里 `settimeout(REQUEST_TIMEOUT)`；读体超时或连接断了就直接结束（不回应、不打 traceback）；处理中没接住的异常 → 500 `{"error": "服务出了点意外，请重试。"}`。错误文案：401 `"令牌不对"`、404 `"没有这个接口"`、长度不对 400 `"要带数字的 Content-Length"`、413 `"体太大了"`、JSON 坏 400 `"体不是合法的 JSON"`、前哨回执形状不对 400 `"回执格式不对"`。

- [ ] **Step 1: 写失败的测试 `tests/test_server.py`**

测试里写一个 `call(method, path, body=None, token=None, headers=None, length=UNSET, raw=None) -> tuple[int, dict, bytes]`：`socket.socketpair()`，一端在线程里 `Handler(b, ("127.0.0.1", 1), None)`，另一端发原始请求、读到 EOF、解析状态行和头（照 WeExporter `tests/test_feed.py` 的 `call`）。

```python
def test_push_202_and_resend(self):  # 上传令牌推 make_envelope() → 202 + 回执；再推同样回执
def test_push_status_table(self):
    # spec §7.1 每一行一个 subTest：错路径 404、GET /v1/records/batches 404、没令牌 401（带 WWW-Authenticate: Bearer）、
    # 拿消费令牌推 401、没 Content-Length 400、Content-Length "abc" 400、1_000_001 → 413、非对象 JSON 400、
    # schema /2 → 422、batch_id 对不上 409、测试批 202 status "test"
def test_413_does_not_read_body(self):  # 声明 1_000_001 但只发 10 字节，照样立刻回 413（不等超时）
def test_consumer_next_and_receipts(self):
    # 推 A → 消费令牌 GET /v1/consumer/next → 200 {"batch": {...}}；POST receipts {"batch_id": A, "imported": 2} → 200 imported；
    # 再 next → {"batch": null}
def test_consumer_errors(self):
    # 上传令牌 GET next → 401；receipts 多一个键 / imported 是 True / batch_id 不合法 → 400；
    # 不存在的 batch → 404；体 16385 字节 → 413
def test_every_response_no_store(self):  # 上面各种回应都带 Cache-Control: no-store，Content-Type 是 application/json
def test_500_without_detail(self):  # 把 store.ingest 换成抛 sqlite3.OperationalError("disk I/O error") → 500，体里没有 "disk"
def test_log_has_no_content_or_token(self):  # log=lines.append；推一批后 lines 里有 batch_id，没有 "一段文字"、"张三"、令牌原文
def test_short_body_times_out(self):  # Review Focus 2：REQUEST_TIMEOUT 改成 1；声明 100 字节只发 10 → 处理线程 3 秒内结束，stderr 没有 traceback
def test_garbage_bodies_are_400(self):  # Review Focus 3：b"\xff\xfe"、b"[" * 100000、b"" → 400
def test_auth_header_variants(self):  # Review Focus 5："bearer <t>"、"Bearer  <t>"（两个空格）、"Bearer "、"<t>"、"Basic xxx" → 401
def test_make_server_rejects_non_loopback(self):  # make_server(store, "0.0.0.0", 0) → ValueError（不实际绑端口的写法：先验 host 再构造）
def test_revoke_takes_effect(self):  # 推成功 → revoke_token → 同一令牌再推 401
```

- [ ] **Step 2: 跑测试，确认失败**

Run: `python3 -m unittest tests.test_server -v`
Expected: FAIL，ImportError

- [ ] **Step 3: 实现 `weimporter/server.py`**

- [ ] **Step 4: 跑测试，确认通过**

Run: `python3 -m unittest tests.test_server -v`
Expected: 全部 OK

- [ ] **Step 5: 交给主会话验收、提交**（并行子代理不自己提交）

```bash
git add weimporter/server.py tests/test_server.py
git commit -m "server：收推送、前哨取" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 5: puller（拉取器）

**Files:**
- Create: `weimporter/puller.py`
- Test: `tests/test_puller.py`

**Interfaces:**
- Consumes: `Store.ingest / pull_targets / record_pull`（Task 2、3）。
- Produces：
  - 常量 `LIMIT = 50`、`MAX_RESPONSE = 60_000_000`、`TIMEOUT = 30`。
  - `normalize_url(url: str) -> str`：spec §9.1，返回 `scheme://host[:port]`；不合格 `ValueError(中文)`，`http://` 不合格时的文案要说明原因（明文会让令牌和全部记录被同一网络里的人看到）。
  - `pull_source(store: Store, target: dict, connect: Callable[[str], http.client.HTTPConnection] | None = None, now: int | None = None) -> str | None`：对一个源跑 spec §9.2 的 1–5 步；返回错误文案，`None` 表示没问题；**自己调 `store.record_pull`**。
  - `pull(store: Store, name: str | None = None, connect=None) -> int`：拿文件锁 `store.path.with_name(store.path.name + ".pull.lock")`（`fcntl.flock(LOCK_EX | LOCK_NB)`），拿不到打印「上一次 pull 还没跑完」返回 0；`name` 给了但没有这个源 → 打印「没有这个拉取源：<名字>」返回 1；逐个 `pull_source`，有错返回 1，否则 0。每个源打印一行结果（名字、收下几批、错误），不打印内容。
  - `connect` 默认：按 `scheme` 建 `HTTPConnection(host, port, timeout=TIMEOUT)` 或 `HTTPSConnection(..., context=ssl.create_default_context())`。不跟随重定向（`http.client` 本来就不跟）。

错误文案（照 spec §9.2）：401 → `"令牌不对"`；其余非 200 → `"拉取口回 HTTP <n>"`；网络错误、超时 → `"连不上：<异常类名>"`；回应超过上限 → `"回应太大"`；形状不对 → `"拉取口回的格式不对"`；`next_after` 不前进 → `"拉取口的 next_after 没往前走"`；ack 不是 200 → `"确认失败：HTTP <n>"`；收不下的批 → `"有 N 批收不下：409 ×1、422 ×2"`（按状态码从小到大，用「、」连）。`ingest` 抛异常 → `"本地库出错：<异常类名>"`，已收下的先 ack 再停。

- [ ] **Step 1: 写失败的测试 `tests/test_puller.py`**

测试里写一个假的拉取口：`FakeFeed(pages: list[dict], token: str)` 记下收到的每个请求（方法、路径、查询、体）；它的 `connect(url)` 每次建一个 `socket.socketpair()`，在线程里用一个 `BaseHTTPRequestHandler` 子类处理另一端（`next` 按 `after` 给对应页，`ack` 记下体回 `{"acked": n}`），返回一个 `sock` 已设成这一端的 `http.client.HTTPConnection`。

```python
def test_normalize_url(self):
    ok = {"https://feed.example.org/": "https://feed.example.org", "http://100.101.1.2:8766": "http://100.101.1.2:8766",
          "http://127.0.0.1:8766": ..., "http://192.168.1.5:8766": ..., "http://10.0.0.2": ..., "http://172.20.0.1": ..., "http://localhost:8766": ...}
    bad = ["http://example.org", "http://8.8.8.8:8766", "ftp://x", "https://u:p@x", "https://x/path", "https://x?q=1", "https://x#f", "x"]
def test_two_pages_ack_by_ids(self):
    # 第 1 页 2 批 has_more True next_after 5；第 2 页 1 批 has_more False → 库里 3 批，origin 都是 "pull:mac"；
    # 请求序列：next?after=0&limit=50、ack、next?after=5&limit=50、ack；ack 体是 {"batch_ids": [...]}；返回 None
def test_starts_from_zero_each_run(self):  # 跑两次，第二次第一个请求仍是 after=0
def test_rejected_batches_not_acked(self):
    # Review Focus 附带：一页里 1 批正常、1 批 409、1 个元素根本不是对象（ingest 400）→ ack 只含正常那批；
    # 返回值和 last_error 是 "有 2 批收不下：400 ×1、409 ×1"
def test_401(self):  # 令牌不对 → "令牌不对"，没有发 ack
def test_bad_shapes(self):  # batches 不是列表 / next_after 是字符串 / has_more 缺失 / 体不是 JSON → "拉取口回的格式不对"
def test_next_after_stuck(self):  # has_more True 但 next_after 没变大 → 停下，报对应文案
def test_ingest_crash_acks_then_stops(self):  # 第 2 批 ingest 抛 sqlite3.OperationalError → 第 1 批已 ack，返回 "本地库出错：OperationalError"
def test_pull_lock(self):  # 先手动拿住锁 → pull() 返回 0、什么请求都没发
def test_pull_exit_codes(self):  # 一个源好、一个 401 → 返回 1；record_pull 两个都记了；名字不存在 → 1
```

- [ ] **Step 2: 跑测试，确认失败**

Run: `python3 -m unittest tests.test_puller -v`
Expected: FAIL，ImportError

- [ ] **Step 3: 实现 `weimporter/puller.py`**

IP 判断用 `ipaddress.ip_address(host)`，回环 `is_loopback`，私有网段和 Tailscale 用三个 `ip_network` 加 `100.64.0.0/10` 明确列出（不用 `is_private`，它包含的范围比 spec 宽）。回应用 `resp.read(MAX_RESPONSE + 1)` 读，长度超了就报「回应太大」。

- [ ] **Step 4: 跑测试，确认通过**

Run: `python3 -m unittest tests.test_puller -v`
Expected: 全部 OK

- [ ] **Step 5: 交给主会话验收、提交**

```bash
git add weimporter/puller.py tests/test_puller.py
git commit -m "puller：去发端拉取口 next / ack" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 6: 命令行、部署示例、README

**Files:**
- Create: `weimporter/__main__.py`
- Create: `deploy/nginx-weimporter.conf.example`、`deploy/weimporter.service`、`deploy/weimporter-pull.service`、`deploy/weimporter-pull.timer`
- Modify: `README.md`（整篇改写）
- Test: `tests/test_cli.py`

**Interfaces:**
- Consumes: `Store`（Task 2、3）、`server.make_server / DEFAULT_HOST / DEFAULT_PORT`（Task 4）、`puller.normalize_url / pull`（Task 5）、`weimporter.taipei`。
- Produces：`main(argv: list[str] | None = None) -> int`；`if __name__ == "__main__": sys.exit(main())`。

子命令照 spec §11。`--db` 是顶层参数，默认 `store.DEFAULT_DB`。`ValueError` 打印成一行中文到 stderr、返回 1。`source add` 的令牌：`sys.stdin.isatty()` 时 `getpass("拉取令牌：")`，否则读一行 `sys.stdin.readline().strip()`。`token add` 打印令牌和「请现在复制，之后看不到。」。`serve` 打印「WeImporter 在 http://127.0.0.1:18813 等推送（Ctrl-C 停）」后 `serve_forever()`，Ctrl-C 正常退出返回 0。时间列用 `taipei()`。

部署示例照 spec §12：nginx 只放 `location = /v1/records/batches`（`limit_except POST { deny all; }`、`client_max_body_size 1m`、`proxy_pass http://127.0.0.1:18813`、`limit_req` 示例），注释说明消费口故意不放；systemd 单元 `WorkingDirectory=` 写占位路径 `/opt/WeImporter-qianshao`，`UMask=0077`，serve `Restart=on-failure`；pull 每分钟（`OnCalendar=*-*-* *:*:00`）。**没有 prune 的定时器**：记录默认一直留，`prune` 只手动跑（Ray 12-14 更正）。

README 改写（中文）：这个仓库是什么（保留开头的收发两端表格）、隐私说明（spec §2.1 原文要点：默认一直留，服务器上长期有个人信息，需要时手动 `prune --keep-days N`）、快速开始（发上传令牌 → 起 serve → 在发端「设置 → 目的地 → WeImporter（推）」填 `https://<前哨域名>` 和令牌 → 点「测试」）、给前哨（发消费令牌，指向 `docs/consumer.md`）、拉取（`source add` / `pull`，说明现在没配）、清理和状态、部署（指向 `deploy/`）、测试命令、协议（指向 `docs/protocol.md`，以 WeExporter 那份为准）。

- [ ] **Step 1: 写失败的测试 `tests/test_cli.py`**（用 `contextlib.redirect_stdout/stderr` 抓输出，`--db` 指向临时目录）

```python
def test_token_add_prints_once(self):
    # main(["--db", db, "token", "add", "upload", "--name", "Ray 的 Mac"]) == 0；输出里有一个 43 位令牌；
    # token list 的输出里有名字、没有那个令牌
def test_token_revoke(self):  # revoke 已有 → 0；revoke 没有的 → 1，stderr 有中文
def test_source_add_reads_stdin(self):
    # stdin 换成 io.StringIO("secret-token\n")；source add mac --url http://100.101.1.2:8766 → 0；
    # pull_targets()[0]["token"] == "secret-token"；source list 输出里没有 "secret-token"
def test_source_add_bad_url(self):  # --url http://8.8.8.8 → 1，stderr 说明明文的风险
def test_prune_and_keep_days(self):  # 不带 --keep-days → 非 0（必填）；--keep-days 0 → 非 0；--keep-days 30 → 0，打印清掉几条
def test_status_no_content(self):  # 推一批后 status → 0；输出里有「等前哨取」之类的计数，没有 "一段文字"
def test_pull_without_sources(self):  # pull → 0，提示没有拉取源
```

- [ ] **Step 2: 跑测试，确认失败**

Run: `python3 -m unittest tests.test_cli -v`
Expected: FAIL，ImportError

- [ ] **Step 3: 实现 `weimporter/__main__.py`，写 `deploy/` 下六个文件，改写 `README.md`**

- [ ] **Step 4: 跑全部测试**

Run: `python3 -m unittest discover -s tests -t . -v`
Expected: 全部 OK

- [ ] **Step 5: 冒烟（只用临时库，不开端口）**

Run: `D=$(mktemp -d) && python3 -m weimporter --db $D/w.sqlite3 token add upload --name 冒烟 && python3 -m weimporter --db $D/w.sqlite3 status && stat -f %Lp $D/w.sqlite3`
Expected: 打印一个令牌；status 全是 0；最后一行 `600`

- [ ] **Step 6: 提交**

```bash
git add weimporter/__main__.py deploy README.md tests/test_cli.py
git commit -m "命令行、部署示例、README" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 7: 文档：给前哨的消费接口、协议两边一起改

**Files:**
- Create: `docs/consumer.md`
- Modify: `~/Desktop/Tools/wechat-cli/docs/protocol.md`（WeExporter，**只改这一个文件，不提交**）
- Modify: `docs/protocol.md`、`docs/message-json.md`（本仓库的副本）

**Interfaces:**
- Consumes: spec §6.1、§8、§10。
- Produces: `docs/consumer.md`，Task 6 的 README 链到它。

- [ ] **Step 1: 写 `docs/consumer.md`**

给前哨开发者看的中文说明：在哪（`http://127.0.0.1:18813`，只在回环）、令牌（`python3 -m weimporter token add consumer --name 前哨`，`Authorization: Bearer`）、`GET /v1/consumer/next` 的回应（spec §8.1 的例子，`records` 是 `wechat-message/1` 完整记录，链到 `message-json.md`）、`POST /v1/consumer/receipts`（spec §8.2：体、四种结果、15 分钟重试、进度只往前走）、状态码表（200 / 400 / 401 / 404 / 413 / 500）、推荐的循环（`next` → 处理 → `receipts`，直到 `batch` 为 `null`；处理要按 `source_id` + `id` 幂等）、`curl` 例子各一个、隐私提醒（spec §2.1 第二段：往下游导出仍受前哨导出合约约束）。

- [ ] **Step 2: 改 WeExporter 的 `docs/protocol.md`**（spec §10 第 1–3 条）

1. 第 7 节第一条里「同一个 `batch_id`、同样内容再来，还是 202 加第一次的回执」改成「同一个 `batch_id`、同样内容再来，还是 202，回执的 `batch_id`、`total` 和第一次一样，`imported`、`status` 是现在的进度」；「同样内容」那一条里「这些都回 202（第一次的回执）」同样改成「这些都回 202（这批的回执）」。
2. 第 7 节「回执」一条末尾，「`imported`、`status` 的含义和取值由 WeImporter 的 spec 定」后面补一句：「WeImporter 前哨版：`imported` 是这批里前哨已经确认收下的条数（重复的记录按第一次带来它的那批算），`status` 是 `received`（还没收下）、`pending`（收了一部分）、`imported`（全收了）或 `test`（测试批，没落库）」。
3. 第 0 节表格收端那一行：「（第二期，里面有这份协议的副本，以本仓库这份为准）」改成「（里面有这份协议的副本，以本仓库这份为准；前哨从它只听回环的消费口取，见那边的 `docs/consumer.md`）」。

Run: `cd ~/Desktop/Tools/wechat-cli && git diff --stat`
Expected: 只有 `docs/protocol.md` 一个文件变了（别的会话的改动不算，不要碰）

- [ ] **Step 3: 同步本仓库的副本**

把改好的 WeExporter `docs/protocol.md` 整篇复制过来，头上保留副本注，提交号先写 `（WeExporter 提交待定）`；`docs/message-json.md` 的副本注里的提交号同样写待定。等 Ray 同意提交 WeExporter 那边之后，主会话把两处换成真实的提交号。

Run: `diff <(tail -n +3 docs/protocol.md) ~/Desktop/Tools/wechat-cli/docs/protocol.md && diff <(tail -n +3 docs/message-json.md) ~/Desktop/Tools/wechat-cli/docs/message-json.md && echo same`
Expected: `same`

- [ ] **Step 4: 交给主会话验收、提交（只提交本仓库）**

```bash
git add docs/consumer.md docs/protocol.md docs/message-json.md
git commit -m "给前哨的消费接口说明；协议副本同步" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

## 收尾

- [ ] 全量测试：`python3 -m unittest discover -s tests -t . -v`，全部 OK。
- [ ] 一次整体评审（新开一个评审子代理，读 spec 和整个分支的 diff）：对照 spec 逐节查、查 Review Focus 五条、查有没有任何地方会把记录内容或令牌写进日志或输出。
- [ ] 问 Ray：WeExporter 的 `docs/protocol.md` 能不能提交；同意后提交，并把本仓库两份副本注里的提交号补上、提交。
- [ ] 不推送；推送、前哨那头的消费端、真服务器部署都等 Ray 定。
