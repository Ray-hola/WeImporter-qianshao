# WeImporter（前哨版）：收推送、拉取、交给前哨 — 设计

日期：2026-12-14 · 状态：待 Ray 审阅

## 1. 背景

收发两个仓库：发端 WeExporter（`Ray-hola/WeExporter`，本地文件夹 `wechat-cli`）读本机微信，把记录装进信封放进发件流，推给接收端，或开拉取口让接收端来取；收端就是本仓库 WeImporter（前哨版），**只管接收**，去重落库，交给前哨（`laurenpan1997/qianshao-intelligence-radar`）。

两端之间的合约是 `docs/protocol.md`（WeExporter 那份为准，本仓库是副本）和 `docs/message-json.md`。本设计落实协议第 7 节「第二期 WeImporter 要实现的」，并定下协议里留给 WeImporter 的几件事：存什么、回执里 `imported` / `status` 的含义、前哨怎么取。

前哨 PR #6（`feat/wechat-link-upload-gateway`，未合并、未部署）做了一个公众号链接网关：上传令牌和消费令牌分开、批次 id 按内容算（重发 202、冲突 409）、回执 `{batch_id, total, imported, status}`、前哨用 `next` / `receipts` 取。本设计照这个样子做「完整记录」版。

## 2. Ray 定的（2026-12-14）

| 问题 | 定的 |
|---|---|
| 存什么、前哨取什么 | **全存全给**：服务器上原样存完整记录（含群聊发送者和正文），前哨能取完整记录 |
| 部署形态 | **独立进程**：本仓库自己一个进程、自己的 SQLite，只听 `127.0.0.1:18813`，HTTPS 反代在前面；和 PR #6 网关（18812）并排 |
| 令牌 | **命令行发，每台设备一把**：库里只存 sha256，可单独吊销 |
| 前哨怎么取 | **照 PR #6 按批取**：`next` 一次一批（只含这批第一次带来的记录），`receipts` 回报收下几条，没收全 15 分钟后再给 |
| 推还是拉 | **都推**；拉取器按合约做全、有测试，现在不登记真实的拉取源 |
| 保留多久 | **一直留，不自动删**（Ray 12-14 更正：别删正文）；保留一个手动的 `prune --keep-days N`，哪天想清了由人手动跑，不配定时器 |
| 进程怎么分 | **`serve` + 定时命令**：`serve` 只管 HTTP；`pull` 是一次性命令，由 systemd timer / cron 定时跑（`prune` 也是一次性命令，但只手动跑） |

### 2.1 全存全给的代价和防护

服务器上会**长期**有群聊发送者、正文这些个人信息（默认不删）。防护：库目录 700、库文件 600；日志和命令输出从不出现记录内容；运行数据在 `runtime/`，不进 git（`.gitignore` 已有）；消费口只在回环上，不经反代对外；推送只走 HTTPS；需要时可手动 `prune` 清掉前哨已收下的旧正文。

前哨拿到完整记录后，往下游导出时仍受它自己的导出合约约束（`config/downstream_export_contract.v1.json` 的 `forbidden_payloads: raw_observation_payload`）；仓库若要公开，按前哨 SECURITY.md 先做个人信息专项审核。这两条写进 README。

## 3. 目标和不做的

目标：

1. 收推送：`POST /v1/records/batches`，照协议第 4、7 节幂等收批次。
2. 主动拉：对登记的发端拉取口跑协议第 5 节的 `next` / `ack`。
3. 推和拉调同一个「幂等收批次」`ingest`。
4. 给前哨：`GET /v1/consumer/next`、`POST /v1/consumer/receipts`。
5. 令牌、拉取源、手动清理、状态的命令行。
6. 协议里发现的出入，WeExporter 那份和本仓库副本一起改（第 10 节）。

不做：前哨那头的消费端（前哨仓库另提 PR）；接管 PR #6 的链接网关；媒体文件；给发端查回执的接口；限流（交给反代）；真服务器部署（只给示例配置）。

## 4. 结构

```
WeImporter-qianshao/
  weimporter/
    __init__.py
    envelope.py   验信封、复算 batch_id；纯函数，不碰库、不碰网络
    store.py      SQLite：建表、ingest、前哨的 next / receipt、回执、令牌、拉取源、清理、状态计数
    server.py     HTTP（标准库 ThreadingHTTPServer）：收推送 + 前哨取
    puller.py     拉取器：对登记的发端跑 next → ingest → ack
    __main__.py   命令行：serve | pull | prune | token … | source … | status
  tests/          unittest；HTTP 处理用 socketpair 测
  deploy/         nginx 反代示例；systemd 的 serve 服务、pull 定时器示例
  docs/consumer.md  给前哨的消费接口说明（前哨照它写消费端）
```

- Python 3.10 以上，只用标准库。
- 依赖方向：`envelope` ← `store` ← `server` / `puller` ← `__main__`。`server` 和 `puller` 互不依赖。
- 库默认在 `<仓库>/runtime/weimporter.sqlite3`，所有命令都能用 `--db PATH` 改。建库时目录 700、文件 600，WAL 模式，`busy_timeout` 5 秒。
- 每个公开函数自己开连接、自己提交（同 PR #6 的 `Inbox`），服务端多线程各用各的连接。

### 4.1 接口一览

| 方法 | 路径 | 令牌 | 对外 |
|---|---|---|---|
| `POST` | `/v1/records/batches` | 上传令牌 | **经 HTTPS 反代对外**（只开这一个） |
| `GET` | `/v1/consumer/next` | 消费令牌 | 只在回环：前哨和 WeImporter 在同一台服务器，直接连 `127.0.0.1:18813` |
| `POST` | `/v1/consumer/receipts` | 消费令牌 | 只在回环 |

- 按「方法 + 路径」匹配，路径只看问号前的部分；对不上的一律 404。GET、POST 以外的方法 501（标准库的错误页）。
- 发端的基地址可以带路径前缀（`https://主机/前缀`），这时反代负责去掉前缀再转给 18813。

## 5. 存储

```sql
CREATE TABLE batches (
  batch_id    TEXT PRIMARY KEY,
  source_id   TEXT NOT NULL,
  schema      TEXT NOT NULL,
  kind        TEXT NOT NULL,
  grp         TEXT NOT NULL,              -- 信封里的监控组 {"id","name"}，JSON
  seq         INTEGER NOT NULL,
  total       INTEGER NOT NULL,           -- 这批的记录条数
  origin      TEXT NOT NULL,              -- 上传令牌名，或 "pull:<拉取源名>"
  received_at INTEGER NOT NULL,
  owned       INTEGER NOT NULL,           -- 这批第一次带来的记录条数（交给前哨的就是这些）
  confirmed   INTEGER NOT NULL DEFAULT 0, -- 前哨回报收下的条数（只增不减）
  retry_at    INTEGER NOT NULL DEFAULT 0, -- 前哨下次能取到它的时间
  done_at     INTEGER,                    -- 前哨全收了（owned 为 0 的批建好就是 done）
  attempts    INTEGER NOT NULL DEFAULT 0, -- 前哨回报没收全的次数（12-25 加）
  given_up    TEXT,                       -- 放弃的原因：'attempts' | 'bad_body'；NULL 是没放弃（12-25 加）
  given_up_at INTEGER                     -- 放弃的时间（12-25 加）
);
CREATE INDEX batches_todo ON batches (done_at, retry_at);

CREATE TABLE records (
  source_id    TEXT NOT NULL,
  record_id    TEXT NOT NULL,
  owner_batch  TEXT NOT NULL,             -- 第一次带来它的那批
  timestamp    INTEGER NOT NULL,
  body         TEXT,                      -- 完整记录 JSON；清理后为 NULL
  delivered_at INTEGER,                   -- 前哨收下的时间
  PRIMARY KEY (source_id, record_id)
);
CREATE INDEX records_owner ON records (owner_batch);
CREATE INDEX records_delivered ON records (delivered_at) WHERE body IS NOT NULL;

CREATE TABLE batch_records (              -- 每批有哪些记录，重复的也记，算回执用
  batch_id  TEXT NOT NULL,
  record_id TEXT NOT NULL,
  PRIMARY KEY (batch_id, record_id)
);

CREATE TABLE tokens (
  name       TEXT PRIMARY KEY,
  kind       TEXT NOT NULL CHECK (kind IN ('upload', 'consumer')),
  sha256     TEXT NOT NULL UNIQUE,
  created_at INTEGER NOT NULL,
  revoked_at INTEGER
);

CREATE TABLE sources (                    -- 拉取源
  name        TEXT PRIMARY KEY,
  url         TEXT NOT NULL,              -- 规范化后的 scheme://host[:port]
  token       TEXT NOT NULL,              -- 要拿去请求，存原文；库本身 600
  last_run_at INTEGER,
  last_ok_at  INTEGER,
  last_error  TEXT
);
```

- 时间一律 Unix 秒。给人看的时间（命令输出、日志）用台北时间（+08:00）。
- 记录 `body` 是收到的记录对象原样序列化（`ensure_ascii=False`、紧凑分隔符），不删字段。
- 一批的 `source_id` 只有一个，所以 `batch_records` 不存 `source_id`，要和 `records` 对上时经 `batches.source_id` 连。
- 同一批重发（不同的 `seq` / `kind` / `group` / `origin`）时，批次行以第一次为准，不改；记录也以第一次为准，不覆盖。
- `attempts`、`given_up`、`given_up_at` 是 12-25 加的：旧库在 `Store` 打开时用 `ALTER TABLE` 补上（拿着写锁、只补缺的列），已有的批从 0 次算起。

## 6. 幂等收批次 `ingest(envelope, origin) -> (status, body)`

推的接收口和拉取器都调它。按顺序：

1. **schema**：信封不是 JSON 对象 → 400；信封的 `schema` 缺失或不是字符串 → 400；不是 `wechat-message/1` → **422**（发端立即搁置、不重试；以后有 `/2` 时也是这里先拦）。
2. **格式**（错了都是 **400**）：
   - `batch_id`：64 位小写十六进制字符串。
   - `seq`：整数（不收布尔），0 到 2^63-1。
   - `source_id`：1–128 个字符，只含 `A-Za-z0-9._-`。
   - `kind`：1–32 个字符的字符串（`live`、`backfill`、`manual`、`test` 以外的也收，原样存）。
   - `group`：对象，`id`、`name` 都是字符串。
   - `records`：列表，1–100 条。每条是对象：`id` 是 1–256 个字符的字符串；`timestamp` 是整数（不收布尔）；`chat` 是对象、`chat.id` 是字符串；`schema` 是字符串。
   - 同一批里记录 `id` 不能重复。
   - 信封里多出来的键不管（向前兼容）。
3. 任何一条记录的 `schema` 和信封的不一样 → **422**。
4. **复算 `batch_id`**：照协议 3.1，用 `(schema, source_id, 排好序的 ids)` 算，和信封的不一样 → **409** `{"error": "batch_id 和内容对不上"}`。`batch_id` 本身就是 `(schema, source_id, ids)` 的哈希，所以「同一个 batch_id、内容不一样」只可能是这种情况，不用和库里比。
5. **测试批**：`kind == "test"` → **202** `{"batch_id", "total", "imported": 0, "status": "test"}`，什么都不写进库，也不交给前哨。
6. **落库**（一个 `BEGIN IMMEDIATE` 事务）：
   - 这个 `batch_id` 已经有了 → **202** + 这批现在的回执（第 6.1 节）。
   - 没有 → 写 `batches`；逐条 `INSERT OR IGNORE` 进 `records`（`owner_batch` 是这批）、写 `batch_records`；`owned` = 真正新插进去的条数；`owned == 0` 时 `done_at = received_at`（全是重复的，不用交给前哨）。→ **202** + 回执。

### 6.1 回执（给发端）

`{"batch_id", "total", "imported", "status"}`：

- `total`：这批的记录条数（发端核对它等于 `records` 的条数）。
- `imported`：这批记录里**前哨已经确认收下**的条数，也就是这批的记录在 `records` 里 `delivered_at` 不为空的条数。重复的记录算在第一次带来它的那批上：那批被前哨收全了，这条也算收下了。
- `status`：`imported == 0` 是 `received`，`0 < imported < total` 是 `pending`，`imported == total` 是 `imported`；测试批是 `test`。
- 刚推上来一般是 `received`、`imported` 为 0；重发时 `batch_id`、`total` 和第一次一样，`imported`、`status` 是当前进度。

## 7. HTTP（`server.py`）

- `ThreadingHTTPServer`（`daemon_threads`），每个连接 `settimeout(30)`，HTTP/1.0（回完就关）。
- 启动时 host 只能是 `127.0.0.1`、`::1`、`localhost`，否则拒绝启动。
- 检查顺序：**路径 → 令牌 → `Content-Length` → 体**。
- 令牌：`Authorization: Bearer <令牌>`，算 sha256 去 `tokens` 查，种类要和路径对上（推送要 `upload`、前哨要 `consumer`）且没吊销。每个请求都查库，吊销马上生效。不对一律 **401** `{"error": "令牌不对"}`，带 `WWW-Authenticate: Bearer`；不区分没带、不对、吊销、种类不对。
- POST 的 `Content-Length` 没带或不是十进制数字 → 400；推送超过 1,000,000 字节、前哨回执超过 16 KB → **413**：不解析体，**先回 413，再读掉并丢弃**声明的体（最多 2,000,000 字节，受单次 30 秒超时约束）**再关连接**。不读就关会触发 TCP RST，对方（发端或 nginx）可能收不到 413，把本该立即搁置的批当网络错误重试。**同样适用于 POST 请求上提前回的 401 和 404**（令牌不对、路径不对时体还没读）：先回应，再排空声明的体（同一上限），再关；排空有总时限（30 秒），不只是单次读的超时。`Content-Length` 没带或不是数字时没法排空，直接回 400 关掉。
- 每个回应都是 JSON（501 除外）、UTF-8，带 `Cache-Control: no-store`；错误体是 `{"error": "<中文说明>"}`。
- 处理时出了没料到的错（比如库写不进去）→ **500** `{"error": "服务出了点意外，请重试。"}`，不带细节；发端对 5xx 退避重试。
- 日志：每个请求一行写到 stderr，内容是台北时间、方法、路径、状态码、令牌名、`batch_id`、条数。**从不写记录内容和令牌。**

### 7.1 推送的状态码汇总

| 情况 | 回应 |
|---|---|
| 路径或方法对不上 | 404 |
| 令牌不对 | 401 |
| `Content-Length` 没带或不是数字、体不是 JSON 对象、格式不对 | 400 |
| 体超过 1,000,000 字节 | 413 |
| schema 不认识 | 422 |
| `batch_id` 复算不出来 | 409 |
| 收下、重发、测试批 | 202 + 回执 |
| 内部错误 | 500 |

## 8. 给前哨（`docs/consumer.md` 写成给前哨的说明）

照 PR #6：一次一批，前哨处理完回报收下几条。

### 8.1 `GET /v1/consumer/next`

挑一批：`done_at IS NULL AND given_up IS NULL AND owned > 0 AND retry_at <= now`，按收到的先后（rowid）取最早一批。

挑中的批先拼好回应、试着序列化一遍 `{"batch": …}`：正文解不开、或者转不成 JSON（比如嵌套太深，回应时再包一层就超出递归深度），就记 `given_up = 'bad_body'`，接着挑下一批（12-25 加；不然它排在最前面，`next` 会一直 500，后面的批全堵住）。

```json
{"batch": {"batch_id": "…", "source_id": "wechat-05ff5a4fa2a2", "schema": "wechat-message/1",
           "kind": "live", "group": {"id": "8f7a0b44", "name": "情报"}, "seq": 1234,
           "received_at": 1797133400, "total": 2, "records": [完整记录…]}}
```

- `records` 只放这批第一次带来的记录（`owner_batch` 是这批的），按 `timestamp`、`id` 排；`total` 就是给的条数。前哨不会从两批里拿到同一条。
- 没有可取的回 `{"batch": null}`。
- 没回报之前，每次 `next` 都还给这一批（只有前哨一个消费端；12-25 起 `token add consumer` 在已有一把没吊销的消费令牌时拒绝）。`next` 只读，不计次数。

### 8.2 `POST /v1/consumer/receipts`

体恰好是 `{"batch_id": "<64 位十六进制>", "imported": k}`，`k` 是整数（不收布尔），`0 ≤ k ≤ total`（这里的 `total` 是 `owned`）；别的都回 400。`batch_id` 没有回 404 `{"error": "没有这一批"}`。

- `k == total`：`done_at = now`，这批带来的记录全部记上 `delivered_at = now`。
- `k < total`：`confirmed = max(confirmed, k)`，`retry_at = now + 900`（15 分钟后再给）。回报前的 `retry_at <= now`（这批已经到了能再给的时候）才 `attempts += 1`，所以 15 分钟内重发同一个回报不多算；`attempts` 满 96（`MAX_ATTEMPTS`，第一次之后约一天）就记 `given_up = 'attempts'`、`given_up_at = now`，不再给（12-25 加）。
- 已经放弃的批再回报：`k == total` 照样算收全（并清掉 `given_up`）；`k < total` 只记 `confirmed`，不排重给、不计次数。
- 已经收全的批再回报：不变，照样回当前状态。进度只往前走。
- 返回 `{"batch_id", "total", "imported", "status"}`：`total = owned`；`imported` 收全了是 `owned`，否则是 `confirmed`；`status` 按第 6.1 节同样的规则从 `imported` 和 `total` 推出来。

### 8.3 前哨那头（不在本仓库）

前哨照 PR #6 的 `consume_next` 写一个消费端：循环 `next` → 处理记录（比如抽出 `links` 里 `kind == "article"` 的交给现成的公众号导入器）→ `receipts`，直到 `batch` 为空；定时跑。消费令牌用 `token add consumer --name 前哨` 发。这是前哨仓库的后续 PR。

## 9. 拉取器（`puller.py`）

### 9.1 拉取源

- `source add <名字> --url <地址>`：令牌从标准输入读（终端里用 `getpass` 不回显），不进命令行参数。名字 1–64 个字符。
- 地址规范化成 `scheme://host[:port]`：不收账号密码、路径（`/` 除外）、参数、锚点。`https://` 什么主机都行；`http://` 只给回环（`127.0.0.0/8`、`::1`、`localhost`）、私有网段（`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`）和 Tailscale（`100.64.0.0/10`），和发端拉取口允许的地址一致。别的地址用 `http://` 报错，说明原因：明文会让令牌和全部记录被同一网络里的人看到。
- `source list`：名字、地址、上次跑、上次成功、上次的错（不显示令牌）；`source remove <名字>`。

### 9.2 `pull [--source 名字]`

对每个拉取源（或指定的那个）：

1. `after = 0`。**每次都从 0 开始**：发端只给没确认的批，从 0 开始不会漏，发端发件流重建了也不怕。
2. `GET <url>/v1/feed/next?after=<after>&limit=50`，带 `Authorization: Bearer <令牌>`。回应要是 200、JSON 对象，`batches` 是列表、`next_after` 是整数、`has_more` 是布尔，否则算这个源出错。
3. 每个信封 `ingest(信封, "pull:<名字>")`。回 202 的记下 `batch_id`；回 400 / 409 / 422 的**不确认**：它们留在发端，下次还会取到；按状态码计数，写进这个源的 `last_error`（比如「有 3 批收不下：409 ×1、422 ×2」）。
4. 有收下的批就 `POST <url>/v1/feed/ack`，体是 `{"batch_ids": [...]}`；回应要是 200。
5. `after = next_after`；`has_more` 为真就回到第 2 步。`has_more` 为真但 `next_after` 没变大，就停下并记错，防止死循环。

出错：

- 401 → `last_error = "令牌不对"`，跳过这个源。
- 网络错误、超时、5xx、回应格式不对、`ingest` 自己出错（库写不进去）→ 记下原因，这个源这次停下（已收下的照样 ack，没收下的不 ack），下次定时再试。
- 单次读写超时 30 秒；回应最多读 60,000,000 字节（50 批 × 1 MB 再留点余量），再大算出错。
- 不跟随重定向。`https://` 照常验证书。
- 用文件锁（`<库>.pull.lock`，`fcntl.flock` 非阻塞）防止两次 `pull` 重叠：拿不到锁就打印「上一次 pull 还没跑完」退出 0。
- 退出码：所有源都没出错是 0，有任何一个源出错是 1（systemd 里看得到）。

测试注入：`puller` 接受一个「给 URL 开连接」的函数，默认用 `http.client.HTTPConnection` / `HTTPSConnection`；测试时换成接在 socketpair 一端的连接，另一端由测试里的假拉取口处理。

## 10. 协议要改的（WeExporter 的 `docs/protocol.md` 为准，本仓库副本一起改）

1. 第 7 节「同一个 `batch_id`、同样内容再来，还是 202 加第一次的回执」→「还是 202，回执的 `batch_id`、`total` 和第一次一样，`imported`、`status` 是现在的进度」。发端只核对 `batch_id` 和 `total`，代码不用改。
2. 第 7 节「回执」一条补上 WeImporter 前哨版的定义：`imported` = 这批里前哨已经确认收下的条数（重复的记录按第一次带来它的那批算），`status` ∈ `received` / `pending` / `imported` / `test`；详见 WeImporter 的 spec。
3. 第 0 节表格里收端那一行：写明 WeImporter 已有代码，前哨从它的回环消费口取。
4. 本仓库的副本头注改到新的 WeExporter 提交号；`message-json.md` 的副本同步到同一提交号（内容不变）。

改 WeExporter 那份只动 `docs/protocol.md`，不碰发端代码；提交要 Ray 点头。

## 11. 命令行

```
python3 -m weimporter [--db PATH] serve [--host 127.0.0.1] [--port 18813]
python3 -m weimporter [--db PATH] token add {upload|consumer} --name 名字
python3 -m weimporter [--db PATH] token list
python3 -m weimporter [--db PATH] token revoke 名字
python3 -m weimporter [--db PATH] source add 名字 --url 地址
python3 -m weimporter [--db PATH] source list
python3 -m weimporter [--db PATH] source remove 名字
python3 -m weimporter [--db PATH] pull [--source 名字]
python3 -m weimporter [--db PATH] prune --keep-days N
python3 -m weimporter [--db PATH] batch list
python3 -m weimporter [--db PATH] batch requeue BATCH_ID
python3 -m weimporter [--db PATH] status
```

- `token add`：名字 1–64 个字符；令牌是 `secrets.token_urlsafe(32)`（43 个 URL 安全字符），**只打印这一次**，提示「请现在复制，之后看不到」；库里存 sha256 十六进制。名字已有就报错。`consumer` 已有一把没吊销的就报错，叫人先吊销旧的（12-25 加；消费进度只有一份）。
- `token list`：名字、种类、建立时间、吊销时间（不显示令牌和哈希）。`token revoke`：设 `revoked_at`，马上生效。
- `prune`：**只手动跑，不配定时器**。`body` 不为空、`delivered_at` 早于 `now - keep_days × 86400` 的记录，以及 `given_up_at` 早于同一时间的批带来的记录（12-25 加），`body` 置空。`--keep-days` 必填（没有默认值），至少 1。批次、`batch_records`、记录 id 一直留着，所以发端重发、重新回填都不会再交给前哨一次。打印清掉几条。
- `status`：批次总数、等前哨取的批数和条数（不含放弃了的）、放弃了的批数和条数（其中正文坏了的批数）、还存着正文的条数、已交给前哨的条数；每把上传令牌最近一次推送的时间；每个拉取源最近一次的结果。只有计数和时间，没有内容。
- `batch list`：放弃了的批（`batch_id`、收到和放弃的时间、原因、没收全几次、收下/共几条、正文还在不在）。`batch requeue`：放弃了的批重新排队（`attempts` 归零、`retry_at = 0`）；没放弃、或正文已被 `prune` 清掉的报错（12-25 加）。
- 输出和报错都是中文；给人看的时间用台北时间。

## 12. 部署示例（`deploy/`，不碰真服务器）

- `nginx-weimporter.conf.example`：`location = /v1/records/batches`，只放行 POST，`client_max_body_size 1m`（比 1,000,000 字节略大，让 WeImporter 自己回 413），`proxy_pass http://127.0.0.1:18813`，并附限流示例；消费口不出现在反代里。
- `weimporter.service`：`python3 -m weimporter serve`，`Restart=on-failure`，`UMask=0077`。
- `weimporter-pull.service` + `.timer`（每分钟，没有拉取源时可以不启用）。没有清理定时器（记录默认一直留，`prune` 只手动跑）。
- README 改写：怎么起服务、发令牌、在发端「设置 → 目的地 → WeImporter（推）」填 `https://<前哨域名>` 和上传令牌、前哨怎么取（指向 `docs/consumer.md`）、隐私说明（第 2.1 节，写明默认一直留、`prune` 怎么手动跑）。

## 13. 测试（unittest，`python3 -m unittest discover -s tests`）

- **envelope**：复算协议 3.1 的例子，得到 `b0b4b172…d68da2`；每条格式规则都有一个 400 用例；schema 不认识 422；记录 schema 不一致 422；复算不出来 409。
- **store**：
  - 同一批推两次：库里一行，回执一样。
  - 不同 `seq` / `kind` / `group` 重发：202，批次行不变。
  - 测试批不落库。
  - 两批共享记录：`owned` 对、全是重复的批建好就 done。
  - 前哨 `next` 的顺序、只给 owned 记录、按 `timestamp` 排、`retry_at` 15 分钟、收全后不再给。
  - 回执 `imported` / `status`：在共享记录的那批被收全后跟着变。
  - `prune` 只清收下超过天数的、清完重发不再交给前哨。
  - 令牌：建、查、吊销、种类。
- **server**（socketpair）：第 7.1 节表里每一行；前哨两个接口的 200 / 400 / 404 / 413；令牌种类对不上 401；413 立即回出（不等读完体），之后排空再关；每个回应带 `no-store`；500 不带细节。
- **puller**（socketpair 上的假拉取口）：
  - 多页翻页。
  - 只 ack 收下的批，ack 体是 `batch_ids`。
  - 收不下的批记进 `last_error`、不 ack。
  - 401 记「令牌不对」。
  - 回应格式不对算出错。
  - `next_after` 不前进时停下。
  - 文件锁。
  - 地址规范化：`http://` 只给回环、私有网段、Tailscale。
- **命令行**：`token add` 只打印一次令牌、库里是哈希；`source add` 从标准输入读令牌；`status` 输出里没有记录内容。

## 14. 出错和边界

- 同一批被两台设备同时推：`BEGIN IMMEDIATE` 串行，后到的看到已有，回 202 和同一份回执。
- 同一条记录同时出现在两批里、并发到达：串行事务里先到的那批拥有它，后到的那批 `owned` 不算它。
- 记录已被清理（`body` 为空）又在新批里出现：算重复，不重存，不再交给前哨。
- 一条记录自己就超过 1,000,000 字节：发端单独成一批发，这里回 413，发端搁置这一批（协议第 2 节）。
- 前哨一直不来取：批次和记录一直留着，`status` 里看得到积压。
