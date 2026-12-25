# 给前哨的消费接口

这份说明写给**前哨这头的开发者**：照它写一个消费端，从 WeImporter 取发端推来的微信记录。

WeImporter 把收到的批次去重落库，前哨按批取走，取完回报「收下几条」。只有两个接口，都只在回环上：

| 方法 | 路径 | 干什么 |
|---|---|---|
| `GET` | `/v1/consumer/next` | 取下一批（一次一批） |
| `POST` | `/v1/consumer/receipts` | 回报这批收下几条 |

做法照前哨 PR #6（链接网关）的 `next` / `receipts`，区别是这里给的是**完整记录**（`wechat-message/1`），不只是链接。

## 1. 在哪、怎么认证

- **地址**：`http://127.0.0.1:18813`。只听回环，**不经 HTTPS 反代对外**，所以前哨要和 WeImporter 在同一台服务器上。
- **令牌**：在 WeImporter 所在的机器上发一把消费令牌：

  ```bash
  python3 -m weimporter token add consumer --name 前哨
  ```

  令牌**只打印这一次**，请现在复制；库里只存它的 sha256。
- **消费令牌同时只能有一把没吊销的。** 消费进度全局只有一份，第二把令牌会和前哨抢同一批，所以已经有一把没吊销的消费令牌时，`token add consumer` 会拒绝，并提示先吊销旧的。
  丢了令牌、要换一把：**先吊销旧的，再发新的**，然后把新令牌换到前哨那边。名字不能重（旧的吊销了也不行），所以要换个名字：

  ```bash
  python3 -m weimporter token revoke 前哨
  python3 -m weimporter token add consumer --name 前哨-2
  ```

  吊销马上生效。从吊销到前哨换上新令牌之间，前哨的请求会得到 401。
- **请求头**：每个请求带 `Authorization: Bearer <消费令牌>`。
- 上传令牌（发端推送用的）**不能**用在这里，会得到 401；反过来也一样。上传令牌不限数量。
- **只有前哨一个消费端**：没回报之前，`next` 每次都还你同一批。
- 每个回应都是 JSON（UTF-8），带 `Cache-Control: no-store`；每个连接回完就关（HTTP/1.0）。服务端单次读写超时 30 秒。

## 2. 取一批：`GET /v1/consumer/next`

不带参数、不带体。回应 200：

```json
{
  "batch": {
    "batch_id": "b0b4b172b8727c4a5b11f00fc267b723ce15278bc2c3be37de4ca69da2d68da2",
    "source_id": "wechat-05ff5a4fa2a2",
    "schema": "wechat-message/1",
    "kind": "live",
    "group": {"id": "8f7a0b44", "name": "情报"},
    "seq": 1234,
    "received_at": 1797133400,
    "total": 2,
    "records": [
      {
        "schema": "wechat-message/1",
        "id": "10000001@chatroom:1024",
        "server_id": "6372915648203716412",
        "chat": {"id": "10000001@chatroom", "name": "群名", "kind": "group"},
        "sender": {"id": "wxid_abc", "name": "张三"},
        "time": "2026-12-13T11:41:03+08:00",
        "timestamp": 1797133263,
        "type": "text",
        "text": "一段文字",
        "links": [],
        "wechat_type": 1,
        "wechat_subtype": 0,
        "group": {"id": "10000001@chatroom:1024", "index": 0}
      },
      {
        "schema": "wechat-message/1",
        "id": "10000001@chatroom:2048",
        "server_id": "6372915648203716999",
        "chat": {"id": "10000001@chatroom", "name": "群名", "kind": "group"},
        "sender": {"id": "wxid_abc", "name": "张三"},
        "time": "2026-12-13T11:42:03+08:00",
        "timestamp": 1797133323,
        "type": "link",
        "text": "[链接] 标题（来源）\nhttps://mp.weixin.qq.com/s/AAAaaa111\n摘要",
        "links": [{"url": "https://mp.weixin.qq.com/s/AAAaaa111", "kind": "article", "from": "card", "title": "标题"}],
        "wechat_type": 49,
        "wechat_subtype": 5,
        "link": {"title": "标题", "description": "摘要", "url": "https://mp.weixin.qq.com/s/AAAaaa111", "source": "公众号名"},
        "group": {"id": "10000001@chatroom:1024", "index": 1}
      }
    ]
  }
}
```

没有可取的批时回 `{"batch": null}`。

| 字段 | 说明 |
|---|---|
| `batch_id` | 这批的 id，回报时原样带回。算法见 [protocol.md](protocol.md) 第 3.1 节 |
| `source_id` | 哪个来源（哪个微信账号），形如 `wechat-05ff5a4fa2a2` |
| `schema` | 记录格式，目前 `wechat-message/1` |
| `kind` | 这批怎么来的：`live`、`backfill`、`manual` 等，原样给；测试批（`test`）不会出现在这里 |
| `group` | **监控组** `{"id", "name"}`，和记录里的 `group`（同一个人连着发的几条的分组）不是一回事 |
| `seq` | 发端发件流里的序号，不保证连续，**别靠它排序或查漏** |
| `received_at` | WeImporter 收到这批的时间，Unix 秒 |
| `total` | 这次给你的记录条数，等于 `records` 的长度 |
| `records` | 完整记录，每条是 `wechat-message/1`，字段见 [message-json.md](message-json.md)（含群聊发送者和正文，原样存、原样给） |

几条规则：

- `records` 只放**这批第一次带来的记录**：同一条记录之前已在别的批里给过你的，这批里不再给。所以 `total` 可能比发端发的那批条数少，前哨也不会从两批里拿到同一条。
- `records` 按 `timestamp`、`id` 排好；批和批之间按 WeImporter 收到的先后给（最早的先给），**不按记录时间**。不要依赖到达顺序。
- 时间以 `timestamp`（Unix 秒）为准，`time` 是给人看的台北时间（`+08:00`），别拿它比较或排序。
- **没回报之前，每次 `next` 都还你这一批。**
- 回报「没收全」的批，**15 分钟后**再给，**整批再给**（不是只给没收的那几条）。
- **同一批回报「没收全」满 96 次（第一次之后约一天），WeImporter 就放弃它，不再给。** 比如里面有一篇文章被删了、永远抓不到：不放弃的话，每天要白抓 96 次。15 分钟内把同一个回报重发不多算次数。放弃了的批在 WeImporter 的 `status` 和 `batch list` 里看得到，管理员可以用 `batch requeue <batch_id>` 让它重新排队（次数归零）。
- **正文坏了的批也不会给你**：存着的正文解不开、或者整批转不成 JSON（比如嵌套太深）时，`next` 跳过它、记成放弃，接着给下一批，不会一直回 500 把后面的批堵住。

## 3. 回报：`POST /v1/consumer/receipts`

体恰好是这两个键，带 `Content-Type: application/json` 和数字的 `Content-Length`：

```json
{"batch_id": "b0b4b172b8727c4a5b11f00fc267b723ce15278bc2c3be37de4ca69da2d68da2", "imported": 2}
```

- `batch_id`：`next` 给你的那个 `batch_id`（64 位十六进制）。
- `imported`：这批你**已经收下几条**，整数（布尔不行），`0 ≤ imported ≤ total`。这里的 `total` 就是 `next` 给你的 `total`。
- 多一个键、少一个键都是 400。体最大 16384 字节。

回应 200：

```json
{"batch_id": "b0b4b172b8727c4a5b11f00fc267b723ce15278bc2c3be37de4ca69da2d68da2", "total": 2, "imported": 2, "status": "imported"}
```

`total` 是 `next` 给你的条数；`status` 由 `imported` 和 `total` 推出来：`imported` 为 0 是 `received`，大于 0 小于 `total` 是 `pending`，等于 `total` 是 `imported`。

回报有四种结果：

| 你回报 | 结果 | 回应里的 `status` |
|---|---|---|
| `imported == total`（全收了） | 这批完成，里面的记录都记作已收下，以后不再给 | `imported` |
| `0 < imported < total`（收了一部分） | 记下进度，**15 分钟后**整批再给；这是第 96 次没收全的话就放弃，不再给 | `pending` |
| `imported == 0`（一条没收） | 进度不变，**15 分钟后**整批再给；这是第 96 次没收全的话就放弃，不再给 | `received`（之前回报过更大的数时仍是 `pending`） |
| 已经收全的批又来回报 | 什么都不变，回当前状态 | `imported` |
| 已经放弃的批又来回报 | 收全了照样算完成；没收全只记进度，不再给 | 照上面的规则 |

进度**只往前走**：先报 3、再报 1，记下的还是 3；回报重复发也无害（可以放心重试）。

## 4. 状态码

两个接口都先看路径、再看令牌、再看 `Content-Length` 和体。错误体都是 `{"error": "<中文说明>"}`。

| 状态码 | 什么时候 | 错误体 |
|---|---|---|
| 200 | `next` 取到批（或 `batch` 为 `null`）；`receipts` 收下回报 | 回执 / 批，没有 `error` |
| 400 | 回报的体不是 JSON 对象、键不是恰好 `batch_id` 和 `imported`、`batch_id` 不是 64 位十六进制、`imported` 不是整数 | `回执格式不对` |
| 400 | `imported` 小于 0 或大于 `total` | `imported 超出范围` |
| 400 | POST 的 `Content-Length` 没带或不是数字 | 中文说明（前哨按状态码处理，别依赖文字） |
| 401 | 没带令牌、令牌不对、已吊销、拿了上传令牌来 | `令牌不对`，带 `WWW-Authenticate: Bearer`；这几种情况不区分 |
| 404 | `batch_id` 不存在 | `没有这一批` |
| 404 | 路径或方法对不上（比如 `POST /v1/consumer/next`） | `没有这个接口` |
| 413 | 回报的体超过 16384 字节：不解析，先回 413，再把声明的体读掉丢弃（最多 2,000,000 字节，总共等 30 秒）再关连接 | `体太大了` |
| 500 | 服务出了没料到的错（比如库写不进去） | `服务出了点意外，请重试。`，不带细节 |

GET、POST 以外的方法回 501，是标准库的 HTML 错误页，不是 JSON。请求行或请求头本身坏了（400）、太长（414 / 431）、HTTP 版本不认（505），回的也是上面这种 JSON 错误体。

前哨这头怎么处理：401 是令牌的问题，停下来报警，不要一直重试；5xx 和网络错误稍后重试（`next` 只读，`receipts` 重复发无害）；400、404、413 是消费端自己的 bug，别重试。

## 5. 推荐的循环

```
定时跑（比如每分钟一次）：
  循环：
    r = GET /v1/consumer/next
    如果 r.batch 是 null：结束这一轮
    n = 0
    对 r.batch.records 里每条记录：
      按 (source_id, 记录 id) 幂等处理；成功就 n += 1
    POST /v1/consumer/receipts  {"batch_id": r.batch.batch_id, "imported": n}
```

要点：

- **处理必须按 `source_id` + 记录 `id` 幂等。** 没收全的批、回报丢了、处理到一半进程崩了，都会让同一批再给一遍。
- **每一批都要回报，哪怕一条没收（`imported` 填 0）。** 不回报，`next` 一直还你同一批，循环会原地打转；回报 0 就让它 15 分钟后再来，先去取别的批。处理某一批时出了异常，也回报 0，别让它堵住后面的批：不回报的批不计次数，也就永远不会被放弃。
- 永远收不全的批（文章被删、拿不到）最多再给约一天就不再给了；前哨这头最好自己也认出这种「永远拿不到」，算处理过，别等一天。
- `imported` 填你实际收下的条数，不要超过这次的 `total`。
- 全收了回报 `total`，这批就完成了，下一次 `next` 给下一批；一直到 `batch` 为 `null`。
- 前哨回报收下之后，记录仍留在 WeImporter 里，不会自动删除。已收全的批不会再给，所以前哨取走的记录要自己存好，别指望再从 `next` 取一遍。

例子：从 `links` 里挑 `kind == "article"` 的公众号文章链接，交给现成的公众号导入器；其余记录按前哨自己的规矩处理。

## 6. curl 例子

取一批：

```bash
curl -sS -H "Authorization: Bearer <消费令牌>" \
  http://127.0.0.1:18813/v1/consumer/next
```

回报这批收下 2 条：

```bash
curl -sS -X POST \
  -H "Authorization: Bearer <消费令牌>" \
  -H "Content-Type: application/json" \
  -d '{"batch_id": "b0b4b172b8727c4a5b11f00fc267b723ce15278bc2c3be37de4ca69da2d68da2", "imported": 2}' \
  http://127.0.0.1:18813/v1/consumer/receipts
```

## 7. 隐私提醒

- 这里给的是**完整记录**，里面有群聊发送者和正文，是个人信息。令牌、记录内容都不要写进日志、报错或监控。
- 往下游导出时，前哨仍受自己的导出合约约束（`config/downstream_export_contract.v1.json` 里的 `forbidden_payloads: raw_observation_payload`）：从这里取到的原始载荷不能原样往下游送。
- 仓库若要公开，先按前哨 `SECURITY.md` 做个人信息专项审核。
- 消费口只开在回环上，不要把它加进反代配置里。
