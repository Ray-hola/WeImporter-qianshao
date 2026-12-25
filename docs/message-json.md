> **副本**：这份是 WeExporter 仓库 `docs/message-json.md` 在 4d285d6 的副本，**以 WeExporter 那份为准**；文中的「本仓库」指 WeExporter。两边改协议时一起改。

# 消息 JSON 格式（wechat-message/1）

每条微信消息一个 JSON 对象。四个出口给的是同一种记录：

| 出口 | 在哪 | 媒体文件 |
|---|---|---|
| 按天的 JSONL | `~/Downloads/微信消息/<组名>/<日期>.jsonl`（默认文件夹，可在「设置 → 通用」改；日期是台北时间的日子），开了「存 JSON」的监控组抓到的每条新消息追加一行。这些 `.jsonl` 和同日期的 `<日期>/` 媒体文件夹会过期：早于保留期（默认 30 天）的，控制台启动时和每天清一次；想当档案留着，在「设置 → 通用 → 保留多久」选「一直留」 | 复制到 `~/Downloads/微信消息/<组名>/<日期>/`，`media.file` 是相对组文件夹的路径 |
| 控制台接口 | `GET http://127.0.0.1:8765/api/messages` | `media.url` 是控制台取文件的地址（`/api/media?...`） |
| 导出 JSON | 联系人 →「导出 JSON」，存成 `~/Downloads/<会话>-<日期>.zip`（日期是台北时间的日子） | zip 里 `messages.json` + `files/`，`media.file` 是 `files/...` |
| webhook | 目的地选「结构化 JSON」；记录装在信封里，见 [protocol.md](protocol.md)（WeImporter 推送和拉取口给的是同一种信封） | 不带文件，`media` 只有 `kind`、`available`，读得到时还有 `width`、`height`；没有 `media.file`、`media.url`。卡片的 `link.thumb_url`（`music`、`card` 同）读得到时也有 |

记录由 `wechat_cli_plus.build_record` 从消息原始 XML 生成（wechat-cli 带 `WECHAT_PLUS_JSON=1` 运行），
出口在 `wechat_records.py`。格式有不兼容的改动时 `schema` 改成 `wechat-message/2`。
控制台「记录」里的已读、收藏、投递状态存在 `.local/inbox.db`，不属于消息 JSON：上面四个出口的记录都不带这些字段，格式仍是 `wechat-message/1`。

## 公共字段

```json
{
  "schema": "wechat-message/1",
  "id": "12345678@chatroom:1024",
  "server_id": "6372915648203716412",
  "chat": {"id": "12345678@chatroom", "name": "群名", "kind": "group"},
  "sender": {"id": "wxid_abc", "name": "张三"},
  "time": "2026-12-13T11:41:03+08:00",
  "timestamp": 1797133263,
  "type": "link",
  "text": "[链接] 标题（来源）\nhttps://mp.weixin.qq.com/s/...\n摘要",
  "links": [{"url": "https://mp.weixin.qq.com/s?__biz=...&mid=...&idx=1&sn=...", "kind": "article", "from": "card", "title": "标题"}],
  "wechat_type": 49,
  "wechat_subtype": 5,
  "link": {"title": "标题", "description": "摘要", "url": "http://mp.weixin.qq.com/s?...", "source": "公众号名"},
  "media": {"kind": "image", "available": true, "file": "2026-12-13/群名_1024.jpg", "size": 204800}
}
```

| 字段 | 说明 |
|---|---|
| `id` | `<会话 id>:<本机消息编号>`，在这个微信账号里唯一、不变，可以当主键 |
| `server_id` | 微信服务器上的消息编号（字符串，64 位）；引用消息里的 `quoted.server_id` 指向它；取不到时为空 |
| `chat.kind` | `group` 群、`private` 私聊、`official` 公众号/服务号、`work` 企业微信、`filehelper` 文件传输助手 |
| `sender` | 发送者：`id` 是微信号内部的 username，`name` 是备注或昵称。系统消息可能为空 |
| `time` / `timestamp` | `time` 是台北时间（+08:00）的 ISO 时间，给人看的；`timestamp` 是 Unix 秒，**以 `timestamp` 为准**（去重、排序、算游标只用它） |
| `type` | 标准类型名，见下表；同名的字段放这一类的细节（Telegram Bot API 的做法） |
| `text` | 和控制台里看到的一样的可读文字（卡片已还原，不带控制台的 ⟦⟧ 标记） |
| `links` | 这条消息里的所有链接，见下文；没有为 `[]` |
| `wechat_type` / `wechat_subtype` | 微信原始类型号，卡片（49）的子类型；排查用 |
| `media` | 有图片、视频、文件、语音、表情、视频号封面的消息才有，见下文 |
| `group` | 这条属于哪一组连着发的消息，见下文 |
| `monitor` | 监控抓到的（JSONL、webhook）才有：`{"id", "name"}`，是哪个监控组；和 `group` 不是一回事 |

## 类型

| `type` | 是什么 | 同名字段 |
|---|---|---|
| `text` | 文字 | 无 |
| `image` | 图片 | `size`（字节） |
| `video` | 视频 | `duration`（秒）、`size` |
| `voice` | 语音 | `duration`、`transcript`（微信自带的转文字，可能为空） |
| `emoji` | 表情 | 无 |
| `file` | 文件 | `name`、`size`、`ext` |
| `link` | 链接卡片（公众号文章、网页、视频链接） | `title`、`description`、`url`、`source`、`thumb_url`（缩略图地址，取 `thumburl`，没有再取 `coverpicimageurl`；只收腾讯域名 `qq.com`、`qpic.cn` 的 http(s)；读不到就没有这个字段） |
| `music` | 音乐卡片 | 同 `link` |
| `channels` | 视频号 | `author`、`author_id`、`description`、`object_id`、`nonce_id`、`media_type`（`video`/`images`）、`duration` 或 `image_count`、`cover_url` |
| `channels_live` | 视频号直播 | `author`、`author_id`、`description` |
| `miniprogram` | 小程序 | `title`、`app_name`、`app_id`、`page_path`、`url` |
| `quote` | 引用回复 | `reply`（回复的话）、`quoted`：`sender`、`sender_id`、`server_id`、`type`、`text` |
| `chat_record` | 合并转发的聊天记录 | `title`、`count`、`items`：每条 `sender`、`time`、`type`、`text`、`url`（有的话），最多 100 条 |
| `location` | 位置 | `name`、`label`（地址）、`latitude`、`longitude` |
| `contact` | 名片 | `name`、`alias`（微信号）、`username`、`official`（是否公众号） |
| `transfer` | 转账 | `status`（转账/已收款/已退还）、`amount`（如 `￥200.00`）、`memo`、`transfer_id` |
| `red_packet` | 红包 | `wish` |
| `note` | 笔记 | `title`、`description` |
| `solitaire` | 接龙 | `title`（整段接龙内容） |
| `group_notice` | 群公告 | `text` |
| `revoke` | 撤回 | `text` |
| `pat` | 拍一拍 | 无 |
| `location_share` | 位置共享 | 无 |
| `call` | 通话 | 无 |
| `system` | 其他系统消息 | 无 |
| `card` | 认不出的卡片 | 同 `link`（有标题、链接就带上；`thumb_url` 同上） |
| `unknown` | 认不出的类型 | 无 |

## 链接 `links`

从卡片、合并转发、正文里抽，同一个链接只留一次：

- `url`：公众号文章去掉跟踪参数，只留 `__biz`、`mid`、`idx`、`sn`、`chksm`（`/s/短码` 形式原样）；其他链接原样。
  截断的（带 `...`、`…`）不要。
- `kind`：`article` 公众号文章、`channels` 视频号分享链接、`yuanbao` 元宝在微信里回的链接（见下文）、`web` 其他网页
- `from`：`card` 卡片本身的链接、`chat_record` 合并转发里的、`text` 正文里的
- `title`：卡片或合并转发里的标题（有的话）

## 分组 `group`

微信里「先发一张图、再补一句话」是两条消息。同一会话里同一个人连着发的（中间没有别人插话、相邻两条不超过 120 秒）
归成一组：

```json
"group": {"id": "12345678@chatroom:1024", "index": 1}
```

`id` 是这组第一条的 `id`，`index` 是在组里第几条（从 0 起）。单独一条也有，`index` 为 0。系统消息各自一组。
按 `group.id` 聚合就能拿到「图片 + 说明」这类组合。

- 按天的 JSONL：监控跨轮次接着分（上一轮最后一条的状态记在高水位里）。
- `/api/messages`：按会话查时往前多取 20 条再分，这页开头那组从上一页开始的也能接上；关键词搜索的结果不是连着的消息，不分组。
- 导出 JSON：按导出范围分，范围开头那组如果更早就开始了，从范围内第一条算起。
- webhook 等推送：和 JSONL 同一批记录，带上分组；信封存好后原样重发，重试的那一批和第一次一样。

## 元宝的回答 `yuanbao`

在微信里把视频号（或文章）转发给联系人「元宝」，元宝回一张链接卡片（`yb.tencent.com/wx/ct/f/…`），
这条记录的 `links` 里是一条 `kind: "yuanbao"`。按天的 JSONL 和导出 JSON 会打开这个回复页，加上：

```json
"yuanbao": {
  "url": "https://yb.tencent.com/wx/ct/f/…",
  "answer": "元宝的回答（视频号就是它的总结）",
  "channels": [{"export_id": "export/…", "author": "作者", "description": "文案", "duration": 95, "cover_url": "https://…"}]
}
```

`channels` 是被问的那条视频号，可以按作者、文案对上同一会话里前一条 `type: "channels"` 的记录。
页面打不开或格式变了时只有 `url` 和 `error`。回复页不用登录，也不经过元宝网页端要设备签名的对话接口；
`/api/messages` 为了快不去打开（拿链接自己取，或用导出 JSON）。视频号的 `export_id` 换不出视频（缺元宝发的临时凭据）。

## 媒体 `media`

| 字段 | 说明 |
|---|---|
| `kind` | `image`、`video`、`file`、`voice`、`emoji`、`cover`（视频号封面；视频本身本机没有） |
| `available` | 微信有没有把文件下载到本机（图片、视频、文件要在微信里点开过或自动下载过） |
| `file` | 复制出来的副本（JSONL、导出 zip 有） |
| `size` | 副本的字节数 |
| `width` | 缩略图的宽（整数像素，1–10000）；图片、视频、表情、视频号封面有，从消息 XML 里读，读不到就没有这个字段 |
| `height` | 缩略图的高，同 `width`；两个都读得到才会有 |
| `url` | 控制台取文件的地址（`/api/messages` 有） |
| `error` | 本机有记录但没复制出来的原因（比如语音没装解码库） |

图片是解密后的原图，语音转成 WAV（要装 silk-python），表情和视频号封面从腾讯 CDN 取。超过 1 GB 的文件不复制。

`thumb_url` 本身是腾讯 CDN 的网址；控制台里页面用 `GET /api/media?k=thumb&p=<令牌>`（令牌是网址的 base64url，去掉末尾的 `=`）经后端代取，规则同表情。

## 控制台接口 `GET /api/messages`

只接受 `Host: 127.0.0.1:<端口>`，和控制台其他读接口一样不要令牌。参数：

| 参数 | 说明 |
|---|---|
| `chat` | 会话名（和「联系人」里一样）；不填就必须给 `keyword`，搜全部会话 |
| `keyword` | 关键词 |
| `start` / `end` | `YYYY-MM-DD`，台北的日子：从 `start` 那天台北 0 点到 `end` 那天台北 23:59:59（控制台换成本机时间再问上游） |
| `type` | `text`、`link`、`file`、`image`、`voice`、`video`、`sticker`、`location`、`call`、`system` |
| `offset` | 从最新一条往前数跳过几条，默认 0 |
| `limit` | 1–500，默认 50 |

返回：`{"schema", "title", "offset", "count", "has_more", "messages": [记录…]}`，记录按时间正序（最新的在最后）。

```bash
curl -s 'http://127.0.0.1:8765/api/messages?chat=%E6%96%87%E4%BB%B6%E4%BC%A0%E8%BE%93%E5%8A%A9%E6%89%8B&limit=20'
```

## webhook「结构化 JSON」

记录装在**信封**里发出去，信封的字段、`batch_id` 怎么算、推和拉的状态码，见 [protocol.md](protocol.md)：

```json
{"batch_id": "<64 位十六进制>", "seq": 1234, "schema": "wechat-message/1", "source_id": "wechat-1a2b3c4d5e6f",
 "kind": "live", "group": {"id": "8f7a0b44", "name": "情报"}, "records": [记录…]}
```

**正文格式变了**：以前是 `{"event": "wechat-messages", "time", "schema", "session": {"chat", "username"}, "messages": [记录…]}`，
现在记录在 `records` 里，不再有 `event`、`time`、`session`，每条记录自带 `chat`。
「仅文章链接」的 webhook 以前是 `{"event", "time", "session", "links": […]}`，现在是 `{"batch_id", "urls"}`（只有这两个键）。
接收方要跟着改，对照表见 [protocol.md 第 6.1 节](protocol.md)。

签名、令牌和其他 webhook 一样（`X-Wechat-Signature: sha256=<HMAC>`、`Authorization: Bearer`）。
`kind` 是 `live`（监控）、`backfill`（提取历史）、`manual`（「发到…」）；「目的地」页里的「测试」发的测试批 `kind` 是 `test`
（`source_id` 是 `wechat-test`，不进发件流），接收端认出来丢掉就行。
