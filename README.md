# WeImporter（前哨版，qianshao edition）

收发两个仓库，各管一头，这个仓库是**收端**：

| | 仓库 | 管什么 |
|---|---|---|
| **发端 WeExporter** | [Ray-hola/WeExporter](https://github.com/Ray-hola/WeExporter) | 读本机微信，按监控组的条件取历史、取增量，过滤后放进发件流，推给接收端，或开一个拉取口让接收端来取 |
| **收端 WeImporter（前哨版）** | 本仓库 | **只管接收**发端发来的数据：在前哨的固定网址等推送（被动收），或去够得着的发端拉取（主动收）；按 `batch_id` 幂等落库、去重，交给前哨 |

现在只有专为前哨（[qianshao-intelligence-radar](https://github.com/laurenpan1997/qianshao-intelligence-radar)）做的这一版，所以叫「前哨版」；以后做成通用接收端时再改名。

## 现状

第二期，**还没有代码**。两端之间的合约已经定好，发端已经照它实现：

- [docs/protocol.md](docs/protocol.md)：传输协议（信封、`batch_id` 公式和可复算的例子、推的状态码、拉的 `next` / `ack`、收端要实现的接口）。
- [docs/message-json.md](docs/message-json.md)：记录格式 `wechat-message/1`。

两份都是 WeExporter 仓库里同名文件的副本，**以 WeExporter 那份为准**，改协议时两边一起改。

## 要做的（协议第 7 节）

- **收推送**：`POST /v1/records/batches`，信封见协议第 2 节，`Authorization: Bearer <上传令牌>`；按 `batch_id` 幂等——同内容回 202 和原回执，同一个 `batch_id` 内容不一样回 409（「同内容」= `source_id` 加记录 id 集合相同）；`kind = test` 的是发端的「发测试」，丢弃。
- **主动拉**：对配置好的发端拉取口跑 `GET /v1/feed/next` / `POST /v1/feed/ack`。
- 推和拉都调同一个「幂等收批次」；回执 `{batch_id, total, imported, status}`，和前哨 PR #6 的回执一样。
- **交给前哨**：前哨从这里取，沿用 PR #6 的 consumer 令牌和 `next` / `receipts`。
- **隐私**：群聊里的发送者和正文是个人信息，前哨的 SECURITY.md 和导出合约禁止原始载荷——这里存什么、前哨取走什么，写 spec 时定。
