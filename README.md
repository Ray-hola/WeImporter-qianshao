# WeImporter（前哨版，qianshao edition）

收发两个仓库，各管一头，这个仓库是**收端**：

| | 仓库 | 管什么 |
|---|---|---|
| **发端 WeExporter** | [Ray-hola/WeExporter](https://github.com/Ray-hola/WeExporter) | 读本机微信，按监控组的条件取历史、取增量，过滤后放进发件流，推给接收端，或开一个拉取口让接收端来取 |
| **收端 WeImporter（前哨版）** | 本仓库 | **只管接收**发端发来的数据：在前哨的固定网址等推送（被动收），或去够得着的发端拉取（主动收）；按 `batch_id` 幂等落库、去重，交给前哨 |

现在只有专为前哨（[qianshao-intelligence-radar](https://github.com/laurenpan1997/qianshao-intelligence-radar)）做的这一版，所以叫「前哨版」；以后做成通用接收端时再改名。

只用 Python 标准库，3.10 以上，没有要装的依赖。

## 先说隐私：这里存什么、存多久

- 服务器上存的是**完整记录**，原样存、不删字段：群聊里的发送者、正文、链接都在。这是个人信息。
- **默认一直留，不会自动删**。没有清理定时器；记录就在服务器的库里，直到你手动清。
- 防护：库目录权限 700、库文件 600；日志和命令输出里从不出现记录内容和令牌原文；库在 `runtime/` 下，不进 git；前哨取批的接口只听本机回环，不经反代对外；推送只走 HTTPS。
- 想清的时候手动跑（`N` 是天数，必填，至少 1，没有默认值）：

  ```bash
  python3 -m weimporter prune --keep-days 30
  ```

  只清**前哨已经收下**、且收下超过 N 天的记录的正文，和**放弃了**（见「给前哨」）、且放弃超过 N 天的批的正文。记录 id、批次和回执都留着，所以发端重发、重新回填，也不会再把同一批交给前哨一次。还在等前哨取的不会清。
- 前哨拿到完整记录之后，往下游导出时仍受前哨自己的导出合约约束（`config/downstream_export_contract.v1.json` 里 `forbidden_payloads: raw_observation_payload`）：从这里取到的原始载荷不能原样往下游送。
- 这个仓库若要公开，按前哨的 `SECURITY.md` 先做个人信息专项审核。

## 快速开始

下面的命令都在**跑 WeImporter 的服务器**上敲，在仓库根目录。库默认在 `runtime/weimporter.sqlite3`，所有命令都能用最前面的 `--db 路径` 换一个。

> **用 [deploy/weimporter.service](deploy/weimporter.service) 常驻的话，下面所有 `python3 -m weimporter …` 命令都要用服务的用户跑**：`sudo -u weimporter python3 -m weimporter …`。root 先敲第一条，库会被建成 root 的 600 文件，`serve`（`User=weimporter`）打不开它，会一直重启。

1. **给每台发端设备发一把上传令牌**（一台一把，可以单独吊销）：

   ```bash
   python3 -m weimporter token add upload --name "Ray 的 Mac"
   ```

   令牌**只打印这一次**，请现在复制；库里只存它的 sha256。丢了就再发一把：**名字不能重**（旧的吊销了也不行），要换个名字，比如 `token add upload --name "Ray 的 Mac-2"`，再把旧的 `token revoke "Ray 的 Mac"` 吊销，马上生效；发端那边换上新令牌。
2. **起服务**（只听 `127.0.0.1:18813`，Ctrl-C 停）：

   ```bash
   python3 -m weimporter serve
   ```

   要常驻就用 [deploy/](deploy/) 里的 systemd 单元。
3. **前面放 HTTPS 反代**，只把 `POST /v1/records/batches` 转给 18813：见 [deploy/nginx-weimporter.conf.example](deploy/nginx-weimporter.conf.example)。
4. **在发端配置**：WeExporter 的「设置 → 目的地 → WeImporter（推）」，基地址填 `https://<前哨域名>`，把第 1 步的上传令牌粘贴进去，点「测试」。
   - 基地址可以带路径前缀（`https://<前哨域名>/weimporter`），由反代去掉前缀再转给 18813；nginx 示例里有写法。
   - 「测试」会推一批测试批：这里验完令牌和格式就丢掉，不落库。通过说明地址、HTTPS、令牌都对；令牌不对时发端会提示「令牌不对」。
   - 基地址必须是 `https://`；明文 `http://` 发端只允许本机和 Tailscale。

之后发端按监控组的条件推，这里幂等收下；用 `status` 看有没有收到：

```bash
python3 -m weimporter status
```

## 给前哨

前哨和 WeImporter 在同一台服务器上，直接连回环 `http://127.0.0.1:18813`，**不走反代**。给前哨发一把消费令牌：

```bash
python3 -m weimporter token add consumer --name 前哨
```

前哨怎么取（`next` 一次一批、`receipts` 回报收下几条、没收全 15 分钟后再给）、状态码、推荐的循环、`curl` 例子，都在 [docs/consumer.md](docs/consumer.md)；前哨的开发者照它写消费端。

- **消费令牌同时只能有一把没吊销的**：消费进度全局只有一份，第二把会和前哨抢批，所以 `token add consumer` 在已有一把时会拒绝。换令牌要**先吊销旧的再发新的**（`token revoke 前哨`，再 `token add consumer --name 前哨-2`），然后换到前哨那边；中间前哨会收到 401。
- **收不全的批最多再给约一天**：同一批回报「没收全」满 96 次（第一次之后每 15 分钟一次），就放弃它、不再给，免得一篇被删的文章每天被白抓 96 次。存着的正文坏了（解不开、转不成 JSON）的批，`next` 直接跳过、记成放弃，不会一直 500 堵住后面的批。放弃了的批在 `status` 里有计数，`batch list` 列出来，`batch requeue <batch_id>` 让它重新排队：

  ```bash
  python3 -m weimporter batch list
  python3 -m weimporter batch requeue <batch_id>
  ```

  正文已经被 `prune` 清掉的批不能重新排队。

## 拉取（现在没配）

除了等发端推，也可以去发端的拉取口取。这部分代码和测试都有，但**现在没有登记任何拉取源**，所以不需要启用 pull 定时器。

```bash
# 令牌从标准输入读：在终端里是不回显的提示，用管道就读一行；不进命令行参数
python3 -m weimporter source add mac --url http://100.101.1.2:8766
python3 -m weimporter source list
python3 -m weimporter pull                 # 全部源；只拉一个：--source mac
python3 -m weimporter source remove mac
```

- 令牌要和发端的令牌一个样：32–128 个字符，只有字母、数字、横线、下划线；贴歪了（多了空白、少了一截）登记时就会拦下来，不会存进去后每次拉取都报「连不上」。
- 地址写成 `协议://主机[:端口]`，不带账号密码、路径、参数。`https://` 什么主机都行；`http://` 只给本机、内网（10.x、172.16–31.x、192.168.x）和 Tailscale（100.64.0.0/10）：明文会让令牌和全部记录被同一网络里的人看到。
- `pull` 是一次性命令，要定时就用 [deploy/weimporter-pull.timer](deploy/weimporter-pull.timer)（每分钟，只有登记了拉取源才需要启用）。所有源都没出错退出 0，有任何一个出错退出 1。

## 日常命令

```
python3 -m weimporter [--db 路径] serve [--host 127.0.0.1] [--port 18813]
python3 -m weimporter [--db 路径] token add {upload|consumer} --name 名字
python3 -m weimporter [--db 路径] token list
python3 -m weimporter [--db 路径] token revoke 名字
python3 -m weimporter [--db 路径] source add 名字 --url 地址
python3 -m weimporter [--db 路径] source list
python3 -m weimporter [--db 路径] source remove 名字
python3 -m weimporter [--db 路径] pull [--source 名字]
python3 -m weimporter [--db 路径] prune --keep-days N
python3 -m weimporter [--db 路径] batch list
python3 -m weimporter [--db 路径] batch requeue BATCH_ID
python3 -m weimporter [--db 路径] status
```

- `token list`：名字、种类、建立时间、吊销时间，不显示令牌。
- `status`：批次总数、等前哨取的批数和条数、放弃了的批数和条数（其中正文坏了的几批）、还存着正文的条数、已交给前哨的条数；每把上传令牌最近一次推送的时间；每个拉取源最近一次的结果。只有计数和时间，没有记录内容。前哨一直不来取，积压在这里看得到；放弃了的不算在「等前哨取」里。
- `batch list`：放弃了的批：`batch_id`、收到和放弃的时间、原因、没收全几次、收下几条/共几条、正文还在不在。`batch requeue`：把其中一批重新排队，次数归零。
- 命令输出里给人看的时间都是台北时间。

## 部署

[deploy/](deploy/) 里是示例配置，不碰真服务器：

| 文件 | 干什么 |
|---|---|
| `nginx-weimporter.conf.example` | HTTPS 反代：只放 `POST /v1/records/batches`，限 1 MB、带限流示例；消费口故意不放 |
| `weimporter.service` | `serve` 常驻：`Restart=on-failure`、`UMask=0077` |
| `weimporter-pull.service` + `weimporter-pull.timer` | `pull` 每分钟一次；没有拉取源时不用启用 |

没有 `prune` 的定时器：记录默认一直留，`prune` 只手动跑。

## 测试

在仓库根目录跑，不需要网络，也不绑任何端口（HTTP 的测试走 `socket.socketpair()`）：

```bash
python3 -m unittest discover -s tests -t .
```

## 协议和设计

- [docs/protocol.md](docs/protocol.md)：两端之间的传输协议（信封、`batch_id` 公式和可复算的例子、推的状态码、拉的 `next` / `ack`、收端要实现的接口）。
- [docs/message-json.md](docs/message-json.md)：记录格式 `wechat-message/1`。
- [docs/consumer.md](docs/consumer.md)：给前哨的消费接口。
- [docs/superpowers/specs/2026-12-14-weimporter-design.md](docs/superpowers/specs/2026-12-14-weimporter-design.md)：这一版的设计稿（存什么、回执怎么算、保留规则）。

前两份是 WeExporter 仓库里同名文件的副本，**以 WeExporter 那份为准**，改协议时两边一起改。
