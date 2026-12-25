"""命令行：serve | pull | prune | token … | source … | batch … | status（spec §11）。

输出和报错都是中文，给人看的时间用台北时间。任何输出里都没有记录内容；
令牌原文只在 `token add` 时打印这一次。
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
import unicodedata
from getpass import getpass
from pathlib import Path

from . import puller, server, taipei
from .store import DEFAULT_DB, GIVE_UP, Store


class _Parser(argparse.ArgumentParser):
    """说明和报错用中文；子命令继承这个类。"""

    def __init__(self, *args, **kwargs):
        kwargs["add_help"] = False
        super().__init__(*args, **kwargs)
        self.add_argument("-h", "--help", action="help", help="显示说明并退出")

    def error(self, message):
        self.print_usage(sys.stderr)
        self.exit(2, "%s：命令行参数不对（%s）\n" % (self.prog, message))


def _width(text: str) -> int:
    """终端里占几格：中日韩的字占两格。"""
    return sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in text)


def _table(headers: tuple, rows: list) -> None:
    grid = [headers] + [tuple(str(c) for c in row) for row in rows]
    widths = [max(_width(row[i]) for row in grid) for i in range(len(headers))]
    for row in grid:
        print("  ".join(c + " " * (w - _width(c)) for c, w in zip(row, widths)).rstrip())


# ---- 各命令；返回退出码 ----

def _serve(store: Store, args) -> int:
    if not 0 <= args.port <= 65535:
        raise ValueError("端口要在 0–65535 之间")
    httpd = server.make_server(store, args.host, args.port)  # 非回环地址在这里就拒绝
    shown = "[%s]" % args.host if ":" in args.host else args.host
    print("WeImporter 在 http://%s:%d 等推送（Ctrl-C 停）" % (shown, httpd.server_address[1]), flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


def _pull(store: Store, args) -> int:
    return puller.pull(store, args.source)


def _prune(store: Store, args) -> int:
    n = store.prune(args.keep_days)
    print("清掉了 %d 条记录的正文（前哨已收下、超过 %d 天的）；记录 id、批次、回执都还留着。" % (n, args.keep_days))
    return 0


def _token_add(store: Store, args) -> int:
    token = store.add_token(args.kind, args.name)
    print("已发出一把 %s 令牌，名字：%s" % (args.kind, args.name))
    print(token)
    print("请现在复制，之后看不到。")
    return 0


def _token_list(store: Store, args) -> int:
    tokens = store.list_tokens()
    if not tokens:
        print("还没有令牌（用 token add 发）")
        return 0
    _table(("名字", "种类", "建立时间（台北）", "吊销时间（台北）"),
           [(t["name"], t["kind"], taipei(t["created_at"]), taipei(t["revoked_at"])) for t in tokens])
    return 0


def _token_revoke(store: Store, args) -> int:
    if not store.revoke_token(args.name):
        print("没有叫这个名字的令牌：%s" % args.name, file=sys.stderr)
        return 1
    print("已吊销：%s（马上生效）" % args.name)
    return 0


def _source_add(store: Store, args) -> int:
    url = puller.normalize_url(args.url)  # 先验地址，免得白输一遍令牌
    token = getpass("拉取令牌：") if sys.stdin.isatty() else sys.stdin.readline().strip()
    puller.check_token(token)  # 贴歪了就在这里说，别等每次拉取都报「连不上」
    store.add_source(args.name, url, token)
    print("已登记拉取源 %s：%s" % (args.name, url))
    return 0


def _print_sources(sources: list) -> None:
    _table(("名字", "地址", "上次跑（台北）", "上次成功（台北）", "上次的错"),
           [(s["name"], s["url"], taipei(s["last_run_at"]), taipei(s["last_ok_at"]), s["last_error"] or "—")
            for s in sources])


def _source_list(store: Store, args) -> int:
    sources = store.list_sources()
    if not sources:
        print("还没有拉取源（用 source add 加）")
    else:
        _print_sources(sources)
    return 0


def _source_remove(store: Store, args) -> int:
    if not store.remove_source(args.name):
        print("没有这个拉取源：%s" % args.name, file=sys.stderr)
        return 1
    print("已删除拉取源：%s" % args.name)
    return 0


def _batch_list(store: Store, args) -> int:
    batches = store.given_up_batches()
    if not batches:
        print("没有放弃了的批")
        return 0
    _table(("batch_id", "收到（台北）", "放弃（台北）", "原因", "没收全几次", "收下/共", "正文"),
           [(b["batch_id"], taipei(b["received_at"]), taipei(b["given_up_at"]), GIVE_UP[b["given_up"]],
             b["attempts"], "%d/%d" % (b["confirmed"], b["owned"]), "还在" if b["bodies_kept"] else "已清")
            for b in batches])
    print()
    print("要再给前哨：batch requeue <batch_id>（正文已清的不能再给）")
    return 0


def _batch_requeue(store: Store, args) -> int:
    if not store.requeue(args.batch_id):
        print("没有这一批：%s" % args.batch_id, file=sys.stderr)
        return 1
    print("已重新排队：%s（次数归零，前哨下次取时按收到的先后再给）" % args.batch_id)
    return 0


def _status(store: Store, args) -> int:
    s = store.stats()
    print("批次总数：%d" % s["batches"])
    print("等前哨取：%d 批，%d 条" % (s["waiting_batches"], s["waiting_records"]))
    print("放弃了：%d 批，%d 条" % (s["given_up_batches"], s["given_up_records"]), end="")
    if s["given_up_batches"]:
        bad = "，其中正文坏了 %d 批" % s["given_up_bad_body"] if s["given_up_bad_body"] else ""
        print("（不再给前哨%s；batch list 看是哪几批，batch requeue 重新排队）" % bad)
    else:
        print()
    print("还存着正文：%d 条" % s["stored_bodies"])
    print("已交给前哨：%d 条" % s["delivered"])
    uploads = [t for t in store.list_tokens() if t["kind"] == "upload"]
    print()
    if uploads:
        print("上传令牌最近一次推送：")
        _table(("名字", "时间（台北）", ""),
               [(t["name"], taipei(s["last_push"].get(t["name"])), "已吊销" if t["revoked_at"] else "")
                for t in uploads])
    else:
        print("上传令牌：还没有（用 token add upload 发）")
    print()
    if s["sources"]:
        print("拉取源最近一次的结果：")
        _print_sources(s["sources"])
    else:
        print("拉取源：还没有（用 source add 加）")
    return 0


def _parser() -> argparse.ArgumentParser:
    p = _Parser(prog="python3 -m weimporter", description="WeImporter（前哨版）：收发端推来的微信记录，交给前哨。")
    p.add_argument("--db", type=Path, default=DEFAULT_DB, help="库文件路径（默认 <仓库>/runtime/weimporter.sqlite3）")
    sub = p.add_subparsers(dest="cmd", required=True, metavar="命令")

    def leaf(parent, name, func, help):
        sp = parent.add_parser(name, help=help, description=help)
        sp.set_defaults(func=func)
        return sp

    sp = leaf(sub, "serve", _serve, "起服务：收发端的推送、给前哨取（只听回环）")
    sp.add_argument("--host", default=server.DEFAULT_HOST, help="监听地址，只能是回环（默认 %(default)s）")
    sp.add_argument("--port", type=int, default=server.DEFAULT_PORT, help="端口（默认 %(default)s）")

    sp = leaf(sub, "pull", _pull, "去拉取源取一遍（一次性命令，由 systemd timer 或 cron 定时跑）")
    sp.add_argument("--source", metavar="名字", help="只拉这一个源（默认全部）")

    sp = leaf(sub, "prune", _prune, "手动清理：把前哨已收下、超过 N 天的记录正文置空（没有定时器）")
    sp.add_argument("--keep-days", type=int, required=True, metavar="N", help="保留天数，必填，至少 1")

    tok = sub.add_parser("token", help="令牌：add / list / revoke", description="令牌：add / list / revoke")
    tsub = tok.add_subparsers(dest="action", required=True, metavar="动作")
    sp = leaf(tsub, "add", _token_add, "发一把令牌（原文只打印这一次）")
    sp.add_argument("kind", choices=("upload", "consumer"), help="upload 给发端推送用，consumer 给前哨取用")
    sp.add_argument("--name", required=True, help="令牌的名字，1–64 个字符，比如设备名")
    leaf(tsub, "list", _token_list, "列出令牌（不显示令牌原文）")
    sp = leaf(tsub, "revoke", _token_revoke, "吊销一把令牌，马上生效")
    sp.add_argument("name", help="令牌的名字")

    src = sub.add_parser("source", help="拉取源：add / list / remove", description="拉取源：add / list / remove")
    ssub = src.add_subparsers(dest="action", required=True, metavar="动作")
    sp = leaf(ssub, "add", _source_add, "登记一个拉取源（令牌从标准输入读，不进命令行参数）")
    sp.add_argument("name", help="拉取源的名字，1–64 个字符")
    sp.add_argument("--url", required=True, help="发端拉取口的地址，协议://主机[:端口]")
    leaf(ssub, "list", _source_list, "列出拉取源和上次的结果（不显示令牌）")
    sp = leaf(ssub, "remove", _source_remove, "删掉一个拉取源")
    sp.add_argument("name", help="拉取源的名字")

    bat = sub.add_parser("batch", help="放弃了的批：list / requeue", description="放弃了的批：list / requeue")
    bsub = bat.add_subparsers(dest="action", required=True, metavar="动作")
    leaf(bsub, "list", _batch_list, "列出放弃了、不再给前哨的批（只有 batch_id、计数和时间）")
    sp = leaf(bsub, "requeue", _batch_requeue, "把一批放弃了的重新排队，再给前哨")
    sp.add_argument("batch_id", help="batch list 里的 batch_id")

    leaf(sub, "status", _status, "状态：批次、积压、放弃了的批、令牌最近推送、拉取源最近结果（只有计数和时间）")
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return args.func(Store(args.db), args)
    except ValueError as e:
        print(e, file=sys.stderr)
        return 1
    except (OSError, sqlite3.Error) as e:  # 端口被占、库打不开之类：一行说清，不甩栈
        print("出错：%s" % e, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
