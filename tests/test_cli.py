"""命令行的测试：直接调 main([...])，--db 指向临时目录；不 bind、不连任何真端口（serve 用替身）。"""
from __future__ import annotations

import io
import os
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from tests.helpers import make_envelope
from weimporter import __main__ as cli
from weimporter import store as store_mod
from weimporter import taipei
from weimporter.store import DEFAULT_DB, GIVE_UP, Store

ROOT = Path(__file__).resolve().parent.parent
TOKEN = re.compile(r"(?<![A-Za-z0-9_-])[A-Za-z0-9_-]{43}(?![A-Za-z0-9_-])")
FEED_TOKEN = "secret-token-0123456789abcdefABCDEF_xyz"  # 拉取令牌（发端那把）：32–128 位的令牌字符
TTY_TOKEN = "tty-token-0123456789abcdefABCDEF_-xyz"


class _Tty(io.StringIO):
    def isatty(self):
        return True


class CliTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db = Path(self._tmp.name) / "runtime" / "w.sqlite3"

    def store(self) -> Store:
        return Store(self.db)

    def run_cli(self, *args, stdin: str | None = None):
        """跑一条命令，返回 (退出码, stdout, stderr)；argparse 的退出（SystemExit）也折成退出码。"""
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            try:
                if stdin is None:
                    code = cli.main(["--db", str(self.db), *args])
                else:
                    with mock.patch("sys.stdin", io.StringIO(stdin)):
                        code = cli.main(["--db", str(self.db), *args])
            except SystemExit as e:
                code = e.code
        return code, out.getvalue(), err.getvalue()


class TokenCommandTest(CliTestBase):
    def test_token_add_prints_once(self):
        code, out, err = self.run_cli("token", "add", "upload", "--name", "Ray 的 Mac")
        self.assertEqual((code, err), (0, ""))
        tokens = TOKEN.findall(out)
        self.assertEqual(len(tokens), 1)
        self.assertIn("请现在复制，之后看不到。", out)
        # 令牌真的能用，库里只有哈希
        self.assertEqual(self.store().check_token("upload", tokens[0]), "Ray 的 Mac")
        # token list 有名字、没有令牌
        code, out2, err2 = self.run_cli("token", "list")
        self.assertEqual((code, err2), (0, ""))
        self.assertIn("Ray 的 Mac", out2)
        self.assertIn("upload", out2)
        self.assertNotIn(tokens[0], out2)

    def test_token_add_consumer_kind(self):
        code, out, _ = self.run_cli("token", "add", "consumer", "--name", "前哨")
        self.assertEqual(code, 0)
        self.assertEqual(self.store().check_token("consumer", TOKEN.findall(out)[0]), "前哨")

    def test_token_add_errors(self):
        self.assertEqual(self.run_cli("token", "add", "upload", "--name", "甲")[0], 0)
        code, out, err = self.run_cli("token", "add", "upload", "--name", "甲")  # 名字已有
        self.assertEqual((code, out), (1, ""))
        self.assertIn("名字", err)
        self.assertNotRegex(err, TOKEN)
        code, out, err = self.run_cli("token", "add", "upload", "--name", "n" * 65)  # 名字太长
        self.assertEqual((code, out), (1, ""))
        self.assertTrue(err.strip())
        self.assertNotEqual(self.run_cli("token", "add", "admin", "--name", "乙")[0], 0)  # 种类不对
        self.assertNotEqual(self.run_cli("token", "add", "upload")[0], 0)  # 没给 --name
        self.assertEqual([t["name"] for t in self.store().list_tokens()], ["甲"])

    def test_second_consumer_token_refused(self):
        self.assertEqual(self.run_cli("token", "add", "consumer", "--name", "前哨")[0], 0)
        code, out, err = self.run_cli("token", "add", "consumer", "--name", "前哨-2")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("只能有一个消费端", err)
        self.assertIn("先吊销旧的（token revoke 前哨）", err)
        self.assertNotRegex(err, TOKEN)
        self.assertEqual(self.run_cli("token", "add", "upload", "--name", "甲")[0], 0)  # 上传令牌照发
        self.assertEqual(self.run_cli("token", "revoke", "前哨")[0], 0)
        code, out, err = self.run_cli("token", "add", "consumer", "--name", "前哨-2")
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(self.store().check_token("consumer", TOKEN.findall(out)[0]), "前哨-2")

    def test_token_list_empty_and_revoked(self):
        code, out, _ = self.run_cli("token", "list")
        self.assertEqual(code, 0)
        self.assertIn("还没有令牌", out)
        _, added, _ = self.run_cli("token", "add", "upload", "--name", "甲")
        self.run_cli("token", "revoke", "甲")
        code, out, _ = self.run_cli("token", "list")
        self.assertEqual(code, 0)
        self.assertFalse(out.splitlines()[-1].rstrip().endswith("—"))  # 吊销时间有值
        self.assertNotIn(TOKEN.findall(added)[0], out)

    def test_token_revoke(self):
        _, out, _ = self.run_cli("token", "add", "upload", "--name", "甲")
        token = TOKEN.findall(out)[0]
        code, out, err = self.run_cli("token", "revoke", "甲")
        self.assertEqual(code, 0)
        self.assertIn("甲", out)
        self.assertIsNone(self.store().check_token("upload", token))  # 马上生效
        code, out, err = self.run_cli("token", "revoke", "没有这个")
        self.assertEqual((code, out), (1, ""))
        self.assertRegex(err, "[一-鿿]")


class SourceCommandTest(CliTestBase):
    def test_source_add_reads_stdin(self):
        code, out, err = self.run_cli("source", "add", "mac", "--url", "http://100.101.1.2:8766/",
                                      stdin=FEED_TOKEN + "\n")
        self.assertEqual((code, err), (0, ""))
        self.assertNotIn("secret-token", out)
        self.assertEqual(self.store().pull_targets(),
                         [{"name": "mac", "url": "http://100.101.1.2:8766", "token": FEED_TOKEN}])
        code, out, err = self.run_cli("source", "list")
        self.assertEqual((code, err), (0, ""))
        self.assertIn("mac", out)
        self.assertIn("http://100.101.1.2:8766", out)
        self.assertNotIn("secret-token", out)

    def test_source_add_uses_getpass_on_tty(self):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), \
                mock.patch("sys.stdin", _Tty("不该读到这行\n")), \
                mock.patch.object(cli, "getpass", return_value=TTY_TOKEN) as gp:
            code = cli.main(["--db", str(self.db), "source", "add", "mac", "--url", "https://example.com"])
        self.assertEqual(code, 0)
        gp.assert_called_once_with("拉取令牌：")
        self.assertEqual(self.store().pull_targets()[0]["token"], TTY_TOKEN)
        self.assertNotIn(TTY_TOKEN, out.getvalue() + err.getvalue())

    def test_source_add_bad_url(self):
        code, out, err = self.run_cli("source", "add", "mac", "--url", "http://8.8.8.8", stdin=FEED_TOKEN + "\n")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("明文", err)
        self.assertNotIn("secret-token", err)
        self.assertEqual(self.store().list_sources(), [])

    def test_source_add_errors(self):
        # 令牌是空的
        code, _, err = self.run_cli("source", "add", "mac", "--url", "https://example.com", stdin="\n")
        self.assertEqual(code, 1)
        self.assertIn("令牌", err)
        # 名字重复
        self.assertEqual(self.run_cli("source", "add", "mac", "--url", "https://example.com",
                                      stdin=FEED_TOKEN + "\n")[0], 0)
        code, _, err = self.run_cli("source", "add", "mac", "--url", "https://example.org", stdin=FEED_TOKEN + "2\n")
        self.assertEqual(code, 1)
        self.assertIn("名字", err)
        # 没给 --url
        self.assertNotEqual(self.run_cli("source", "add", "x", stdin="t\n")[0], 0)

    def test_source_add_rejects_malformed_token(self):
        # 发端的令牌是 [A-Za-z0-9_-]{32,128}：贴歪的在登记时就拦，不等每次拉取都报「连不上」
        good = FEED_TOKEN
        bad = {"空": "", "短一位": "a" * 31, "长一位": "a" * 129, "中间有空白": good[:20] + " " + good[20:],
               "中间有 tab": good[:20] + "\t" + good[20:], "全角字母": good[:20] + "ａ" + good[20:],
               "带中文": "令牌" + good, "带点": good[:20] + "." + good[20:], "带引号": good + '"',
               "带等号": good + "=", "带 Bearer 前缀": "Bearer " + good}
        for name, token in bad.items():
            with self.subTest(name):
                code, out, err = self.run_cli("source", "add", "mac", "--url", "https://example.com",
                                              stdin=token + "\n")
                self.assertEqual((code, out), (1, ""))
                self.assertIn("令牌", err)
                self.assertRegex(err, "[一-鿿]")  # 中文说明
                self.assertNotIn("0123456789", err)  # 不回显令牌
                self.assertEqual(self.store().list_sources(), [])
        # 终端里输入（getpass）也一样
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch("sys.stdin", _Tty("")), \
                mock.patch.object(cli, "getpass", return_value=good + " x"):
            code = cli.main(["--db", str(self.db), "source", "add", "mac", "--url", "https://example.com"])
        self.assertEqual(code, 1)
        self.assertIn("令牌", err.getvalue())
        self.assertEqual(self.store().list_sources(), [])
        # 边界：32 位和 128 位照收；两头的空白（行尾换行、多敲的空格）不算
        for i, token in enumerate(("a" * 32, "B-_" * 42 + "cd", " " + good + "  ")):
            with self.subTest("合格", token=len(token)):
                code, _, err = self.run_cli("source", "add", "ok%d" % i, "--url", "https://example.com",
                                            stdin=token + "\n")
                self.assertEqual((code, err), (0, ""))
        self.assertEqual(len(self.store().list_sources()), 3)
        self.assertEqual(len(self.store().pull_targets("ok1")[0]["token"]), 128)

    def test_source_list_and_remove(self):
        code, out, _ = self.run_cli("source", "list")
        self.assertEqual(code, 0)
        self.assertIn("还没有拉取源", out)
        self.run_cli("source", "add", "mac", "--url", "https://example.com", stdin=FEED_TOKEN + "\n")
        self.store().record_pull("mac", 1797133400, "令牌不对")
        code, out, _ = self.run_cli("source", "list")
        self.assertIn(taipei(1797133400), out)  # 上次跑，台北时间
        self.assertIn("令牌不对", out)
        self.assertNotIn("secret-token", out)
        code, out, _ = self.run_cli("source", "remove", "mac")
        self.assertEqual(code, 0)
        self.assertEqual(self.store().list_sources(), [])
        code, out, err = self.run_cli("source", "remove", "mac")
        self.assertEqual((code, out), (1, ""))
        self.assertRegex(err, "[一-鿿]")


class PullCommandTest(CliTestBase):
    def test_pull_without_sources(self):
        code, out, err = self.run_cli("pull")
        self.assertEqual((code, err), (0, ""))
        self.assertIn("还没有拉取源", out)

    def test_pull_unknown_source_fails(self):
        code, out, err = self.run_cli("pull", "--source", "没有这个")  # 没有源，不会去连任何地址
        self.assertEqual((code, out), (1, ""))  # 出错的话在 stderr，和 source remove 一样
        self.assertEqual(err.strip(), "没有这个拉取源：没有这个")

    def test_pull_passes_name_and_exit_code(self):
        for ret in (0, 1):
            with mock.patch("weimporter.puller.pull", return_value=ret) as pull:
                code, _, _ = self.run_cli("pull", "--source", "mac")
            self.assertEqual(code, ret)
            self.assertEqual(pull.call_args[0][1:], ("mac",))
        with mock.patch("weimporter.puller.pull", return_value=0) as pull:
            self.run_cli("pull")
        self.assertEqual(pull.call_args[0][1:], (None,))


class PruneCommandTest(CliTestBase):
    def test_keep_days_required_and_at_least_one(self):
        self.assertNotEqual(self.run_cli("prune")[0], 0)  # 必填，没有默认值
        for bad in ("0", "-3", "abc"):
            with self.subTest(bad):
                self.assertNotEqual(self.run_cli("prune", "--keep-days", bad)[0], 0)
        code, out, err = self.run_cli("prune", "--keep-days", "0")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("至少 1", err)

    def test_prune_reports_count_and_keeps_ids(self):
        s = self.store()
        env = make_envelope()
        s.ingest(env, "甲", now=1)
        s.confirm(env["batch_id"], 2, now=1)  # 前哨 1970 年就收下了
        code, out, err = self.run_cli("prune", "--keep-days", "30")
        self.assertEqual((code, err), (0, ""))
        self.assertIn("2", out)
        self.assertNotIn("一段文字", out)
        self.assertEqual(s.stats()["stored_bodies"], 0)
        self.assertEqual(s.ingest(env, "甲")[1]["status"], "imported")  # 回执还在
        code, out, _ = self.run_cli("prune", "--keep-days", "30")  # 再跑一次：没有可清的
        self.assertEqual(code, 0)
        self.assertIn("0", out)

    def test_prune_leaves_recent_and_undelivered(self):
        s = self.store()
        s.ingest(make_envelope(), "甲")  # 前哨还没取
        code, out, _ = self.run_cli("prune", "--keep-days", "1")
        self.assertEqual(code, 0)
        self.assertEqual(s.stats()["stored_bodies"], 2)


class StatusCommandTest(CliTestBase):
    def test_status_empty_db_and_permissions(self):
        code, out, err = self.run_cli("status")
        self.assertEqual((code, err), (0, ""))
        self.assertIn("批次总数：0", out)
        self.assertIn("等前哨取：0 批，0 条", out)
        self.assertIn("放弃了：0 批，0 条\n", out)
        self.assertIn("还存着正文：0 条", out)
        self.assertIn("已交给前哨：0 条", out)
        self.assertEqual(stat.S_IMODE(os.stat(self.db).st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(os.stat(self.db.parent).st_mode), 0o700)

    def test_status_no_content(self):
        s = self.store()
        _, added, _ = self.run_cli("token", "add", "upload", "--name", "Ray 的 Mac")
        self.run_cli("token", "add", "upload", "--name", "闲置的")
        self.run_cli("source", "add", "mac", "--url", "https://example.com", stdin=FEED_TOKEN + "\n")
        s.ingest(make_envelope(), "Ray 的 Mac", now=1797133400)
        code, out, err = self.run_cli("status")
        self.assertEqual((code, err), (0, ""))
        self.assertIn("批次总数：1", out)
        self.assertIn("等前哨取：1 批，2 条", out)
        self.assertIn("还存着正文：2 条", out)
        self.assertIn("已交给前哨：0 条", out)
        self.assertIn("Ray 的 Mac", out)
        self.assertIn(taipei(1797133400), out)  # 最近一次推送，台北时间
        self.assertIn("闲置的", out)  # 发了令牌还没推过的也列出来
        self.assertIn("mac", out)
        for secret in ("一段文字", "张三", "群名", "情报", "10000001@chatroom", "wxid_abc",
                       "secret-token", TOKEN.findall(added)[0]):
            self.assertNotIn(secret, out)

    def test_status_tracks_delivery(self):
        s = self.store()
        env = make_envelope()
        s.ingest(env, "甲", now=10)
        s.confirm(env["batch_id"], 2, now=20)
        _, out, _ = self.run_cli("status")
        self.assertIn("等前哨取：0 批，0 条", out)
        self.assertIn("已交给前哨：2 条", out)


class BatchCommandTest(CliTestBase):
    def give_up(self, env, why="attempts"):
        s = self.store()
        s.ingest(env, "甲", now=1797133400)
        if why == "attempts":
            with mock.patch.object(store_mod, "MAX_ATTEMPTS", 1):
                s.confirm(env["batch_id"], 1, now=1797133500)
        else:
            with closing(sqlite3.connect(self.db)) as db, db:
                db.execute("UPDATE records SET body = '{' WHERE owner_batch = ?", (env["batch_id"],))
            s.next_batch(now=1797133500)

    def test_status_and_list_show_given_up(self):
        code, out, err = self.run_cli("batch", "list")
        self.assertEqual((code, out, err), (0, "没有放弃了的批\n", ""))
        a, b = make_envelope(), make_envelope(ids=["10000001@chatroom:7"])
        self.give_up(a)
        self.give_up(b, why="bad_body")
        code, out, err = self.run_cli("status")
        self.assertEqual((code, err), (0, ""))
        self.assertIn("等前哨取：0 批，0 条", out)
        self.assertIn("放弃了：2 批，3 条（不再给前哨，其中正文坏了 1 批；batch list 看是哪几批，batch requeue 重新排队）",
                      out)
        code, out, err = self.run_cli("batch", "list")
        self.assertEqual((code, err), (0, ""))
        lines = out.splitlines()
        row_a = next(line for line in lines if line.startswith(a["batch_id"]))
        for want in (taipei(1797133400), taipei(1797133500), GIVE_UP["attempts"], "1/2", "还在"):
            self.assertIn(want, row_a)
        self.assertIn(GIVE_UP["bad_body"], next(line for line in lines if line.startswith(b["batch_id"])))
        self.assertIn("batch requeue", out)
        for secret in ("一段文字", "张三", "群名", "情报", "10000001@chatroom", "wxid_abc"):
            self.assertNotIn(secret, out)

    def test_requeue(self):
        env = make_envelope()
        self.give_up(env)
        code, out, err = self.run_cli("batch", "requeue", env["batch_id"])
        self.assertEqual((code, err), (0, ""))
        self.assertIn(env["batch_id"], out)
        self.assertEqual(self.store().next_batch()["batch_id"], env["batch_id"])
        _, out, _ = self.run_cli("status")
        self.assertIn("等前哨取：1 批，2 条", out)
        code, out, err = self.run_cli("batch", "requeue", env["batch_id"])  # 已经不是放弃了的
        self.assertEqual((code, out), (1, ""))
        self.assertIn("没有被放弃", err)
        code, out, err = self.run_cli("batch", "requeue", "0" * 64)
        self.assertEqual((code, out), (1, ""))
        self.assertIn("没有这一批", err)
        self.assertNotEqual(self.run_cli("batch", "requeue")[0], 0)  # 没给 batch_id


class ServeCommandTest(CliTestBase):
    def test_serve_prints_and_returns_zero_on_ctrl_c(self):
        httpd = mock.Mock(server_address=("127.0.0.1", 18813))
        httpd.serve_forever.side_effect = KeyboardInterrupt
        with mock.patch("weimporter.server.make_server", return_value=httpd) as mk:
            code, out, err = self.run_cli("serve")
        self.assertEqual((code, err), (0, ""))
        self.assertIn("WeImporter 在 http://127.0.0.1:18813 等推送（Ctrl-C 停）", out)
        self.assertEqual(mk.call_args[0][1:], ("127.0.0.1", 18813))
        httpd.serve_forever.assert_called_once_with()
        httpd.server_close.assert_called_once_with()

    def test_serve_host_and_port_options(self):
        httpd = mock.Mock(server_address=("::1", 9000, 0, 0))
        httpd.serve_forever.side_effect = KeyboardInterrupt
        with mock.patch("weimporter.server.make_server", return_value=httpd) as mk:
            code, out, _ = self.run_cli("serve", "--host", "::1", "--port", "9000")
        self.assertEqual(code, 0)
        self.assertEqual(mk.call_args[0][1:], ("::1", 9000))
        self.assertIn("http://[::1]:9000", out)

    def test_serve_refuses_non_loopback_before_binding(self):
        code, out, err = self.run_cli("serve", "--host", "0.0.0.0")  # 真 make_server，绑端口之前就拒
        self.assertEqual((code, out), (1, ""))
        self.assertIn("回环", err)

    def test_serve_bad_port_and_bind_failure(self):
        for bad in ("70000", "-1"):
            with self.subTest(bad), mock.patch("weimporter.server.make_server") as mk:
                code, _, err = self.run_cli("serve", "--port", bad)
            self.assertEqual(code, 1)
            self.assertIn("端口", err)
            mk.assert_not_called()
        self.assertNotEqual(self.run_cli("serve", "--port", "abc")[0], 0)
        with mock.patch("weimporter.server.make_server", side_effect=OSError(98, "Address already in use")):
            code, out, err = self.run_cli("serve")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("出错", err)


class MainTest(CliTestBase):
    def test_needs_a_command(self):
        self.assertNotEqual(self.run_cli()[0], 0)
        self.assertNotEqual(self.run_cli("token")[0], 0)
        self.assertNotEqual(self.run_cli("source")[0], 0)
        self.assertNotEqual(self.run_cli("没有这个命令")[0], 0)

    def test_default_db_and_argv(self):
        self.assertEqual(cli._parser().parse_args(["status"]).db, DEFAULT_DB)
        with mock.patch.object(sys, "argv", ["weimporter", "--db", str(self.db), "token", "list"]):
            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(cli.main(), 0)
        self.assertIn("还没有令牌", out.getvalue())

    def test_python_dash_m(self):
        r = subprocess.run([sys.executable, "-m", "weimporter", "--db", str(self.db), "status"],
                           cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("批次总数：0", r.stdout.decode())
        r = subprocess.run([sys.executable, "-m", "weimporter", "--db", str(self.db), "prune"],
                           cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
        self.assertNotEqual(r.returncode, 0)


class DeployFilesTest(unittest.TestCase):
    """deploy/ 里的示例：几条不能走样的约定。"""

    def read(self, name: str) -> str:
        return (ROOT / "deploy" / name).read_text(encoding="utf-8")

    def code_lines(self, name: str) -> list[str]:
        return [ln.strip() for ln in self.read(name).splitlines() if ln.strip() and not ln.strip().startswith("#")]

    def test_files_and_no_prune_timer(self):
        self.assertEqual(sorted(p.name for p in (ROOT / "deploy").iterdir()),
                         ["nginx-weimporter.conf.example", "weimporter-pull.service",
                          "weimporter-pull.timer", "weimporter.service"])

    def test_nginx_exposes_only_the_push_endpoint(self):
        lines = self.code_lines("nginx-weimporter.conf.example")
        self.assertEqual([ln for ln in lines if ln.startswith("location")],
                         ["location = /v1/records/batches {"])
        for want in ("limit_except POST { deny all; }", "client_max_body_size 1m;", "proxy_pass http://127.0.0.1:18813;"):
            self.assertIn(want, lines)
        self.assertTrue(any(ln.startswith("limit_req ") for ln in lines))
        self.assertNotIn("consumer", "\n".join(lines))  # 消费口只在注释里提，配置里没有
        self.assertIn("consumer", self.read("nginx-weimporter.conf.example"))

    def test_systemd_units(self):
        serve = self.code_lines("weimporter.service")
        for want in ("WorkingDirectory=/opt/WeImporter-qianshao", "UMask=0077", "Restart=on-failure"):
            self.assertIn(want, serve)
        self.assertTrue(any(ln.startswith("ExecStart=") and ln.endswith("-m weimporter serve") for ln in serve))
        pull = self.code_lines("weimporter-pull.service")
        for want in ("WorkingDirectory=/opt/WeImporter-qianshao", "UMask=0077", "Type=oneshot"):
            self.assertIn(want, pull)
        self.assertTrue(any(ln.startswith("ExecStart=") and ln.endswith("-m weimporter pull") for ln in pull))
        self.assertIn("OnCalendar=*-*-* *:*:00", self.code_lines("weimporter-pull.timer"))


if __name__ == "__main__":
    unittest.main()
