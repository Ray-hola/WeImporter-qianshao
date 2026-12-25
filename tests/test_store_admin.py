"""store 管理部分的测试：令牌、拉取源、清理、状态。"""
from __future__ import annotations

import glob
import hashlib
import unittest
from unittest import mock

from tests.helpers import make_envelope
from tests.test_store import A_IDS, B_IDS, C_IDS, StoreTestBase
from weimporter import store as store_mod

DAY = 86400


class TokenTest(StoreTestBase):
    def test_token_roundtrip(self):
        t = self.store.add_token("upload", "Ray 的 Mac", now=5)
        self.assertEqual(len(t), 43)
        self.assertEqual(self.store.check_token("upload", t), "Ray 的 Mac")
        self.assertIsNone(self.store.check_token("consumer", t))  # 种类不对
        self.assertIsNone(self.store.check_token("upload", t + "x"))
        self.assertIsNone(self.store.check_token("upload", ""))
        self.assertEqual(self.rows("SELECT sha256, created_at, revoked_at FROM tokens"),
                         [(hashlib.sha256(t.encode()).hexdigest(), 5, None)])
        # 库文件（含 wal）的字节里找不到令牌原文，只存哈希
        for p in glob.glob(str(self.path) + "*"):
            with open(p, "rb") as f:
                self.assertNotIn(t.encode(), f.read(), p)

    def test_two_tokens_differ_and_each_kind_works(self):
        u = self.store.add_token("upload", "甲")
        c = self.store.add_token("consumer", "前哨")
        self.assertNotEqual(u, c)
        self.assertEqual(self.store.check_token("consumer", c), "前哨")
        self.assertIsNone(self.store.check_token("upload", c))

    def test_token_revoke(self):
        t = self.store.add_token("upload", "甲")
        self.assertTrue(self.store.revoke_token("甲", now=50))
        self.assertIsNone(self.store.check_token("upload", t))
        self.assertFalse(self.store.revoke_token("没有这个名字"))
        self.assertTrue(self.store.revoke_token("甲", now=99))  # 重复吊销：还是 True，时间不变
        self.assertEqual(self.rows("SELECT revoked_at FROM tokens"), [(50,)])

    def test_token_errors(self):
        self.store.add_token("upload", "甲")
        for kind, name in (("upload", "甲"), ("consumer", "甲"), ("admin", "乙"), ("upload", ""),
                           ("upload", "n" * 65), ("", "丙")):
            with self.subTest((kind, name)):
                with self.assertRaises(ValueError) as cm:
                    self.store.add_token(kind, name)
                self.assertTrue(str(cm.exception))
        self.store.add_token("upload", "n" * 64)  # 64 个字符可以
        self.assertEqual(self.count("tokens"), 2)

    def test_only_one_consumer_token(self):
        self.store.add_token("consumer", "前哨")
        with self.assertRaises(ValueError) as cm:
            self.store.add_token("consumer", "前哨-2")
        msg = str(cm.exception)
        self.assertIn("「前哨」", msg)
        self.assertIn("先吊销旧的（token revoke 前哨）", msg)
        self.assertEqual([t["name"] for t in self.store.list_tokens()], ["前哨"])
        for i in range(3):  # 上传令牌不限
            self.store.add_token("upload", "设备%d" % i)
        self.store.revoke_token("前哨")
        new = self.store.add_token("consumer", "前哨-2")  # 吊销了旧的就能发
        self.assertEqual(self.store.check_token("consumer", new), "前哨-2")
        with self.assertRaises(ValueError):
            self.store.add_token("consumer", "前哨-3")

    def test_list_tokens_no_secret(self):
        t = self.store.add_token("consumer", "乙", now=2)
        self.store.add_token("upload", "甲", now=1)
        self.store.revoke_token("甲", now=3)
        lst = self.store.list_tokens()
        self.assertEqual(lst, [{"name": "乙", "kind": "consumer", "created_at": 2, "revoked_at": None},
                               {"name": "甲", "kind": "upload", "created_at": 1, "revoked_at": 3}])  # 按名字排
        for item in lst:
            self.assertEqual(set(item), {"name", "kind", "created_at", "revoked_at"})
        self.assertNotIn(t, repr(lst))
        self.assertNotIn(hashlib.sha256(t.encode()).hexdigest(), repr(lst))

    def test_list_tokens_sorted_by_name(self):
        for n in ("c", "a", "b"):
            self.store.add_token("upload", n)
        self.assertEqual([x["name"] for x in self.store.list_tokens()], ["a", "b", "c"])

    def test_error_text_has_no_token(self):
        t = self.store.add_token("upload", "甲")
        with self.assertRaises(ValueError) as cm:
            self.store.add_token("upload", "甲")
        self.assertNotIn(t, str(cm.exception))


class SourceTest(StoreTestBase):
    def test_sources(self):
        self.store.add_source("家里的 Mac", "https://example.test", "secret-token")
        lst = self.store.list_sources()
        self.assertEqual(lst, [{"name": "家里的 Mac", "url": "https://example.test", "last_run_at": None,
                                "last_ok_at": None, "last_error": None}])
        self.assertNotIn("secret-token", repr(lst))
        self.assertEqual(self.store.pull_targets(),
                         [{"name": "家里的 Mac", "url": "https://example.test", "token": "secret-token"}])
        self.assertEqual(self.store.pull_targets("家里的 Mac")[0]["token"], "secret-token")
        self.assertEqual(self.store.pull_targets("没有"), [])
        self.store.record_pull("家里的 Mac", 100, None)
        self.store.record_pull("家里的 Mac", 200, "令牌不对")
        row = self.store.list_sources()[0]
        self.assertEqual((row["last_run_at"], row["last_ok_at"], row["last_error"]), (200, 100, "令牌不对"))
        self.store.record_pull("家里的 Mac", 300, None)
        row = self.store.list_sources()[0]
        self.assertEqual((row["last_run_at"], row["last_ok_at"], row["last_error"]), (300, 300, None))
        self.assertTrue(self.store.remove_source("家里的 Mac"))
        self.assertFalse(self.store.remove_source("家里的 Mac"))
        self.assertEqual(self.store.list_sources(), [])
        self.assertEqual(self.store.pull_targets(), [])

    def test_source_errors(self):
        self.store.add_source("a", "http://127.0.0.1:8766", "tok-secret-xyz")
        for name, url, token in (("a", "http://x", "tok-secret-xyz"), ("", "http://x", "tok-secret-xyz"),
                                 ("n" * 65, "http://x", "tok-secret-xyz"), ("b", "http://x", ""),
                                 ("b", "", "tok-secret-xyz")):
            with self.subTest((name, url, token)):
                with self.assertRaises(ValueError) as cm:
                    self.store.add_source(name, url, token)
                self.assertNotIn("tok-secret-xyz", str(cm.exception))
        self.store.add_source("n" * 64, "http://x", "t")
        self.assertEqual(len(self.store.list_sources()), 2)

    def test_sources_sorted_and_record_pull_unknown(self):
        for n in ("b", "a"):
            self.store.add_source(n, "http://127.0.0.1:1", "t")
        self.assertEqual([s["name"] for s in self.store.list_sources()], ["a", "b"])
        self.assertEqual([s["name"] for s in self.store.pull_targets()], ["a", "b"])
        self.store.record_pull("没有", 1, None)  # 不存在的源：什么都不发生
        self.assertEqual(self.count("sources"), 2)


class PruneStatsTest(StoreTestBase):
    def test_prune(self):
        a, b = make_envelope(ids=A_IDS), make_envelope(ids=["10000001@chatroom:7", "10000001@chatroom:8"])
        self.store.ingest(a, "x", now=0)
        self.store.ingest(b, "x", now=0)
        self.store.confirm(a["batch_id"], 2, now=0)
        self.assertEqual(self.store.prune(30, now=30 * DAY - 1), 0)
        self.assertEqual(self.store.prune(30, now=30 * DAY), 0)  # 严格早于
        self.assertEqual(self.store.prune(30, now=30 * DAY + 1), 2)
        self.assertEqual(self.rows("SELECT record_id FROM records WHERE body IS NULL ORDER BY record_id"),
                         [(i,) for i in A_IDS])
        self.assertEqual(self.rows("SELECT COUNT(*) FROM records WHERE body IS NOT NULL"), [(2,)])  # B 的
        self.assertEqual(self.store.prune(30, now=30 * DAY + 2), 0)  # 清过的不再算
        # 批次、batch_records、记录 id、delivered_at 都还在
        self.assertEqual((self.count("batches"), self.count("batch_records"), self.count("records")), (2, 4, 4))
        self.assertEqual(self.rows("SELECT COUNT(*) FROM records WHERE delivered_at IS NOT NULL"), [(2,)])
        self.assertEqual(self.store.next_batch(now=30 * DAY + 3)["batch_id"], b["batch_id"])  # 没收下的没动
        # 再推含 A 的记录的批：不算新、不重存正文、不交给前哨
        sub = make_envelope(ids=C_IDS)
        sup = make_envelope(ids=A_IDS + ["10000001@chatroom:9"])
        self.assertEqual(self.store.ingest(sub, "x", now=30 * DAY + 5)[0], 202)
        self.assertEqual(self.store.ingest(sup, "x", now=30 * DAY + 5)[0], 202)
        owned = dict(self.rows("SELECT batch_id, owned FROM batches"))
        self.assertEqual((owned[sub["batch_id"]], owned[sup["batch_id"]]), (0, 1))
        self.assertEqual(self.rows("SELECT COUNT(*) FROM records WHERE body IS NULL"), [(2,)])
        self.store.confirm(b["batch_id"], 2, now=30 * DAY + 6)
        nxt = self.store.next_batch(now=30 * DAY + 7)
        self.assertEqual(nxt["batch_id"], sup["batch_id"])
        self.assertEqual([r["id"] for r in nxt["records"]], ["10000001@chatroom:9"])
        self.store.confirm(sup["batch_id"], 1, now=30 * DAY + 8)
        self.assertIsNone(self.store.next_batch(now=10 ** 10))
        # 被清过正文的批，发端回执仍然是收下
        self.assertEqual(self.store.receipt(a["batch_id"])["status"], "imported")

    def test_prune_given_up(self):
        # 放弃了的批：放弃满 keep_days 天也清；还在排队的不清；清过的不能再重新排队
        a, b = make_envelope(ids=A_IDS), make_envelope(ids=["10000001@chatroom:7"])
        self.store.ingest(a, "x", now=0)
        self.store.ingest(b, "x", now=0)
        with mock.patch.object(store_mod, "MAX_ATTEMPTS", 1):
            self.store.confirm(a["batch_id"], 1, now=10)
        self.assertEqual(self.store.prune(30, now=30 * DAY + 10), 0)  # 严格早于
        self.assertEqual(self.store.prune(30, now=30 * DAY + 11), 2)
        self.assertEqual(self.rows("SELECT record_id FROM records WHERE body IS NULL ORDER BY record_id"),
                         [(i,) for i in A_IDS])
        self.assertEqual(self.rows("SELECT COUNT(*) FROM records WHERE delivered_at IS NOT NULL"), [(0,)])
        self.assertFalse(self.store.given_up_batches()[0]["bodies_kept"])
        with self.assertRaises(ValueError) as cm:
            self.store.requeue(a["batch_id"])
        self.assertIn("prune", str(cm.exception))
        self.assertEqual(self.store.stats()["given_up_batches"], 1)
        self.assertEqual(self.store.next_batch(now=40 * DAY)["batch_id"], b["batch_id"])  # B 没动

    def test_prune_rejects_zero(self):
        for bad in (0, -1, True, 1.5, "30"):
            with self.subTest(bad):
                with self.assertRaises(ValueError):
                    self.store.prune(bad)
        self.assertEqual(self.store.prune(1, now=10), 0)

    def test_prune_default_now(self):
        a = make_envelope(ids=A_IDS)
        self.store.ingest(a, "x", now=1)
        self.store.confirm(a["batch_id"], 2, now=1)  # 1970 年收下的
        self.assertEqual(self.store.prune(30), 2)

    def test_stats(self):
        self.store.add_token("upload", "Ray 的 Mac")
        self.store.add_token("upload", "笔记本")  # 没推过
        self.store.add_source("s", "http://127.0.0.1:1", "secret-token")
        a, b = make_envelope(ids=A_IDS, kind="live"), make_envelope(ids=B_IDS)
        self.store.ingest(a, "Ray 的 Mac", now=100)
        self.store.ingest(make_envelope(ids=A_IDS, seq=5), "Ray 的 Mac", now=150)  # 重发不改最近时间
        self.store.ingest(b, "pull:s", now=200)
        self.store.confirm(a["batch_id"], 2, now=300)
        s = self.store.stats()
        self.assertEqual({k: s[k] for k in ("batches", "waiting_batches", "waiting_records", "given_up_batches",
                                            "given_up_records", "given_up_bad_body", "stored_bodies",
                                            "delivered")},
                         {"batches": 2, "waiting_batches": 1, "waiting_records": 1, "given_up_batches": 0,
                          "given_up_records": 0, "given_up_bad_body": 0, "stored_bodies": 3, "delivered": 2})
        self.assertEqual(s["last_push"], {"Ray 的 Mac": 100})
        self.assertEqual(s["sources"], self.store.list_sources())
        self.assertEqual(set(s), {"batches", "waiting_batches", "waiting_records", "given_up_batches",
                                  "given_up_records", "given_up_bad_body", "stored_bodies",
                                  "delivered", "last_push", "sources"})
        self.assertNotIn("一段文字", repr(s))
        self.assertNotIn("secret-token", repr(s))
        self.assertNotIn("张三", repr(s))

    def test_stats_empty_and_last_push_is_latest(self):
        s = self.store.stats()
        self.assertEqual((s["batches"], s["waiting_batches"], s["waiting_records"], s["stored_bodies"],
                          s["delivered"], s["last_push"], s["sources"]), (0, 0, 0, 0, 0, {}, []))
        self.store.add_token("upload", "甲")
        self.store.ingest(make_envelope(ids=A_IDS), "甲", now=100)
        self.store.ingest(make_envelope(ids=B_IDS), "甲", now=500)
        self.store.ingest(make_envelope(ids=["10000001@chatroom:40"]), "甲", now=300)
        self.assertEqual(self.store.stats()["last_push"], {"甲": 500})


if __name__ == "__main__":
    unittest.main()
