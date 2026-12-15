"""store 核心的测试：建库、幂等收批次、回执、前哨取。每个测试用临时目录里的新库。"""
from __future__ import annotations

import json
import os
import sqlite3
import stat
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path

from tests.helpers import make_envelope, make_record
from weimporter import store as store_mod
from weimporter.store import RETRY_SEC, Store

A_IDS = ["10000001@chatroom:1", "10000001@chatroom:2"]
B_IDS = ["10000001@chatroom:2", "10000001@chatroom:3"]
C_IDS = ["10000001@chatroom:1"]


class StoreTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = Path(self._tmp.name) / "weimporter.sqlite3"
        self.store = Store(self.path)

    def rows(self, sql, args=()):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute(sql, args).fetchall()

    def count(self, table):
        return self.rows("SELECT COUNT(*) FROM %s" % table)[0][0]


class StoreCoreTest(StoreTestBase):
    def test_db_permissions(self):
        self.assertEqual(stat.S_IMODE(os.stat(self.path).st_mode), 0o600)
        nested = Path(self._tmp.name) / "新目录" / "runtime"
        s = Store(nested / "w.sqlite3")
        self.assertEqual(stat.S_IMODE(os.stat(nested).st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(os.stat(nested / "w.sqlite3").st_mode), 0o600)
        s.ingest(make_envelope(), "x", now=1)  # 写过之后 wal / shm 也不能比库宽松
        for suffix in ("-wal", "-shm"):
            p = Path(str(nested / "w.sqlite3") + suffix)
            if p.exists():
                self.assertEqual(stat.S_IMODE(os.stat(p).st_mode) & 0o077, 0)

    def test_existing_parent_dir_untouched(self):
        os.chmod(self._tmp.name, 0o755)
        Store(Path(self._tmp.name) / "other.sqlite3")
        self.assertEqual(stat.S_IMODE(os.stat(self._tmp.name).st_mode), 0o755)

    def test_wal_and_reopen(self):
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        self.store.ingest(make_envelope(), "x", now=1)
        again = Store(self.path)  # 重开不报错、不丢数据
        self.assertEqual(again.receipt(make_envelope()["batch_id"])["total"], 2)

    def test_default_db_path(self):
        self.assertEqual(store_mod.DEFAULT_DB.name, "weimporter.sqlite3")
        self.assertEqual(store_mod.DEFAULT_DB.parent.name, "runtime")
        self.assertEqual(RETRY_SEC, 900)

    def test_ingest_new(self):
        env = make_envelope()
        st, r = self.store.ingest(env, "Ray 的 Mac", now=100)
        self.assertEqual((st, r), (202, {"batch_id": env["batch_id"], "total": 2,
                                         "imported": 0, "status": "received"}))
        row = self.rows("SELECT source_id, schema, kind, grp, seq, total, origin, received_at,"
                        " owned, confirmed, retry_at, done_at FROM batches")
        self.assertEqual(row, [("wechat-05ff5a4fa2a2", "wechat-message/1", "live",
                                '{"id":"8f7a0b44","name":"情报"}', 1, 2, "Ray 的 Mac", 100,
                                2, 0, 0, None)])
        # 正文原样序列化：不转义非 ASCII、紧凑分隔、不删字段
        bodies = [json.loads(b) for (b,) in self.rows("SELECT body FROM records ORDER BY record_id")]
        self.assertEqual(bodies, env["records"])
        raw = self.rows("SELECT body FROM records")[0][0]
        self.assertIn("一段文字", raw)
        self.assertNotIn(", ", raw)
        self.assertNotIn(": ", raw)

    def test_resend_same_receipt_one_row(self):
        env = make_envelope()
        first = self.store.ingest(env, "a", now=100)
        again = self.store.ingest(env, "a", now=200)
        self.assertEqual(first, again)
        self.assertEqual(self.count("batches"), 1)
        self.assertEqual(self.count("records"), 2)
        self.assertEqual(self.count("batch_records"), 2)

    def test_resend_different_seq_kind_group_keeps_first(self):
        env = make_envelope()
        self.store.ingest(env, "设备甲", now=100)
        env2 = make_envelope(seq=9, kind="manual")
        env2["group"] = {"id": "manual", "name": "手动发送"}
        st, r = self.store.ingest(env2, "设备乙", now=300)
        self.assertEqual((st, r["status"], r["total"]), (202, "received", 2))
        row = self.rows("SELECT seq, kind, grp, origin, received_at FROM batches")
        self.assertEqual(row, [(1, "live", '{"id":"8f7a0b44","name":"情报"}', "设备甲", 100)])

    def test_resend_changed_record_content_not_overwritten(self):
        env = make_envelope()
        self.store.ingest(env, "a", now=100)
        env2 = make_envelope(records=[make_record(rid, ts=1797133263 + 60 * i, text="改过的字")
                                      for i, rid in enumerate(
                                          ("10000001@chatroom:1024", "10000001@chatroom:2048"))])
        self.assertEqual(env2["batch_id"], env["batch_id"])
        st, _ = self.store.ingest(env2, "a", now=200)
        self.assertEqual(st, 202)
        bodies = [json.loads(b) for (b,) in self.rows("SELECT body FROM records ORDER BY record_id")]
        self.assertEqual(bodies, env["records"])

    def test_test_batch_not_stored(self):
        env = make_envelope(ids=["test:abcdef123456"], source_id="wechat-test", kind="test", seq=0)
        st, r = self.store.ingest(env, "x")
        self.assertEqual(st, 202)
        self.assertEqual(r, {"batch_id": env["batch_id"], "total": 1, "imported": 0, "status": "test"})
        for t in ("batches", "records", "batch_records"):
            self.assertEqual(self.count(t), 0)
        self.assertIsNone(self.store.next_batch())
        self.assertIsNone(self.store.receipt(env["batch_id"]))

    def test_envelope_errors_pass_through(self):
        bad400 = make_envelope()
        bad400["seq"] = True
        bad422 = make_envelope()
        bad422["schema"] = "wechat-message/2"
        bad409 = make_envelope()
        bad409["records"][0]["id"] = "10000001@chatroom:9999"
        for env, want in ((bad400, 400), (bad422, 422), (bad409, 409), ([1], 400)):
            with self.subTest(want):
                st, r = self.store.ingest(env, "x", now=1)
                self.assertEqual(st, want)
                self.assertEqual(list(r), ["error"])
                self.assertTrue(r["error"])
        self.assertEqual(self.store.ingest(bad409, "x")[1], {"error": "batch_id 和内容对不上"})
        for t in ("batches", "records", "batch_records"):
            self.assertEqual(self.count(t), 0)

    def test_overlapping_batches_owned(self):
        a, b, c = (make_envelope(ids=ids, seq=i) for i, ids in enumerate((A_IDS, B_IDS, C_IDS)))
        for env in (a, b, c):
            self.assertEqual(self.store.ingest(env, "x", now=10)[0], 202)
        owned = dict(self.rows("SELECT batch_id, owned FROM batches"))
        self.assertEqual((owned[a["batch_id"]], owned[b["batch_id"]], owned[c["batch_id"]]), (2, 1, 0))
        done = dict(self.rows("SELECT batch_id, done_at FROM batches"))
        self.assertIsNone(done[a["batch_id"]])
        self.assertIsNone(done[b["batch_id"]])
        self.assertEqual(done[c["batch_id"]], 10)
        self.assertEqual(self.count("batch_records"), 5)  # 重复的也记
        self.assertEqual(self.count("records"), 3)
        owners = dict(self.rows("SELECT record_id, owner_batch FROM records"))
        self.assertEqual(owners["10000001@chatroom:2"], a["batch_id"])  # 先到的拥有
        # 全是重复的批：发端回执 total 是 1、imported 跟着拥有者变
        self.assertEqual(self.store.receipt(c["batch_id"]),
                         {"batch_id": c["batch_id"], "total": 1, "imported": 0, "status": "received"})
        self.store.confirm(a["batch_id"], 2, now=20)
        self.assertEqual(self.store.receipt(c["batch_id"]),
                         {"batch_id": c["batch_id"], "total": 1, "imported": 1, "status": "imported"})
        self.assertEqual(self.store.next_batch(now=30)["batch_id"], b["batch_id"])
        self.store.confirm(b["batch_id"], 1, now=30)
        self.assertIsNone(self.store.next_batch(now=10 ** 9))  # C 从来没被给过

    def test_next_order_and_content(self):
        recs = [make_record("10000001@chatroom:1", ts=300), make_record("10000001@chatroom:3", ts=100),
                make_record("10000001@chatroom:2", ts=100)]
        a = make_envelope(records=recs, seq=7)
        b = make_envelope(ids=B_IDS, seq=8)  # B 的记录全被 A 拥有，B 自己 owned 为 0
        self.store.ingest(a, "x", now=500)
        self.store.ingest(b, "x", now=600)
        n = self.store.next_batch(now=700)
        self.assertEqual([r["id"] for r in n["records"]],
                         ["10000001@chatroom:2", "10000001@chatroom:3", "10000001@chatroom:1"])
        self.assertEqual(n["records"], [recs[2], recs[1], recs[0]])
        self.assertEqual({k: v for k, v in n.items() if k != "records"},
                         {"batch_id": a["batch_id"], "source_id": "wechat-05ff5a4fa2a2",
                          "schema": "wechat-message/1", "kind": "live",
                          "group": {"id": "8f7a0b44", "name": "情报"}, "seq": 7,
                          "received_at": 500, "total": 3})
        self.assertEqual(self.store.next_batch(now=701)["batch_id"], a["batch_id"])  # 没回报还是 A

    def test_next_only_owned_records(self):
        a = make_envelope(ids=A_IDS)
        b = make_envelope(ids=B_IDS)
        self.store.ingest(a, "x", now=1)
        self.store.ingest(b, "x", now=2)
        self.store.confirm(a["batch_id"], 2, now=3)
        n = self.store.next_batch(now=4)
        self.assertEqual(n["batch_id"], b["batch_id"])
        self.assertEqual([r["id"] for r in n["records"]], ["10000001@chatroom:3"])
        self.assertEqual(n["total"], 1)

    def test_next_empty(self):
        self.assertIsNone(self.store.next_batch())

    def test_confirm_full(self):
        a, b = make_envelope(ids=A_IDS), make_envelope(ids=B_IDS)
        self.store.ingest(a, "x", now=1)
        self.store.ingest(b, "x", now=2)
        self.assertEqual(self.store.confirm(a["batch_id"], 2, now=50),
                         (200, {"batch_id": a["batch_id"], "total": 2, "imported": 2, "status": "imported"}))
        self.assertEqual(self.store.next_batch(now=51)["batch_id"], b["batch_id"])
        delivered = dict(self.rows("SELECT record_id, delivered_at FROM records"))
        self.assertEqual(delivered, {"10000001@chatroom:1": 50, "10000001@chatroom:2": 50,
                                     "10000001@chatroom:3": None})
        self.assertEqual(self.rows("SELECT done_at FROM batches WHERE batch_id=?", (a["batch_id"],)),
                         [(50,)])
        self.assertEqual(self.store.receipt(b["batch_id"]),
                         {"batch_id": b["batch_id"], "total": 2, "imported": 1, "status": "pending"})

    def test_confirm_partial_retry(self):
        a = make_envelope(ids=A_IDS)
        self.store.ingest(a, "x", now=1)
        self.assertEqual(self.store.confirm(a["batch_id"], 1, now=1000),
                         (200, {"batch_id": a["batch_id"], "total": 2, "imported": 1, "status": "pending"}))
        self.assertIsNone(self.store.next_batch(now=1000 + RETRY_SEC - 1))
        self.assertEqual(self.store.next_batch(now=1000 + RETRY_SEC)["batch_id"], a["batch_id"])
        st, r = self.store.confirm(a["batch_id"], 0, now=2000)  # 进度只往前走
        self.assertEqual((st, r["imported"], r["status"]), (200, 1, "pending"))
        self.assertEqual(self.rows("SELECT confirmed, retry_at, done_at FROM batches"),
                         [(1, 2000 + RETRY_SEC, None)])
        # 部分确认不给记录记 delivered_at
        self.assertEqual(self.rows("SELECT COUNT(*) FROM records WHERE delivered_at IS NOT NULL"), [(0,)])
        # 之后补齐
        self.assertEqual(self.store.confirm(a["batch_id"], 2, now=3000)[1]["status"], "imported")
        self.assertIsNone(self.store.next_batch(now=10 ** 9))

    def test_confirm_errors(self):
        a = make_envelope(ids=A_IDS)
        self.store.ingest(a, "x", now=1)
        self.assertEqual(self.store.confirm("0" * 64, 0), (404, {"error": "没有这一批"}))
        for bad in (3, -1):
            with self.subTest(bad):
                self.assertEqual(self.store.confirm(a["batch_id"], bad),
                                 (400, {"error": "imported 超出范围"}))
        self.assertEqual(self.rows("SELECT confirmed, retry_at, done_at FROM batches"), [(0, 0, None)])

    def test_confirm_uses_owned_not_total(self):
        a, b = make_envelope(ids=A_IDS), make_envelope(ids=B_IDS)
        self.store.ingest(a, "x", now=1)
        self.store.ingest(b, "x", now=2)  # B.total 2、B.owned 1
        self.assertEqual(self.store.confirm(b["batch_id"], 2)[0], 400)
        st, r = self.store.confirm(b["batch_id"], 1, now=5)
        self.assertEqual((st, r), (200, {"batch_id": b["batch_id"], "total": 1,
                                         "imported": 1, "status": "imported"}))

    def test_confirm_done_again_is_noop(self):
        a = make_envelope(ids=A_IDS)
        self.store.ingest(a, "x", now=1)
        self.store.confirm(a["batch_id"], 2, now=10)
        st, r = self.store.confirm(a["batch_id"], 1, now=99)
        self.assertEqual((st, r["imported"], r["status"]), (200, 2, "imported"))
        self.assertEqual(self.rows("SELECT done_at, retry_at FROM batches"), [(10, 0)])
        self.assertEqual(self.rows("SELECT DISTINCT delivered_at FROM records"), [(10,)])

    def test_concurrent_same_batch(self):
        rounds = 15
        stores = [Store(self.path), Store(self.path)]
        results, errors = {}, []
        for i in range(rounds):
            env = make_envelope(ids=["10000001@chatroom:%d" % (i * 2), "10000001@chatroom:%d" % (i * 2 + 1)])
            barrier = threading.Barrier(2)
            out = [None, None]

            def work(k, env=env, barrier=barrier, out=out):
                try:
                    barrier.wait(5)
                    out[k] = stores[k].ingest(env, "dev%d" % k, now=100 + k)
                except BaseException as e:  # 线程里的异常要带回主线程
                    errors.append(repr(type(e)))

            ts = [threading.Thread(target=work, args=(k,)) for k in (0, 1)]
            for t in ts:
                t.start()
            for t in ts:
                t.join(20)
            results[i] = (env, out)
        self.assertEqual(errors, [])
        for i, (env, out) in results.items():
            want = (202, {"batch_id": env["batch_id"], "total": 2, "imported": 0, "status": "received"})
            self.assertEqual(out[0], want)
            self.assertEqual(out[1], want)
        self.assertEqual(self.count("batches"), rounds)
        self.assertEqual(self.count("records"), rounds * 2)
        self.assertEqual(self.rows("SELECT DISTINCT owned FROM batches"), [(2,)])

    def test_ingest_waits_for_write_lock_then_sees_existing_batch(self):
        # 确定性地证明 ingest 的写路径是 BEGIN IMMEDIATE 串行：
        # 别的连接先拿到写锁并写入同一批；ingest 此时在 BEGIN 处等，放锁后看到已有这一批，不重复写、不报错。
        env = make_envelope(ids=A_IDS)
        other = Store(self.path)
        got = []
        with closing(sqlite3.connect(self.path, isolation_level=None, timeout=5)) as db:
            db.execute("BEGIN IMMEDIATE")
            t = threading.Thread(target=lambda: got.append(other.ingest(env, "乙", now=200)))
            t.start()
            t.join(0.5)
            self.assertTrue(t.is_alive())  # 在等锁
            db.execute("INSERT INTO batches (batch_id, source_id, schema, kind, grp, seq, total, origin,"
                       " received_at, owned) VALUES (?, 'wechat-05ff5a4fa2a2', 'wechat-message/1', 'live',"
                       " '{}', 1, 2, '甲', 100, 2)", (env["batch_id"],))
            for rec in env["records"]:
                db.execute("INSERT INTO records (source_id, record_id, owner_batch, timestamp, body)"
                           " VALUES ('wechat-05ff5a4fa2a2', ?, ?, ?, '{}')",
                           (rec["id"], env["batch_id"], rec["timestamp"]))
                db.execute("INSERT INTO batch_records VALUES (?, ?)", (env["batch_id"], rec["id"]))
            db.execute("COMMIT")
        t.join(10)
        self.assertFalse(t.is_alive())
        self.assertEqual(got, [(202, {"batch_id": env["batch_id"], "total": 2,
                                      "imported": 0, "status": "received"})])
        self.assertEqual((self.count("batches"), self.count("records"), self.count("batch_records")), (1, 2, 2))
        self.assertEqual(self.rows("SELECT origin FROM batches"), [("甲",)])

    def test_failed_write_rolls_back(self):
        with self.assertRaises(RuntimeError):
            with self.store._tx() as db:
                db.execute("INSERT INTO batch_records VALUES ('x', 'y')")
                raise RuntimeError("中途出错")
        self.assertEqual(self.count("batch_records"), 0)

    def test_receipt_unknown(self):
        self.assertIsNone(self.store.receipt("0" * 64))

    def test_status_rule(self):
        s = store_mod.status_of
        self.assertEqual([s(0, 3), s(1, 3), s(2, 3), s(3, 3)], ["received", "pending", "pending", "imported"])
        self.assertEqual(s(0, 0), "imported")  # 全是重复的批：没有要交的，算收全


if __name__ == "__main__":
    unittest.main()
