"""envelope 的测试：协议 3.1 复算、格式 400、schema 422、复算不对 409。"""
from __future__ import annotations

import copy
import unittest

from tests.helpers import make_envelope, make_record
from weimporter import taipei
from weimporter.envelope import SCHEMA, EnvelopeError, check, record_batch_id

B0 = "b0b4b172b8727c4a5b11f00fc267b723ce15278bc2c3be37de4ca69da2d68da2"


class EnvelopeTest(unittest.TestCase):
    def test_protocol_example(self):  # 协议 3.1 的可复算例子
        self.assertEqual(record_batch_id(SCHEMA, "wechat-05ff5a4fa2a2",
                                         ["10000001@chatroom:2048", "10000001@chatroom:1024"]), B0)
        self.assertEqual(make_envelope()["batch_id"], B0)

    def test_string_sort_not_numeric(self):  # "…:1024" 排在 "…:900" 前面
        a = record_batch_id(SCHEMA, "s", ["c:900", "c:1024"])
        b = record_batch_id(SCHEMA, "s", ["c:1024", "c:900"])
        self.assertEqual(a, b)
        env = make_envelope(ids=["c:900", "c:1024"], source_id="s")
        self.assertEqual(env["batch_id"], a)
        check(env)

    def test_non_ascii_ids(self):  # id 含「测试群」，不转义非 ASCII
        env = make_envelope(ids=["测试群@chatroom:1", "测试群@chatroom:2"])
        check(env)
        self.assertEqual(env["batch_id"],
                         record_batch_id(SCHEMA, "wechat-05ff5a4fa2a2", ["测试群@chatroom:2", "测试群@chatroom:1"]))

    def test_valid_passes(self):
        check(make_envelope())
        env = make_envelope()
        env["future_key"] = {"a": 1}  # 多出来的信封键不管
        env["records"][0]["extra"] = [1]
        check(env)

    def test_test_kind_is_not_checked_here(self):  # test 批在 envelope 眼里和别的批一样
        check(make_envelope(ids=["test:abcdef123456"], source_id="wechat-test", kind="test", seq=0))

    def test_400_cases(self):
        def mut(f):
            env = make_envelope()
            f(env)
            return env

        def setk(k, v):
            return lambda e: e.__setitem__(k, v)

        def delk(k):
            return lambda e: e.pop(k)

        def rec(f):
            return lambda e: f(e["records"][0])

        cases = {
            "不是 dict（列表）": [1, 2],
            "不是 dict（None）": None,
            "不是 dict（字符串）": "{}",
            "缺 schema": mut(delk("schema")),
            "schema 不是字符串": mut(setk("schema", 1)),
            "batch_id 大写": mut(setk("batch_id", B0.upper())),
            "batch_id 63 位": mut(setk("batch_id", B0[:63])),
            "batch_id 65 位": mut(setk("batch_id", B0 + "0")),
            "batch_id 缺失": mut(delk("batch_id")),
            "batch_id 不是字符串": mut(setk("batch_id", 123)),
            "batch_id 带换行": mut(setk("batch_id", B0 + "\n")),
            "seq 是 True": mut(setk("seq", True)),
            "seq 是 -1": mut(setk("seq", -1)),
            "seq 是 2**63": mut(setk("seq", 2 ** 63)),
            "seq 是字符串": mut(setk("seq", "1")),
            "seq 是浮点": mut(setk("seq", 1.0)),
            "seq 缺失": mut(delk("seq")),
            "source_id 空": mut(setk("source_id", "")),
            "source_id 129 个字符": mut(setk("source_id", "a" * 129)),
            "source_id 含空格": mut(setk("source_id", "a b")),
            "source_id 含中文": mut(setk("source_id", "来源")),
            "source_id 不是字符串": mut(setk("source_id", 5)),
            "source_id 带换行": mut(setk("source_id", "abc\n")),
            "kind 空": mut(setk("kind", "")),
            "kind 33 个字符": mut(setk("kind", "k" * 33)),
            "kind 不是字符串": mut(setk("kind", 1)),
            "group 不是对象": mut(setk("group", "情报")),
            "group 缺失": mut(delk("group")),
            "group.name 不是字符串": mut(setk("group", {"id": "g", "name": 1})),
            "group.id 不是字符串": mut(setk("group", {"id": 1, "name": "n"})),
            "records 空": mut(setk("records", [])),
            "records 101 条": mut(lambda e: e.__setitem__(
                "records", [make_record("c:%d" % i) for i in range(101)])),
            "records 不是列表": mut(setk("records", {"a": 1})),
            "records 缺失": mut(delk("records")),
            "记录不是对象": mut(lambda e: e["records"].__setitem__(0, "x")),
            "记录 id 空": mut(rec(lambda r: r.__setitem__("id", ""))),
            "记录 id 257 个字符": mut(rec(lambda r: r.__setitem__("id", "i" * 257))),
            "记录 id 不是字符串": mut(rec(lambda r: r.__setitem__("id", 7))),
            "记录 id 缺失": mut(rec(lambda r: r.pop("id"))),
            "timestamp 是 True": mut(rec(lambda r: r.__setitem__("timestamp", True))),
            "timestamp 是 1.5": mut(rec(lambda r: r.__setitem__("timestamp", 1.5))),
            "timestamp 缺失": mut(rec(lambda r: r.pop("timestamp"))),
            "timestamp 超出 64 位": mut(rec(lambda r: r.__setitem__("timestamp", 2 ** 63))),
            "chat 缺失": mut(rec(lambda r: r.pop("chat"))),
            "chat 不是对象": mut(rec(lambda r: r.__setitem__("chat", "c"))),
            "chat.id 不是字符串": mut(rec(lambda r: r["chat"].__setitem__("id", 1))),
            "chat.id 缺失": mut(rec(lambda r: r["chat"].pop("id"))),
            "记录 schema 不是字符串": mut(rec(lambda r: r.__setitem__("schema", 1))),
            "记录 schema 缺失": mut(rec(lambda r: r.pop("schema"))),
            "同一批 id 重复": mut(lambda e: e["records"].append(copy.deepcopy(e["records"][0]))),
            "含无法编码的字符": mut(rec(lambda r: r.__setitem__("text", "\ud800"))),
        }
        for name, env in cases.items():
            with self.subTest(name):
                with self.assertRaises(EnvelopeError) as cm:
                    check(env)
                self.assertEqual(cm.exception.status, 400)
                self.assertTrue(cm.exception.message)

    def test_400_seq_boundaries_ok(self):
        for seq in (0, 2 ** 63 - 1):
            env = make_envelope(seq=seq)
            check(env)

    def test_100_records_ok(self):
        env = make_envelope(ids=["c:%d" % i for i in range(100)])
        check(env)

    def test_422_unknown_schema(self):  # 即使别的字段全不对，也先报 422
        env = make_envelope()
        env["schema"] = "wechat-message/2"
        with self.assertRaises(EnvelopeError) as cm:
            check(env)
        self.assertEqual(cm.exception.status, 422)
        with self.assertRaises(EnvelopeError) as cm:
            check({"schema": "wechat-message/2", "batch_id": "x", "seq": "x", "records": 3})
        self.assertEqual(cm.exception.status, 422)

    def test_422_record_schema_mismatch(self):
        env = make_envelope()
        env["records"][1]["schema"] = "wechat-message/2"
        with self.assertRaises(EnvelopeError) as cm:
            check(env)
        self.assertEqual(cm.exception.status, 422)

    def test_400_beats_422_record_mismatch(self):  # 格式错先于记录 schema 不一致
        env = make_envelope()
        env["records"][0]["schema"] = "wechat-message/2"
        env["records"][1]["chat"] = "x"
        with self.assertRaises(EnvelopeError) as cm:
            check(env)
        self.assertEqual(cm.exception.status, 400)

    def test_409_recompute_mismatch(self):
        env = make_envelope()
        env["records"][0]["id"] = "10000001@chatroom:9999"
        with self.assertRaises(EnvelopeError) as cm:
            check(env)
        self.assertEqual(cm.exception.status, 409)
        self.assertEqual(cm.exception.message, "batch_id 和内容对不上")
        env = make_envelope()
        env["source_id"] = "wechat-other"
        with self.assertRaises(EnvelopeError) as cm:
            check(env)
        self.assertEqual(cm.exception.status, 409)

    def test_409_after_422(self):  # 记录 schema 不一致（422）先于复算（409）
        env = make_envelope()
        env["records"][0]["schema"] = "wechat-message/2"
        env["records"][0]["id"] = "x:1"
        with self.assertRaises(EnvelopeError) as cm:
            check(env)
        self.assertEqual(cm.exception.status, 422)

    def test_error_message_has_no_content(self):  # 报错里不出现记录内容
        env = make_envelope()
        env["records"][0]["timestamp"] = True
        env["records"][0]["text"] = "秘密正文"
        env["records"][0]["id"] = "秘密id"
        with self.assertRaises(EnvelopeError) as cm:
            check(env)
        self.assertNotIn("秘密", cm.exception.message)
        self.assertNotIn("秘密", str(cm.exception))

    def test_taipei(self):
        self.assertEqual(taipei(1797133263), "2026-12-13 11:41:03")
        self.assertEqual(taipei(None), "—")


if __name__ == "__main__":
    unittest.main()
