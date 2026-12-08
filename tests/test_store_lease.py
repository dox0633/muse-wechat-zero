"""单元测试：SQLite WAL 队列、Lease 租约锁防重复唤醒、唤醒冷却、连发合并、超时回收与幂等账本。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from muse_wx_zero.store import ZeroStore


class TestStoreAndLease(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ZeroStore(Path(self._tmp.name))
        self.store.touch_heartbeat()

    def tearDown(self):
        self._tmp.cleanup()

    def test_enqueue_dedupe_and_freshest_context_token(self):
        n1 = self.store.enqueue_messages(
            [
                {"message_id": "m1", "from_user_id": "u1", "context_token": "ctx-old", "kind": "text", "text": "第一句", "received_at": 1000},
                {"message_id": "m2", "from_user_id": "u1", "context_token": "ctx-new", "kind": "text", "text": "第二句", "received_at": 1001},
                {"message_id": "m1", "from_user_id": "u1", "context_token": "ctx-dup", "kind": "text", "text": "重复", "received_at": 1002},
            ],
            now=1002,
        )
        self.assertEqual(n1, 2)
        self.assertEqual(self.store.get_freshest_context_token("u1"), "ctx-new")
        self.assertEqual(self.store.inbox_counts()["ready"], 2)

    def test_triple_guard_prevents_duplicate_wakes(self):
        # 1) 刚收到 1 秒：命中连发防抖（burst_debounce），先不唤醒
        self.store.enqueue_messages(
            [{"message_id": "m10", "from_user_id": "u1", "context_token": "c1", "kind": "text", "text": "在吗", "received_at": 2000}],
            now=2000,
        )
        r_debounce = self.store.evaluate_hook(wake_cooldown_secs=90, burst_debounce_secs=2, now=2001)
        self.assertEqual(r_debounce["action"], "silent")
        self.assertEqual(r_debounce["reason"], "burst_debounce")

        # 2) 超过防抖窗（2003s）：精准触发第 1 次 wake
        r_wake = self.store.evaluate_hook(wake_cooldown_secs=90, burst_debounce_secs=2, now=2003)
        self.assertEqual(r_wake["action"], "wake")
        self.assertEqual(r_wake["reason"], "new_wechat_messages")
        self.assertEqual(r_wake["payload"]["count"], 1)

        # 3) 模拟 worker 冷启动慢（5s、10s、30s 后 Hook 再次运行）：冷却锁拦截，0 重复唤醒！
        for t in (2008, 2013, 2033, 2088):
            r_cool = self.store.evaluate_hook(wake_cooldown_secs=90, burst_debounce_secs=2, now=t)
            self.assertEqual(r_cool["action"], "silent")
            self.assertEqual(r_cool["reason"], "wake_cooldown")

        # 4) 认领上 Lease 租约锁后，即使又来新连发消息，Hook 仍返回 silent（由 worker 发送前 peek 合并）
        batch = self.store.claim_ready_batch(lease_secs=300, now=2020)
        self.assertEqual(batch["count"], 1)
        lease_id = batch["lease_id"]
        self.store.enqueue_messages(
            [{"message_id": "m11", "from_user_id": "u1", "context_token": "c2", "kind": "text", "text": "补充一句", "received_at": 2025}],
            now=2025,
        )
        r_leased = self.store.evaluate_hook(wake_cooldown_secs=90, burst_debounce_secs=2, now=2030)
        self.assertEqual(r_leased["action"], "silent")
        self.assertEqual(r_leased["reason"], "worker_leased")

        # 5) 发送前复查 peek：自动合并 m11 并返回最新 context_token
        merged = self.store.peek_and_merge_new(lease_id, lease_secs=300, now=2031)
        self.assertEqual(merged["new_count"], 1)
        self.assertEqual(merged["total_count"], 2)
        self.assertEqual(merged["context_token"], "c2")
        self.assertEqual(merged["combined_text"], "在吗\n补充一句")

        # 6) ack 释放租约后回到 idle
        self.assertEqual(self.store.ack_lease(lease_id, now=2035), 2)
        self.assertEqual(self.store.inbox_counts()["acked"], 2)
        r_idle = self.store.evaluate_hook(wake_cooldown_secs=90, burst_debounce_secs=2, heartbeat_max_age_secs=9999999999, now=2040)
        self.assertEqual(r_idle["action"], "silent")
        self.assertEqual(r_idle["reason"], "idle")

    def test_expired_lease_auto_reclaims_without_dropping(self):
        self.store.enqueue_messages(
            [{"message_id": "m20", "from_user_id": "u1", "context_token": "c1", "kind": "text", "text": "长任务", "received_at": 3000}],
            now=3000,
        )
        batch = self.store.claim_ready_batch(lease_secs=60, now=3005)
        self.assertEqual(batch["count"], 1)

        # 未超时不回收
        self.assertEqual(self.store.reclaim_expired_leases(now=3050), 0)
        # 模拟 worker 崩溃超过 60s 租约，evaluate_hook 自动回收并重新唤醒 1 次
        r = self.store.evaluate_hook(wake_cooldown_secs=90, burst_debounce_secs=0, now=3070)
        self.assertEqual(r["action"], "wake")
        self.assertEqual(r["payload"]["reclaimed"], 1)

    def test_idempotent_send_ledger(self):
        cid1, sent1 = self.store.resolve_send_intent("k-100", "u1")
        self.assertFalse(sent1)
        # 崩溃前未标记 sent：重试必须拿到同一个 client_id
        cid2, sent2 = self.store.resolve_send_intent("k-100", "u1")
        self.assertEqual(cid1, cid2)
        self.assertFalse(sent2)
        # 标记 sent 后再次调用：直接拦截防止双发
        self.store.mark_send_sent("k-100", "svr-999")
        cid3, sent3 = self.store.resolve_send_intent("k-100", "u1")
        self.assertEqual(cid1, cid3)
        self.assertTrue(sent3)

    def test_zero_claim_wake_preclaims_and_hides_secrets(self):
        self.store.enqueue_messages(
            [{"message_id": "z1", "from_user_id": "owner@im.wechat", "context_token": "secret-ctx", "kind": "text", "text": "快回我", "received_at": 4000}],
            now=4000,
        )
        w = self.store.evaluate_hook(
            wake_cooldown_secs=90,
            burst_debounce_secs=0,
            now=4001,
            auto_claim_lease_secs=240,
        )
        self.assertEqual(w["action"], "wake")
        p = w["payload"]
        self.assertTrue(p["preclaimed"])
        self.assertTrue(p["lease_id"].startswith("lease-"))
        self.assertEqual(p["combined_text"], "快回我")
        self.assertFalse(p["truncated"])
        # 安全红线：预认领载荷中绝不暴露 from_user_id / context_token
        self.assertNotIn("from_user_id", p)
        self.assertNotIn("context_token", p)

        # 下一拍必须因 worker_leased 静默，0 重复唤醒
        w2 = self.store.evaluate_hook(
            wake_cooldown_secs=90,
            burst_debounce_secs=0,
            now=4003,
            auto_claim_lease_secs=240,
        )
        self.assertEqual(w2["action"], "silent")
        self.assertEqual(w2["reason"], "worker_leased")

        # get_lease_batch 可完整还原收信人/token/全文
        detail = self.store.get_lease_batch(p["lease_id"])
        self.assertEqual(detail["from_user_id"], "owner@im.wechat")
        self.assertEqual(detail["context_token"], "secret-ctx")
        self.assertEqual(detail["combined_text"], "快回我")

    def test_zero_claim_truncates_oversized_text(self):
        big = "长文本" * 2000
        self.store.enqueue_messages(
            [{"message_id": "z-big", "from_user_id": "u1", "context_token": "c1", "kind": "text", "text": big, "received_at": 5000}],
            now=5000,
        )
        w = self.store.evaluate_hook(burst_debounce_secs=0, now=5001, auto_claim_lease_secs=240, max_inline_chars=200)
        self.assertTrue(w["payload"]["truncated"])
        self.assertLess(len(w["payload"]["combined_text"]), 260)
        full = self.store.get_lease_batch(w["payload"]["lease_id"])
        self.assertEqual(full["combined_text"], big)


if __name__ == "__main__":
    unittest.main()
