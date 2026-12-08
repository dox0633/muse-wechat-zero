"""单元测试：Mock 官方 iLink 协议收发、静默丢发检测、主动推送兜底、AES 加解密与零重扫码迁移。"""

from __future__ import annotations

import base64
import json
import os
import tempfile
import unittest
from pathlib import Path

from muse_wx_zero.ilink import (
    ILinkClient,
    _aes_ecb_decrypt,
    _aes_ecb_encrypt,
    classify_send_response,
    parse_aes_key,
)
from muse_wx_zero.store import ZeroStore


class TestILinkAndMigration(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.store = ZeroStore(self.root / "mwz_data")
        self.store.save_session({"bot_token": "tok-test", "baseurl": "https://ilinkai.weixin.qq.com", "cursor": "cur-0"})
        self.store.save_owner("owner@im.wechat")

    def tearDown(self):
        self._tmp.cleanup()

    def test_aes_roundtrip_and_hex_key_parsing(self):
        key = os.urandom(16)
        b64_raw = base64.b64encode(key).decode("ascii")
        b64_hex = base64.b64encode(key.hex().encode("ascii")).decode("ascii")
        self.assertEqual(parse_aes_key(b64_raw), key)
        self.assertEqual(parse_aes_key(b64_hex), key)
        plain = b"hello muse-wechat-zero " * 37
        ct = _aes_ecb_encrypt(plain, key)
        self.assertEqual(_aes_ecb_decrypt(ct, key), plain)

    def test_silent_send_drop_detection(self):
        # issue #8: code=0 但缺少 message_id 必须判定为 app_error（防静默丢发）
        self.assertEqual(classify_send_response({"ret": 0}, require_message_id=True), "app_error")
        self.assertEqual(classify_send_response({"code": 0, "message_id": "mid-1"}, require_message_id=True), "ok")
        self.assertEqual(classify_send_response({"code": -14}, require_message_id=True), "token_expired")

    def test_poll_allowlist_and_unknown_sender(self):
        def fake_http(method, url, body, headers, timeout):
            return {
                "code": 0,
                "get_updates_buf": "cur-1",
                "msgs": [
                    {
                        "message_id": "101",
                        "message_type": 1,
                        "from_user_id": "stranger@im.wechat",
                        "context_token": "stranger-ctx",
                        "item_list": [{"type": 1, "text_item": {"text": "放我进白名单"}}],
                    },
                    {
                        "message_id": "102",
                        "message_type": 1,
                        "from_user_id": "owner@im.wechat",
                        "context_token": "owner-ctx-1",
                        "item_list": [{"type": 1, "text_item": {"text": "帮我查状态"}}],
                    },
                ],
            }

        client = ILinkClient(self.store, http_request=fake_http)
        res = client.poll_once(download_media=False)
        self.assertTrue(res["ok"])
        self.assertEqual(res["enqueued"], 1)
        self.assertEqual(self.store.load_session()["cursor"], "cur-1")
        unknown = json.loads(self.store.unknown_senders_path.read_text(encoding="utf-8"))
        self.assertIn("stranger@im.wechat", unknown)
        batch = self.store.claim_ready_batch()
        self.assertEqual(batch["combined_text"], "帮我查状态")

    def test_proactive_tokenless_fallback_and_idempotency(self):
        self.store.upsert_contact("owner@im.wechat", context_token="expired-ctx")
        calls = []

        def fake_http(method, url, body, headers, timeout):
            calls.append(body["msg"].get("context_token"))
            if len(calls) == 1:
                return {"code": 0, "ret": -2, "errmsg": "prepare failed: expired"}
            return {"code": 0, "ret": 0, "message_id": "mid-push-1"}

        client = ILinkClient(self.store, http_request=fake_http)
        r1 = client.send_proactive(None, "早上好，今日汇总", idem_key="push-daily-1")
        self.assertTrue(r1["ok"])
        self.assertEqual(r1["status"], "PROACTIVE_OK")
        self.assertEqual(calls, ["expired-ctx", None])

        # 同一 idem_key 再次推送必须被账本直接幂等拦截，不再发网络请求
        r2 = client.send_proactive(None, "早上好，今日汇总", idem_key="push-daily-1")
        self.assertTrue(r2["ok"])
        self.assertEqual(r2["status"], "SEND_ALREADY_SENT")
        self.assertEqual(len(calls), 2)

    def test_code_minus_14_stale_window_then_expired(self):
        client = ILinkClient(self.store)
        self.assertEqual(client.handle_code_minus_14(now=10000), "TOKEN_STALE")
        self.assertEqual(client.handle_code_minus_14(now=11800), "TOKEN_STALE")
        self.assertEqual(client.handle_code_minus_14(now=13700), "TOKEN_EXPIRED")
        alert = self.store.get_kv("daemon_alert")
        self.assertEqual(alert["kind"], "token_expired")

    def test_migrate_from_legacy_zero_rescan(self):
        old_dir = self.root / "old_legacy_data"
        old_dir.mkdir()
        (old_dir / "session.json").write_text(
            json.dumps({"bot_token": "tok-legacy", "baseurl": "https://ilinkai.weixin.qq.com", "cursor": "cur-99", "login_at": 1700000000}),
            encoding="utf-8",
        )
        (old_dir / "owner.json").write_text(
            json.dumps({"owner_id": "boss@im.wechat", "owner_ids": ["boss@im.wechat"]}),
            encoding="utf-8",
        )
        (old_dir / "contacts.json").write_text(
            json.dumps({"boss@im.wechat": {"context_token": "ctx-legacy", "updated_at": 1700000100, "typing_ticket": "tik-1"}}),
            encoding="utf-8",
        )
        (old_dir / "seen_ids.json").write_text(json.dumps(["old-1", "old-2", "old-3"]), encoding="utf-8")

        fresh_store = ZeroStore(self.root / "migrated_data")
        rep = fresh_store.migrate_from_legacy(old_dir)
        self.assertEqual(len(rep["imported"]), 4)
        self.assertEqual(fresh_store.load_session()["bot_token"], "tok-legacy")
        self.assertEqual(fresh_store.load_session()["cursor"], "cur-99")
        self.assertEqual(fresh_store.primary_owner_id(), "boss@im.wechat")
        self.assertEqual(fresh_store.get_freshest_context_token("boss@im.wechat"), "ctx-legacy")
        self.assertTrue(fresh_store.is_seen("old-2"))


if __name__ == "__main__":
    unittest.main()
