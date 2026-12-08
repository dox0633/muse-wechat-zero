"""单元测试：CLI 全指令链路、doctor 自检与 muse-hook.sh 换行/语法安全校验。"""

from __future__ import annotations

import http.client
import io
import json
import ssl
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from muse_wx_zero.cli import main
from muse_wx_zero.daemon import _is_normal_poll_reset, _sleep_with_heartbeat
from muse_wx_zero.store import ZeroStore


class TestCliAndHookContract(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmp.name) / "data"
        self.store = ZeroStore(self.data_dir)
        self.store.touch_heartbeat()

    def tearDown(self):
        self._tmp.cleanup()

    def _run_cli(self, *args: str) -> tuple[int, dict]:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--data-dir", str(self.data_dir), *args])
        return rc, json.loads(buf.getvalue())

    def test_cli_hook_claim_peek_ack_flow(self):
        self.store.enqueue_messages(
            [{"message_id": "cli-1", "from_user_id": "u1", "context_token": "c1", "kind": "text", "text": "查一下进度", "received_at": 1}],
            now=1,
        )
        rc, h1 = self._run_cli("hook-check", "--cooldown", "90", "--debounce", "0")
        self.assertEqual(rc, 0)
        self.assertEqual(h1["action"], "wake")

        # 冷却期内第二次 hook-check 必须静默
        rc2, h2 = self._run_cli("hook-check", "--cooldown", "90", "--debounce", "0")
        self.assertEqual(rc2, 0)
        self.assertEqual(h2["action"], "silent")
        self.assertEqual(h2["reason"], "wake_cooldown")

        # claim -> peek -> ack
        rc3, claimed = self._run_cli("inbox", "claim", "--lease", "300")
        self.assertEqual(rc3, 0)
        self.assertEqual(claimed["count"], 1)
        lid = claimed["lease_id"]

        rc4, peeked = self._run_cli("inbox", "peek", lid)
        self.assertEqual(rc4, 0)
        self.assertEqual(peeked["new_count"], 0)

        rc5, acked = self._run_cli("inbox", "ack", lid)
        self.assertEqual(rc5, 0)
        self.assertEqual(acked["acked_rows"], 1)

    def test_hook_shell_script_uses_lf_and_valid_contract(self):
        hook_path = Path(__file__).resolve().parent.parent / "hooks" / "muse-hook.sh"
        raw = hook_path.read_bytes()
        self.assertNotIn(b"\r\n", raw, "muse-hook.sh 必须使用纯 Unix LF 换行，防止在 Linux Muse VM 报 ^M 错")
        txt = raw.decode("utf-8")
        self.assertIn("HATCH_HOOK_RUNTIME", txt)
        self.assertIn("evaluate_hook", txt)
        self.assertIn("start_daemon_background", txt)
        # 严禁在可执行代码中出现 Bash 参数展开直接嵌花括号导致尾部多拼 `}` 的 Bug
        code_lines = [ln for ln in txt.splitlines() if not ln.lstrip().startswith("#")]
        code_body = "\n".join(code_lines)
        self.assertNotIn(":-{}}", code_body, "禁止在 Bash 参数展开中直接写 :-{}}，会导致非法 JSON")

    def test_sleep_with_heartbeat_ticks_and_honors_stop(self):
        ticks = []
        orig_touch = self.store.touch_heartbeat

        def _spy_touch():
            ticks.append(1)
            return orig_touch()

        self.store.touch_heartbeat = _spy_touch  # type: ignore[method-assign]
        _sleep_with_heartbeat(self.store, seconds=0.14, should_stop=lambda: False, tick_secs=0.05)
        self.assertGreaterEqual(len(ticks), 2, "长退避休眠期间必须分段刷新心跳")

        # 提前停止应立即中断，不刷新多余心跳
        ticks.clear()
        _sleep_with_heartbeat(self.store, seconds=10.0, should_stop=lambda: True, tick_secs=0.05)
        self.assertEqual(len(ticks), 0)

    def test_doctor_offline_degraded_without_daemon(self):
        rc, doc = self._run_cli("doctor")
        self.assertEqual(rc, 1)
        self.assertEqual(doc["verdict"], "DEGRADED")
        self.assertFalse(doc["has_token"])

    def test_normal_poll_reset_avoids_backoff_storm(self):
        self.assertTrue(_is_normal_poll_reset(TimeoutError("timed out"), 18.0))
        self.assertTrue(_is_normal_poll_reset(ssl.SSLError("The read operation timed out"), 18.0))
        self.assertTrue(_is_normal_poll_reset(http.client.RemoteDisconnected("closed"), 18.5))
        self.assertTrue(_is_normal_poll_reset(http.client.IncompleteRead(b""), 12.0))
        # 刚发起不到 1 秒的瞬断应视为真实网络故障，不误判为正常重置
        self.assertFalse(_is_normal_poll_reset(http.client.RemoteDisconnected("closed"), 0.4))
        self.assertFalse(_is_normal_poll_reset(ssl.SSLError("certificate verify failed"), 18.0))
        self.assertFalse(_is_normal_poll_reset(RuntimeError("dns failed"), 20.0))

    def test_reply_command_multi_bubble_new_msg_guard_and_auto_ack(self):
        self.store.save_session({"bot_token": "tok-1", "baseurl": "https://ilinkai.weixin.qq.com"})
        self.store.enqueue_messages(
            [{"message_id": "r1", "from_user_id": "u1", "context_token": "ctx-1", "kind": "text", "text": "在吗", "received_at": 10}],
            now=10,
        )
        rc, wake = self._run_cli("hook-check", "--debounce", "0", "--auto-claim-lease", "240")
        self.assertEqual(rc, 0)
        self.assertEqual(wake["action"], "wake")
        lid = wake["payload"]["lease_id"]

        # 模拟主人思考期间又补发了一条消息
        self.store.enqueue_messages(
            [{"message_id": "r2", "from_user_id": "u1", "context_token": "ctx-2", "kind": "text", "text": "顺便查下余额", "received_at": 12}],
            now=12,
        )

        sent_calls = []

        def fake_send_text(_self, to_uid, ctx, text, idem_key=None):
            sent_calls.append((to_uid, ctx, text, idem_key))
            return {"ok": True, "status": "SEND_OK", "message_id": f"srv-{len(sent_calls)}"}

        with mock.patch("muse_wx_zero.ilink.ILinkClient.send_text", new=fake_send_text):
            # 第 1 次不加 --force：发现新连发消息，必须拦截且不发送、不 ack
            rc1, r1 = self._run_cli("reply", lid, "在的")
            self.assertEqual(rc1, 0)
            self.assertFalse(r1["ok"])
            self.assertEqual(r1["status"], "NEW_MESSAGES_ARRIVED")
            self.assertEqual(r1["new_count"], 1)
            self.assertEqual(len(sent_calls), 0)

            # 第 2 次合并内容并加 --force，使用单独一行 --- 切分 2 个气泡并自动 ack
            rc2, r2 = self._run_cli("reply", lid, "在的！\n---\n余额已查好。", "--force")
            self.assertEqual(rc2, 0)
            self.assertTrue(r2["ok"])
            self.assertEqual(r2["status"], "REPLY_OK")
            self.assertEqual(r2["sent_count"], 2)
            self.assertEqual(r2["acked_rows"], 2)
            self.assertEqual(len(sent_calls), 2)
            self.assertEqual(sent_calls[0], ("u1", "ctx-2", "在的！", "r1"))
            self.assertEqual(sent_calls[1], ("u1", "ctx-2", "余额已查好。", "r1-2"))
            self.assertEqual(self.store.inbox_counts()["acked"], 2)


if __name__ == "__main__":
    unittest.main()
