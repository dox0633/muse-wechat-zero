"""腾讯官方 iLink 微信机器人协议客户端（零重型依赖，仅标准库 + cryptography）。

协议要点：
- 接口域：https://ilinkai.weixin.qq.com（支持 session.baseurl 覆盖）
- 认证方式：扫码授权（get_bot_qrcode / get_qrcode_status），不输入任何密码
- 安全校验：仅放行 owner.json 白名单发信人；陌生人自动记入 unknown_senders.json
- 发送可靠性：SQLite 事务级幂等账本 + channel_version 2.4.10 + message_id 回执校验防静默丢发
- 主动推送：自动取 SQLite 最新鲜 context_token，遇 ret=-2 / prepare failed 自动无 token 兜底重试
- 媒体加解密：AES-128-ECB + PKCS7 填充 + HTTP Range 断点续传 + 100MiB 内存上限
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import random
import re
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from http.client import IncompleteRead
from pathlib import Path
from typing import Any

from .config import CDN_BASE_URL, CHANNEL_VERSION, DEFAULT_BASE_URL, MEDIA_MAX_BYTES, _chmod_safe
from .store import ZeroStore

ITEM_TYPE_NAMES = {1: "text", 2: "image", 3: "voice", 4: "file", 5: "video"}
ITEM_KEY = {2: "image_item", 3: "voice_item", 4: "file_item", 5: "video_item"}
UPLOAD_MEDIA_TYPE_MAP = {2: 1, 3: 4, 4: 3, 5: 2}  # item_type -> getuploadurl media_type
TOKEN_STALE_WINDOW_SECS = 3600


def _aes_ecb_encrypt(data: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7

    padder = PKCS7(128).padder()
    padded = padder.update(data) + padder.finalize()
    enc = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
    return enc.update(padded) + enc.finalize()


def _aes_ecb_decrypt(ciphertext: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7

    dec = Cipher(algorithms.AES(key), modes.ECB()).decryptor()
    padded = dec.update(ciphertext) + dec.finalize()
    unpadder = PKCS7(128).unpadder()
    return unpadder.update(padded) + unpadder.finalize()


def parse_aes_key(aes_key_b64: str) -> bytes:
    """兼容 16 字节原始密钥与 32 字节 ASCII hex 编码的 base64 aes_key。"""
    raw = base64.b64decode(aes_key_b64)
    if len(raw) == 16:
        return raw
    if len(raw) == 32:
        return bytes.fromhex(raw.decode("ascii"))
    raise ValueError(f"非法 aes_key 长度: {len(raw)}")


def validate_send_text(text: str) -> str | None:
    if not text or not text.strip():
        return "SEND_TEXT_EMPTY"
    if text.strip().startswith("--"):
        return "SEND_TEXT_LOOKS_LIKE_FLAG"
    return None


def classify_send_response(data: dict[str, Any], require_message_id: bool = True) -> str:
    """统一发送响应判定：ok | token_expired | app_error。"""
    code = data.get("code", 0)
    if code == -14:
        return "token_expired"
    if code != 0:
        return "app_error"
    if data.get("ret", 0) != 0:
        return "app_error"
    if require_message_id and not data.get("message_id"):
        return "app_error"
    return "ok"


def proactive_needs_tokenless_retry(data: dict[str, Any]) -> bool:
    if classify_send_response(data, require_message_id=True) != "ok":
        return True
    if data.get("ret") == -2:
        return True
    return "prepare failed" in str(data.get("errmsg", "")).lower()


class ILinkClient:
    """腾讯官方 iLink Bot 客户端（支持注入自定义 http_request 便于单元测试）。"""

    def __init__(self, store: ZeroStore, http_request=None):
        self.store = store
        self._http_request = http_request or self._default_http_request

    def _base_url(self) -> str:
        s = self.store.load_session()
        base = (s.get("baseurl") or DEFAULT_BASE_URL).strip().rstrip("/")
        return base if base.startswith("http") else DEFAULT_BASE_URL

    def _headers(self, token: str | None = None) -> dict[str, str]:
        uin = str(random.randint(0, 0xFFFFFFFF))
        h = {
            "Content-Type": "application/json",
            "AuthorizationType": "ilink_bot_token",
            "X-WECHAT-UIN": base64.b64encode(uin.encode("ascii")).decode("ascii"),
        }
        if token:
            h["Authorization"] = f"Bearer {token}"
        return h

    def _default_http_request(
        self,
        method: str,
        url: str,
        body: dict[str, Any] | None,
        headers: dict[str, str],
        timeout: int,
    ) -> dict[str, Any]:
        payload = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=payload, headers=headers, method=method)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def api(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        token: str | None = None,
        timeout: int = 40,
    ) -> dict[str, Any]:
        url = path if path.startswith("http") else f"{self._base_url()}/{path.lstrip('/')}"
        return self._http_request(method, url, body, self._headers(token), timeout)

    # ---------- Token -14 退避状态机（防瞬时抖动误报过期） ----------

    def handle_code_minus_14(self, now: int | None = None) -> str:
        ts = int(time.time()) if now is None else int(now)
        rec = self.store.get_kv("token_stale") or {}
        first = int(rec.get("first_seen") or ts)
        if not rec:
            self.store.set_kv("token_stale", {"first_seen": first})
        if ts - first < TOKEN_STALE_WINDOW_SECS:
            return "TOKEN_STALE"
        self.store.delete_kv("token_stale")
        self.store.set_kv("daemon_alert", {"kind": "token_expired", "since": ts, "last_woke_at": 0})
        return "TOKEN_EXPIRED"

    def clear_token_stale(self) -> None:
        self.store.delete_kv("token_stale")
        alert = self.store.get_kv("daemon_alert")
        if alert and alert.get("kind") == "token_expired":
            self.store.delete_kv("daemon_alert")

    # ---------- 1. 扫码登录与主人绑定 ----------

    def fetch_qrcode(self) -> dict[str, Any]:
        data = self.api("GET", "ilink/bot/get_bot_qrcode?bot_type=3", timeout=20)
        qrcode = data["qrcode"]
        img = data.get("qrcode_img_content", "")
        result: dict[str, Any] = {"qrcode": qrcode}
        if img.startswith("data:image/"):
            header, b64 = img.split(",", 1)
            m = re.search(r"data:image/(\w+)", header)
            ext = m.group(1) if m else "png"
            # 每次带短随机后缀，防止聊天界面缓存旧二维码图片
            qr_path = self.store.data_dir / f"qr-{int(time.time())}-{qrcode[:8]}.{ext}"
            qr_path.write_bytes(base64.b64decode(b64))
            _chmod_safe(qr_path, 0o600)
            result["qr_image"] = str(qr_path)
        elif img.startswith("http"):
            result["qr_url"] = img
        return result

    def wait_login(self, qrcode: str, wait_secs: int = 300) -> dict[str, Any]:
        deadline = time.time() + wait_secs
        refreshes = 0
        while time.time() < deadline:
            try:
                st = self.api("GET", f"ilink/bot/get_qrcode_status?qrcode={qrcode}", timeout=35)
            except Exception as e:
                time.sleep(2)
                continue
            status = st.get("status")
            if status in ("confirmed", "binded") and st.get("bot_token"):
                sess = self.store.load_session()
                sess["bot_token"] = st["bot_token"]
                if st.get("baseurl"):
                    sess["baseurl"] = st["baseurl"]
                sess["login_at"] = int(time.time())
                self.store.save_session(sess)
                self.clear_token_stale()
                return {"ok": True, "status": "LOGIN_OK"}
            if status == "expired":
                if refreshes >= 3:
                    return {"ok": False, "status": "LOGIN_EXPIRED"}
                refreshes += 1
                fresh = self.fetch_qrcode()
                qrcode = fresh["qrcode"]
                print(json.dumps({"event": "qr_refreshed", **fresh}, ensure_ascii=False), flush=True)
                continue
            if status == "canceled":
                return {"ok": False, "status": "LOGIN_CANCELED"}
            time.sleep(2)
        return {"ok": False, "status": "LOGIN_TIMEOUT"}

    def bind_owner(self, wait_secs: int = 600) -> dict[str, Any]:
        sess = self.store.load_session()
        token = sess.get("bot_token")
        if not token:
            return {"ok": False, "status": "NO_TOKEN"}
        existing = self.store.primary_owner_id()
        if existing:
            return {"ok": True, "status": "ALREADY_BOUND", "owner_id": existing}

        deadline = time.time() + max(10, int(wait_secs))
        buf = sess.get("cursor", "")
        print(f"BIND_WAITING:{wait_secs}", flush=True)
        while time.time() < deadline:
            try:
                data = self.api(
                    "POST",
                    "ilink/bot/getupdates",
                    {"get_updates_buf": buf, "base_info": {"channel_version": CHANNEL_VERSION}},
                    token=token,
                    timeout=40,
                )
            except Exception:
                time.sleep(2)
                continue
            if data.get("code") == -14:
                return {"ok": False, "status": self.handle_code_minus_14()}
            new_buf = data.get("get_updates_buf") or buf
            raw_msgs = data.get("msgs") or []
            seen_ids = [str(m.get("message_id")) for m in raw_msgs if m.get("message_id")]
            winner = None
            winner_ctx = None
            for m in raw_msgs:
                if m.get("message_type") != 1:
                    continue
                uid = str(m.get("from_user_id") or "")
                if not uid:
                    continue
                if winner is None:
                    winner = uid
                    winner_ctx = m.get("context_token")
                elif uid == winner:
                    winner_ctx = m.get("context_token") or winner_ctx
                else:
                    self.store.note_unknown_sender(uid)
            if new_buf != buf:
                sess["cursor"] = new_buf
                self.store.save_session(sess)
                buf = new_buf
            self.store.mark_seen_many(seen_ids)
            if winner:
                self.store.save_owner(winner)
                if winner_ctx:
                    self.store.upsert_contact(winner, context_token=winner_ctx)
                try:
                    self.send_text(
                        winner,
                        winner_ctx,
                        "已绑定为主人账号（muse-wechat-zero 零空转模式已就绪），现在可以直接发消息给我。",
                        idem_key=f"bind-welcome-{winner}",
                    )
                except Exception:
                    pass
                return {"ok": True, "status": "BIND_OK", "owner_id": winner}
        return {"ok": False, "status": "BIND_TIMEOUT"}

    # ---------- 2. 单轮拉取并原子入 SQLite（供 Daemon 常驻调用） ----------

    def poll_once(self, download_media: bool = True, timeout: int = 40) -> dict[str, Any]:
        sess = self.store.load_session()
        token = sess.get("bot_token")
        if not token:
            return {"ok": False, "status": "NO_TOKEN", "enqueued": 0}
        buf = sess.get("cursor", "")
        data = self.api(
            "POST",
            "ilink/bot/getupdates",
            {"get_updates_buf": buf, "base_info": {"channel_version": CHANNEL_VERSION}},
            token=token,
            timeout=timeout,
        )
        if data.get("code") == -14:
            st = self.handle_code_minus_14()
            return {"ok": False, "status": st, "enqueued": 0}
        if data.get("code", 0) != 0:
            return {"ok": False, "status": f"API_ERR:{data.get('code')}", "enqueued": 0}

        self.clear_token_stale()
        new_buf = data.get("get_updates_buf") or buf
        owners = self.store.load_owner_ids()
        raw_msgs = data.get("msgs") or []

        to_enqueue: list[dict[str, Any]] = []
        skipped_seen_ids: list[str] = []
        senders_hit: set[str] = set()

        for m in raw_msgs:
            mid = str(m.get("message_id") or "")
            if mid and self.store.is_seen(mid):
                continue
            mtype = m.get("message_type")
            if mtype != 1:
                if mid:
                    skipped_seen_ids.append(mid)
                continue
            from_uid = str(m.get("from_user_id") or "")
            if not from_uid or from_uid not in owners:
                if from_uid:
                    self.store.note_unknown_sender(from_uid)
                if mid:
                    skipped_seen_ids.append(mid)
                continue

            ctx = m.get("context_token") or ""
            items = m.get("item_list") or []
            if not items:
                if mid:
                    skipped_seen_ids.append(mid)
                continue

            for idx, item in enumerate(items):
                t = int(item.get("type") or 0)
                kind = ITEM_TYPE_NAMES.get(t, f"type_{t}")
                item_mid = mid if idx == 0 else f"{mid}#{idx}"
                entry: dict[str, Any] = {
                    "message_id": item_mid,
                    "from_user_id": from_uid,
                    "context_token": ctx,
                    "kind": kind,
                    "text": "",
                    "media_path": None,
                }
                if t == 1:
                    entry["text"] = (item.get("text_item") or {}).get("text", "")
                elif t == 3:
                    v = item.get("voice_item") or {}
                    entry["text"] = v.get("text", "")
                    entry["voice_duration_ms"] = v.get("playtime", 0)
                    if download_media:
                        entry["media_path"] = self.download_media_item(item, t)
                elif t in (2, 4, 5):
                    if t == 4:
                        entry["file_name"] = (item.get("file_item") or {}).get("file_name", "")
                    if download_media:
                        entry["media_path"] = self.download_media_item(item, t)
                to_enqueue.append(entry)
                senders_hit.add(from_uid)

        # 先落 SQLite，再推进游标（崩溃不丢消息）
        enqueued = self.store.enqueue_messages(to_enqueue)
        if skipped_seen_ids:
            self.store.mark_seen_many(skipped_seen_ids)
        if new_buf != buf:
            sess["cursor"] = new_buf
            self.store.save_session(sess)

        return {
            "ok": True,
            "status": "OK",
            "enqueued": enqueued,
            "senders": sorted(senders_hit),
        }

    # ---------- 3. 入站媒体 Range 断点续传 + AES-128-ECB 解密 ----------

    def _http_get_range(self, url: str, start: int = 0, timeout: int = 60):
        req_headers = {"User-Agent": "Mozilla/5.0"}
        if start > 0:
            req_headers["Range"] = f"bytes={start}-"
        req = urllib.request.Request(url, headers=req_headers)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            status = r.status
            total = None
            cr = r.headers.get("Content-Range")
            if cr and "/" in cr:
                try:
                    total = int(cr.rsplit("/", 1)[1])
                except ValueError:
                    pass
            if total is None and r.headers.get("Content-Length"):
                try:
                    total = int(r.headers["Content-Length"]) + (start if status == 206 else 0)
                except ValueError:
                    pass
            try:
                data = r.read()
                complete = True
            except IncompleteRead as e:
                data = e.partial or b""
                complete = False
            return status, data, total, complete

    def download_media_item(self, item: dict[str, Any], item_type: int) -> str | None:
        key_name = ITEM_KEY.get(item_type)
        if not key_name:
            return None
        sub = item.get(key_name) or {}
        media = sub.get("media") or {}
        aes_b64 = media.get("aes_key")
        if not aes_b64 and sub.get("aeskey"):
            aes_b64 = base64.b64encode(bytes.fromhex(sub["aeskey"])).decode("ascii")
        if not aes_b64:
            return None
        try:
            aes_key = parse_aes_key(aes_b64)
        except Exception:
            return None

        full_url = media.get("full_url")
        eqp = media.get("encrypt_query_param")
        if full_url:
            url = full_url
        elif eqp:
            url = f"{CDN_BASE_URL}/download?encrypted_query_param={urllib.parse.quote(eqp, safe='')}"
        else:
            return None

        ciphertext = b""
        total = None
        for attempt in range(4):
            try:
                status, chunk, total, complete = self._http_get_range(url, start=len(ciphertext), timeout=60)
            except Exception:
                time.sleep(2 * (attempt + 1))
                continue
            if total is not None and total > MEDIA_MAX_BYTES:
                return None
            ciphertext = (ciphertext + chunk) if (status == 206 and ciphertext) else chunk
            if len(ciphertext) > MEDIA_MAX_BYTES:
                return None
            if (total is not None and len(ciphertext) >= total) or (complete and ciphertext):
                break
            time.sleep(2 * (attempt + 1))

        if not ciphertext or (total is not None and len(ciphertext) < total):
            return None
        try:
            plaintext = _aes_ecb_decrypt(ciphertext, aes_key)
        except Exception:
            return None

        ext = {2: "jpg", 3: "silk", 4: "bin", 5: "mp4"}.get(item_type, "bin")
        if item_type == 4:
            fname = sub.get("file_name") or ""
            if "." in fname:
                ext = re.sub(r"[^a-zA-Z0-9]", "", fname.rsplit(".", 1)[-1])[:8] or "bin"
        out_path = self.store.media_dir / f"{int(time.time())}_{secrets.token_hex(4)}.{ext}"
        out_path.write_bytes(plaintext)
        _chmod_safe(out_path, 0o600)
        return str(out_path)

    # ---------- 4. 文本/媒体发送（幂等账本 + 回执校验）与主动推送 ----------

    def _send_raw_item(
        self,
        to_user_id: str,
        context_token: str | None,
        item: dict[str, Any],
        token: str,
        client_id: str,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "msg": {
                "from_user_id": "",
                "to_user_id": to_user_id,
                "client_id": client_id,
                "message_type": 2,
                "message_state": 2,
                "item_list": [item],
            },
            "base_info": {"channel_version": CHANNEL_VERSION},
        }
        if context_token:
            body["msg"]["context_token"] = context_token
        return self.api("POST", "ilink/bot/sendmessage", body, token=token, timeout=20)

    def send_text(
        self,
        to_user_id: str,
        context_token: str | None,
        text: str,
        idem_key: str | None = None,
    ) -> dict[str, Any]:
        err = validate_send_text(text)
        if err:
            self.store.record_audit("send", to_user_id, None, "refused", error=err)
            return {"ok": False, "status": err}

        sess = self.store.load_session()
        token = sess.get("bot_token")
        if not token:
            return {"ok": False, "status": "NO_TOKEN"}

        if idem_key:
            client_id, already_sent = self.store.resolve_send_intent(idem_key, to_user_id)
            if already_sent:
                return {"ok": True, "status": "SEND_ALREADY_SENT", "client_id": client_id}
        else:
            client_id = f"mwz-{secrets.token_hex(6)}"

        item = {"type": 1, "text_item": {"text": text}}
        for attempt in (1, 2):
            t0 = time.monotonic()
            try:
                resp = self._send_raw_item(to_user_id, context_token, item, token, client_id)
            except Exception as e:
                self.store.record_audit("send", to_user_id, client_id, "exception", error=type(e).__name__)
                if attempt == 1:
                    time.sleep(0.8)
                    continue
                return {"ok": False, "status": f"SEND_ERROR:{e}"}
            ms = int((time.monotonic() - t0) * 1000)
            outcome = classify_send_response(resp, require_message_id=True)
            self.store.record_audit("send", to_user_id, client_id, outcome, elapsed_ms=ms)
            if outcome == "token_expired":
                return {"ok": False, "status": self.handle_code_minus_14()}
            if outcome != "ok":
                return {"ok": False, "status": "SEND_FAILED", "raw": str(resp)[:200]}
            if idem_key:
                self.store.mark_send_sent(idem_key, str(resp.get("message_id") or ""))
            self.clear_token_stale()
            return {"ok": True, "status": "SEND_OK", "message_id": resp.get("message_id"), "client_id": client_id}
        return {"ok": False, "status": "SEND_FAILED"}

    def send_proactive(self, to_user_id: str | None, text: str, idem_key: str | None = None) -> dict[str, Any]:
        """主动推送：自动取 SQLite 最新鲜 context_token，遇过期自动无 token 兜底重试 1 次。"""
        target = to_user_id or self.store.primary_owner_id()
        if not target:
            return {"ok": False, "status": "NO_OWNER"}
        err = validate_send_text(text)
        if err:
            return {"ok": False, "status": err}

        sess = self.store.load_session()
        token = sess.get("bot_token")
        if not token:
            return {"ok": False, "status": "NO_TOKEN"}

        if idem_key:
            client_id, already_sent = self.store.resolve_send_intent(idem_key, target)
            if already_sent:
                return {"ok": True, "status": "SEND_ALREADY_SENT", "client_id": client_id}
        else:
            client_id = f"mwz-{secrets.token_hex(6)}"

        ctx = self.store.get_freshest_context_token(target)
        item = {"type": 1, "text_item": {"text": text}}
        t0 = time.monotonic()
        try:
            resp = self._send_raw_item(target, ctx, item, token, client_id)
        except Exception as e:
            self.store.record_audit("proactive", target, client_id, "exception", error=type(e).__name__)
            return {"ok": False, "status": f"SEND_ERROR:{e}"}

        ms = int((time.monotonic() - t0) * 1000)
        outcome = classify_send_response(resp, require_message_id=True)
        if outcome == "token_expired":
            return {"ok": False, "status": self.handle_code_minus_14()}

        if ctx and proactive_needs_tokenless_retry(resp):
            self.store.record_audit("proactive", target, client_id, "retry_without_token", elapsed_ms=ms)
            try:
                t1 = time.monotonic()
                resp = self._send_raw_item(target, None, item, token, client_id)
                ms = int((time.monotonic() - t1) * 1000)
            except Exception as e:
                self.store.record_audit("proactive", target, client_id, "exception", error=type(e).__name__)
                return {"ok": False, "status": f"SEND_ERROR:{e}"}
            outcome = classify_send_response(resp, require_message_id=True)

        self.store.record_audit("proactive", target, client_id, outcome, elapsed_ms=ms)
        if outcome == "token_expired":
            return {"ok": False, "status": self.handle_code_minus_14()}
        if outcome != "ok":
            return {"ok": False, "status": "PROACTIVE_FAILED", "raw": str(resp)[:200]}

        if idem_key:
            self.store.mark_send_sent(idem_key, str(resp.get("message_id") or ""))
        self.clear_token_stale()
        return {"ok": True, "status": "PROACTIVE_OK", "message_id": resp.get("message_id")}

    def send_media(
        self,
        to_user_id: str,
        context_token: str | None,
        file_path: str | Path,
        media_type: int,
        idem_key: str | None = None,
    ) -> dict[str, Any]:
        """发送图片(2)/文件(4)/视频(5)，自动 AES-128-ECB 加密上传微信 CDN。"""
        p = Path(file_path).expanduser().resolve()
        if not p.is_file():
            return {"ok": False, "status": "FILE_NOT_FOUND"}
        if p.stat().st_size > MEDIA_MAX_BYTES:
            return {"ok": False, "status": "MEDIA_TOO_LARGE"}

        sess = self.store.load_session()
        token = sess.get("bot_token")
        if not token:
            return {"ok": False, "status": "NO_TOKEN"}

        if idem_key:
            client_id, already_sent = self.store.resolve_send_intent(idem_key, to_user_id)
            if already_sent:
                return {"ok": True, "status": "SEND_ALREADY_SENT", "client_id": client_id}
        else:
            client_id = f"mwz-{secrets.token_hex(6)}"

        raw = p.read_bytes()
        key = os.urandom(16)
        aeskey_hex = key.hex()
        filekey = secrets.token_hex(16)
        ciphertext = _aes_ecb_encrypt(raw, key)
        up_body = {
            "filekey": filekey,
            "media_type": UPLOAD_MEDIA_TYPE_MAP[media_type],
            "to_user_id": to_user_id,
            "rawsize": len(raw),
            "rawfilemd5": hashlib.md5(raw).hexdigest(),
            "filesize": len(ciphertext),
            "aeskey": aeskey_hex,
            "no_need_thumb": True,
            "base_info": {"channel_version": CHANNEL_VERSION},
        }
        up_resp = self.api("POST", "ilink/bot/getuploadurl", up_body, token=token, timeout=20)
        up_url = up_resp.get("upload_full_url")
        if not up_url:
            up_param = up_resp.get("upload_param")
            if not up_param:
                return {"ok": False, "status": "UPLOAD_URL_FAILED", "raw": str(up_resp)[:200]}
            up_url = f"{CDN_BASE_URL}/upload?encrypted_query_param={urllib.parse.quote(up_param, safe='')}&filekey={filekey}"

        req = urllib.request.Request(up_url, data=ciphertext, method="POST", headers={"Content-Type": "application/octet-stream"})
        with urllib.request.urlopen(req, timeout=120) as r:
            dl_param = r.headers.get("x-encrypted-param")
        if not dl_param:
            return {"ok": False, "status": "CDN_UPLOAD_NO_PARAM"}

        media_obj = {
            "encrypt_query_param": dl_param,
            "aes_key": base64.b64encode(aeskey_hex.encode("ascii")).decode("ascii"),
            "encrypt_type": 1,
        }
        if media_type == 2:
            item = {"type": 2, "image_item": {"media": media_obj, "mid_size": len(ciphertext)}}
        elif media_type == 5:
            item = {"type": 5, "video_item": {"media": media_obj, "video_size": len(ciphertext)}}
        else:
            item = {
                "type": 4,
                "file_item": {
                    "media": media_obj,
                    "file_name": p.name,
                    "md5": up_body["rawfilemd5"],
                    "len": str(len(raw)),
                },
            }

        resp = self._send_raw_item(to_user_id, context_token, item, token, client_id)
        outcome = classify_send_response(resp, require_message_id=True)
        self.store.record_audit("send_media", to_user_id, client_id, outcome)
        if outcome != "ok":
            return {"ok": False, "status": "SEND_MEDIA_FAILED", "raw": str(resp)[:200]}
        if idem_key:
            self.store.mark_send_sent(idem_key, str(resp.get("message_id") or ""))
        return {"ok": True, "status": "SEND_OK", "message_id": resp.get("message_id")}

    # ---------- 5. “对方正在输入...” 状态指示与票据预热 ----------

    def warm_typing_ticket(self, to_user_id: str) -> str | None:
        """提前预热并缓存 typing_ticket（不触发输入动画），让收信时省掉 1 次跨洋 getconfig。"""
        sess = self.store.load_session()
        token = sess.get("bot_token")
        if not token:
            return None
        contact = self.store.get_contact(to_user_id)
        now = int(time.time())
        ticket = contact.get("typing_ticket")
        if ticket and (now - int(contact.get("typing_ticket_at") or 0)) < 480:
            return str(ticket)
        ctx = self.store.get_freshest_context_token(to_user_id)
        if not ctx:
            return str(ticket) if ticket else None
        try:
            cfg = self.api(
                "POST",
                "ilink/bot/getconfig",
                {"ilink_user_id": to_user_id, "context_token": ctx, "base_info": {"channel_version": CHANNEL_VERSION}},
                token=token,
                timeout=12,
            )
            new_ticket = cfg.get("typing_ticket")
            if new_ticket:
                self.store.upsert_contact(to_user_id, typing_ticket=new_ticket, now=now)
                return str(new_ticket)
        except Exception:
            pass
        return str(ticket) if ticket else None

    def set_typing(self, to_user_id: str, action: str = "start") -> bool:
        status_code = {"start": 1, "stop": 2}.get(action)
        if status_code is None:
            return False
        sess = self.store.load_session()
        token = sess.get("bot_token")
        if not token:
            return False
        ticket = self.warm_typing_ticket(to_user_id)
        if not ticket:
            return False
        try:
            resp = self.api(
                "POST",
                "ilink/bot/sendtyping",
                {"ilink_user_id": to_user_id, "typing_ticket": ticket, "status": status_code, "base_info": {"channel_version": CHANNEL_VERSION}},
                token=token,
                timeout=12,
            )
            return resp.get("ret", 0) == 0
        except Exception:
            return False
