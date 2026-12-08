"""SQLite WAL 核心状态引擎：持久化收件箱、Lease 租约锁、唤醒冷却、连发合并与发送幂等账本。

设计目标（融合路线 A + B 精华）：
1. 独立 Daemon 收信先入 SQLite WAL（进程崩溃零丢消息）；
2. Muse Hook 仅做 <15ms 纯本地只读查询（0 网络请求、0 空转）；
3. 双保险防重复唤醒：Lease 租约锁（处理中不重复唤醒）+ 唤醒冷却窗（冷启动期间绝不连唤 3~93 次）；
4. 保留连发防抖与发送前复查（peek_new），多条短消息自动合并成一轮上下文回复；
5. 事务级发送幂等账本（send_ledger），崩溃重发复用同一 client_id 避免双发。
"""

from __future__ import annotations

import json
import os
import secrets
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from .config import _chmod_safe, atomic_write_json, load_json_safe

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;

CREATE TABLE IF NOT EXISTS seen_messages (
    message_id TEXT PRIMARY KEY,
    seen_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS inbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT UNIQUE NOT NULL,
    from_user_id TEXT NOT NULL,
    context_token TEXT,
    kind TEXT NOT NULL,
    text TEXT NOT NULL DEFAULT '',
    media_path TEXT,
    extra_json TEXT,
    received_at INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'ready', -- ready | leased | acked
    lease_id TEXT,
    leased_at INTEGER,
    lease_expires_at INTEGER,
    acked_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_inbox_status ON inbox(status, received_at);
CREATE INDEX IF NOT EXISTS idx_inbox_lease ON inbox(lease_id);

CREATE TABLE IF NOT EXISTS contacts (
    user_id TEXT PRIMARY KEY,
    context_token TEXT,
    updated_at INTEGER NOT NULL DEFAULT 0,
    typing_ticket TEXT,
    typing_ticket_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS send_ledger (
    idem_key TEXT PRIMARY KEY,
    client_id TEXT NOT NULL,
    to_user_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending', -- pending | sent
    message_id TEXT,
    created_at INTEGER NOT NULL,
    sent_at INTEGER
);

CREATE TABLE IF NOT EXISTS kv_state (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS send_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at INTEGER NOT NULL,
    direction TEXT NOT NULL,
    to_user_id TEXT NOT NULL,
    client_id TEXT,
    result TEXT NOT NULL,
    error TEXT,
    elapsed_ms INTEGER
);
"""


class ZeroStore:
    """SQLite WAL 持久化存储与租约调度器。"""

    def __init__(self, data_dir: Path):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "state.db"
        self.session_path = self.data_dir / "session.json"
        self.owner_path = self.data_dir / "owner.json"
        self.unknown_senders_path = self.data_dir / "unknown_senders.json"
        self.heartbeat_path = self.data_dir / "daemon.heartbeat"
        self.pid_path = self.data_dir / "daemon.pid"
        self.lock_path = self.data_dir / "daemon.lock"
        self.media_dir = self.data_dir / "media"
        self.media_dir.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _init_db(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(SCHEMA_SQL)
        finally:
            conn.close()
        _chmod_safe(self.db_path, 0o600)

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # ---------- 凭据与白名单（与上游 session.json / owner.json 完全兼容） ----------

    def load_session(self) -> dict[str, Any]:
        data = load_json_safe(self.session_path, {})
        return data if isinstance(data, dict) else {}

    def save_session(self, session: dict[str, Any]) -> None:
        atomic_write_json(self.session_path, session, mode=0o600)

    def load_owner_ids(self) -> set[str]:
        data = load_json_safe(self.owner_path, {})
        if not isinstance(data, dict):
            return set()
        ids = set()
        if data.get("owner_id"):
            ids.add(str(data["owner_id"]))
        for item in data.get("owner_ids") or []:
            if item:
                ids.add(str(item))
        return ids

    def primary_owner_id(self) -> str | None:
        data = load_json_safe(self.owner_path, {})
        if isinstance(data, dict) and data.get("owner_id"):
            return str(data["owner_id"])
        ids = sorted(self.load_owner_ids())
        return ids[0] if ids else None

    def save_owner(self, owner_id: str) -> None:
        existing = self.load_owner_ids()
        existing.add(str(owner_id))
        primary = self.primary_owner_id() or str(owner_id)
        atomic_write_json(
            self.owner_path,
            {"owner_id": primary, "owner_ids": sorted(existing)},
            mode=0o600,
        )

    def note_unknown_sender(self, sender_id: str) -> None:
        data = load_json_safe(self.unknown_senders_path, {})
        if not isinstance(data, dict):
            data = {}
        now = int(time.time())
        rec = data.get(sender_id) or {"count": 0, "first_seen": now}
        rec["count"] = int(rec.get("count", 0)) + 1
        rec["last_seen"] = now
        data[sender_id] = rec
        atomic_write_json(self.unknown_senders_path, data, mode=0o600)

    # ---------- 联系人与最新 context_token / typing_ticket 缓存 ----------

    def upsert_contact(
        self,
        user_id: str,
        context_token: str | None = None,
        typing_ticket: str | None = None,
        now: int | None = None,
    ) -> None:
        ts = int(time.time()) if now is None else int(now)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT context_token, updated_at, typing_ticket, typing_ticket_at FROM contacts WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            cur_ctx = row["context_token"] if row else None
            cur_upd = row["updated_at"] if row else 0
            cur_tik = row["typing_ticket"] if row else None
            cur_tik_at = row["typing_ticket_at"] if row else 0
            if context_token:
                cur_ctx = context_token
                cur_upd = ts
            if typing_ticket:
                cur_tik = typing_ticket
                cur_tik_at = ts
            conn.execute(
                """
                INSERT INTO contacts(user_id, context_token, updated_at, typing_ticket, typing_ticket_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    context_token = excluded.context_token,
                    updated_at = excluded.updated_at,
                    typing_ticket = excluded.typing_ticket,
                    typing_ticket_at = excluded.typing_ticket_at
                """,
                (user_id, cur_ctx, cur_upd, cur_tik, cur_tik_at),
            )

    def get_contact(self, user_id: str) -> dict[str, Any]:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM contacts WHERE user_id = ?", (user_id,)).fetchone()
            return dict(row) if row else {}
        finally:
            conn.close()

    def get_freshest_context_token(self, user_id: str) -> str | None:
        """优先返回 SQLite 收件箱中最新一条带 token 的消息，其次回退 contacts 缓存。"""
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT context_token FROM inbox
                WHERE from_user_id = ? AND context_token IS NOT NULL AND context_token != ''
                ORDER BY received_at DESC, id DESC LIMIT 1
                """,
                (user_id,),
            ).fetchone()
            if row and row["context_token"]:
                return str(row["context_token"])
            crow = conn.execute(
                "SELECT context_token FROM contacts WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            return str(crow["context_token"]) if (crow and crow["context_token"]) else None
        finally:
            conn.close()

    # ---------- 消息入队、去重、租约锁（Lease）与发送前复查合并 ----------

    def is_seen(self, message_id: str) -> bool:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT 1 FROM seen_messages WHERE message_id = ?",
                (str(message_id),),
            ).fetchone()
            return row is not None
        finally:
            conn.close()

    def mark_seen_many(self, message_ids: list[str], now: int | None = None) -> None:
        if not message_ids:
            return
        ts = int(time.time()) if now is None else int(now)
        with self._tx() as conn:
            conn.executemany(
                "INSERT OR IGNORE INTO seen_messages(message_id, seen_at) VALUES (?, ?)",
                [(str(mid), ts) for mid in message_ids if mid],
            )
            # 保留最近 20000 条去重 ID，防数据库无限膨胀
            conn.execute(
                """
                DELETE FROM seen_messages WHERE message_id NOT IN (
                    SELECT message_id FROM seen_messages ORDER BY seen_at DESC LIMIT 20000
                )
                """
            )

    def enqueue_messages(self, messages: list[dict[str, Any]], now: int | None = None) -> int:
        """原子批量入队（自带 message_id 强去重，自动刷新最新 context_token）。"""
        if not messages:
            return 0
        ts = int(time.time()) if now is None else int(now)
        inserted = 0
        with self._tx() as conn:
            for msg in messages:
                mid = str(msg.get("message_id") or f"gen-{ts}-{secrets.token_hex(4)}")
                if conn.execute("SELECT 1 FROM seen_messages WHERE message_id = ?", (mid,)).fetchone():
                    continue
                conn.execute("INSERT OR IGNORE INTO seen_messages(message_id, seen_at) VALUES (?, ?)", (mid, ts))
                from_uid = str(msg.get("from_user_id") or "")
                ctx = msg.get("context_token") or ""
                kind = str(msg.get("kind") or "text")
                text = str(msg.get("text") or "")
                media_path = msg.get("media_path")
                extra = {
                    k: v
                    for k, v in msg.items()
                    if k not in ("message_id", "from_user_id", "context_token", "kind", "text", "media_path")
                }
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO inbox(
                        message_id, from_user_id, context_token, kind, text,
                        media_path, extra_json, received_at, status
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ready')
                    """,
                    (
                        mid,
                        from_uid,
                        ctx,
                        kind,
                        text,
                        media_path,
                        json.dumps(extra, ensure_ascii=False) if extra else None,
                        int(msg.get("received_at") or ts),
                    ),
                )
                if cur.rowcount > 0:
                    inserted += 1
                if from_uid and ctx:
                    row = conn.execute(
                        "SELECT typing_ticket, typing_ticket_at FROM contacts WHERE user_id = ?",
                        (from_uid,),
                    ).fetchone()
                    tik = row["typing_ticket"] if row else None
                    tik_at = row["typing_ticket_at"] if row else 0
                    conn.execute(
                        """
                        INSERT INTO contacts(user_id, context_token, updated_at, typing_ticket, typing_ticket_at)
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(user_id) DO UPDATE SET
                            context_token = excluded.context_token,
                            updated_at = excluded.updated_at
                        """,
                        (from_uid, ctx, ts, tik, tik_at),
                    )
        return inserted

    def reclaim_expired_leases(self, now: int | None = None) -> int:
        """回收已超时的租约批次，保证 worker 崩溃也不丢消息。"""
        ts = int(time.time()) if now is None else int(now)
        with self._tx() as conn:
            cur = conn.execute(
                """
                UPDATE inbox
                SET status = 'ready', lease_id = NULL, leased_at = NULL, lease_expires_at = NULL
                WHERE status = 'leased' AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?
                """,
                (ts,),
            )
            return cur.rowcount

    def claim_ready_batch(
        self,
        lease_secs: int = 300,
        user_id: str | None = None,
        now: int | None = None,
    ) -> dict[str, Any]:
        """原子认领所有 ready 消息并上 Lease 租约锁（支持自动合并连发多条消息）。"""
        ts = int(time.time()) if now is None else int(now)
        self.reclaim_expired_leases(now=ts)
        lease_id = f"lease-{ts}-{secrets.token_hex(6)}"
        expires_at = ts + max(30, int(lease_secs))
        with self._tx() as conn:
            if user_id:
                rows = conn.execute(
                    "SELECT * FROM inbox WHERE status = 'ready' AND from_user_id = ? ORDER BY received_at ASC, id ASC",
                    (user_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM inbox WHERE status = 'ready' ORDER BY received_at ASC, id ASC"
                ).fetchall()
            if not rows:
                return {"lease_id": None, "count": 0, "messages": []}
            # 按首位发信人合并同批次连发消息
            target_uid = rows[0]["from_user_id"]
            batch_rows = [r for r in rows if r["from_user_id"] == target_uid]
            ids = [r["id"] for r in batch_rows]
            placeholders = ",".join("?" for _ in ids)
            conn.execute(
                f"""
                UPDATE inbox
                SET status = 'leased', lease_id = ?, leased_at = ?, lease_expires_at = ?
                WHERE id IN ({placeholders})
                """,
                [lease_id, ts, expires_at, *ids],
            )
            # 一旦被认领，立即清除唤醒冷却，以便之后全新独立批次可秒级唤醒
            conn.execute("DELETE FROM kv_state WHERE key = 'wake_cooldown'")
            msgs = [self._row_to_msg(r) for r in batch_rows]
            latest_ctx = next((m["context_token"] for m in reversed(msgs) if m.get("context_token")), "")
            return {
                "lease_id": lease_id,
                "lease_expires_at": expires_at,
                "from_user_id": target_uid,
                "context_token": latest_ctx,
                "first_message_id": msgs[0]["message_id"],
                "count": len(msgs),
                "combined_text": "\n".join(m["text"] for m in msgs if m.get("text")),
                "messages": msgs,
            }

    def peek_and_merge_new(
        self,
        lease_id: str,
        lease_secs: int = 300,
        now: int | None = None,
    ) -> dict[str, Any]:
        """发送前复查（路线 A 精华）：检查同发信人是否刚连发了新消息，有则直接并入当前租约！"""
        ts = int(time.time()) if now is None else int(now)
        expires_at = ts + max(30, int(lease_secs))
        with self._tx() as conn:
            cur_rows = conn.execute(
                "SELECT * FROM inbox WHERE status = 'leased' AND lease_id = ? ORDER BY received_at ASC, id ASC",
                (lease_id,),
            ).fetchall()
            if not cur_rows:
                return {"lease_id": lease_id, "new_count": 0, "new_messages": [], "all_messages": []}
            uid = cur_rows[0]["from_user_id"]
            new_rows = conn.execute(
                "SELECT * FROM inbox WHERE status = 'ready' AND from_user_id = ? ORDER BY received_at ASC, id ASC",
                (uid,),
            ).fetchall()
            if new_rows:
                new_ids = [r["id"] for r in new_rows]
                placeholders = ",".join("?" for _ in new_ids)
                conn.execute(
                    f"""
                    UPDATE inbox
                    SET status = 'leased', lease_id = ?, leased_at = ?, lease_expires_at = ?
                    WHERE id IN ({placeholders})
                    """,
                    [lease_id, ts, expires_at, *new_ids],
                )
            # 顺手为原批次续租
            conn.execute(
                "UPDATE inbox SET lease_expires_at = ? WHERE status = 'leased' AND lease_id = ?",
                (expires_at, lease_id),
            )
            all_rows = list(cur_rows) + list(new_rows)
            all_msgs = [self._row_to_msg(r) for r in all_rows]
            new_msgs = [self._row_to_msg(r) for r in new_rows]
            latest_ctx = next((m["context_token"] for m in reversed(all_msgs) if m.get("context_token")), "")
            return {
                "lease_id": lease_id,
                "from_user_id": uid,
                "context_token": latest_ctx,
                "first_message_id": all_msgs[0]["message_id"],
                "new_count": len(new_msgs),
                "new_messages": new_msgs,
                "total_count": len(all_msgs),
                "combined_text": "\n".join(m["text"] for m in all_msgs if m.get("text")),
                "all_messages": all_msgs,
            }

    def get_lease_batch(self, lease_id: str) -> dict[str, Any]:
        """读取指定 lease_id 当前持有的消息批次详情（只读，不修改状态）。"""
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM inbox WHERE status = 'leased' AND lease_id = ? ORDER BY received_at ASC, id ASC",
                (lease_id,),
            ).fetchall()
            if not rows:
                return {"lease_id": lease_id, "count": 0, "messages": []}
            msgs = [self._row_to_msg(r) for r in rows]
            latest_ctx = next((m["context_token"] for m in reversed(msgs) if m.get("context_token")), "")
            return {
                "lease_id": lease_id,
                "from_user_id": rows[0]["from_user_id"],
                "context_token": latest_ctx,
                "first_message_id": msgs[0]["message_id"],
                "count": len(msgs),
                "combined_text": "\n".join(m["text"] for m in msgs if m.get("text")),
                "messages": msgs,
            }
        finally:
            conn.close()

    def extend_lease(self, lease_id: str, lease_secs: int = 300, now: int | None = None) -> int:
        ts = int(time.time()) if now is None else int(now)
        expires_at = ts + max(30, int(lease_secs))
        with self._tx() as conn:
            cur = conn.execute(
                "UPDATE inbox SET lease_expires_at = ? WHERE status = 'leased' AND lease_id = ?",
                (expires_at, lease_id),
            )
            return cur.rowcount

    def ack_lease(self, lease_id: str, now: int | None = None) -> int:
        ts = int(time.time()) if now is None else int(now)
        with self._tx() as conn:
            cur = conn.execute(
                "UPDATE inbox SET status = 'acked', acked_at = ? WHERE status = 'leased' AND lease_id = ?",
                (ts, lease_id),
            )
            return cur.rowcount

    def _row_to_msg(self, row: sqlite3.Row) -> dict[str, Any]:
        extra = json.loads(row["extra_json"]) if row["extra_json"] else {}
        item = {
            "id": row["id"],
            "message_id": row["message_id"],
            "from_user_id": row["from_user_id"],
            "context_token": row["context_token"] or "",
            "kind": row["kind"],
            "text": row["text"] or "",
            "media_path": row["media_path"],
            "received_at": row["received_at"],
        }
        if extra:
            item["extra"] = extra
        return item

    # ---------- 10ms 纯本地 Hook 判定器（防重复唤醒的核心大脑！） ----------

    def evaluate_hook(
        self,
        wake_cooldown_secs: int = 90,
        burst_debounce_secs: int = 0,
        heartbeat_max_age_secs: int = 90,
        alert_repeat_secs: int = 3600,
        dry_run: bool = False,
        now: int | None = None,
        auto_claim_lease_secs: int = 0,
        max_inline_chars: int = 3000,
    ) -> dict[str, Any]:
        """纯本地 SQLite 快速判定是否应唤醒 Muse worker（绝不发起网络请求）。

        防重复唤醒三道锁 + v1.1 Zero-Claim 极速直投：
        1. 若已有活跃 `leased` 批次（worker 正在处理中）：必返回 `silent`（由 `reply` 发送前 0ms 自动合并新消息）；
        2. 可选 `burst_debounce_secs`（默认 0，极速唤醒；需要防抖时可设为 2）；
        3. 若启用 `auto_claim_lease_secs > 0`（如 240s），在触发 wake 的同一事务内直接原子上租约锁并把消息内容直投进 wake payload，
           让 worker 醒来第 0 秒直接看到消息内容与 `lease_id`，彻底省掉第 1 轮 `inbox claim` 工具往返！
        4. 若未启用预认领，则沿用 `wake_cooldown_secs` 冷却锁防冷启动期重复唤醒。
        """
        ts = int(time.time()) if now is None else int(now)
        reclaimed = 0 if dry_run else self.reclaim_expired_leases(now=ts)

        with self._tx() as conn:
            # 1) 检查是否有严重异常告警（如 token_expired）
            alert = self._get_kv(conn, "daemon_alert")
            if alert and alert.get("kind") == "token_expired":
                last_woke = int(alert.get("last_woke_at") or 0)
                if ts - last_woke >= alert_repeat_secs:
                    if not dry_run:
                        alert["last_woke_at"] = ts
                        self._set_kv(conn, "daemon_alert", alert, ts)
                    return {
                        "action": "wake",
                        "reason": "token_expired",
                        "payload": {"message": "微信 iLink 登录会话已过期，需要重新扫码登录。"},
                    }

            # 2) 检查当前活跃租约数（若有未超时租约，绝不重复唤醒新 worker）
            active_leased = conn.execute(
                "SELECT COUNT(*) AS c FROM inbox WHERE status = 'leased' AND (lease_expires_at IS NULL OR lease_expires_at > ?)",
                (ts,),
            ).fetchone()["c"]
            ready_row = conn.execute(
                "SELECT COUNT(*) AS c, MIN(id) AS min_id, MAX(received_at) AS max_at FROM inbox WHERE status = 'ready'"
            ).fetchone()
            ready_count = int(ready_row["c"] or 0)
            max_received_at = int(ready_row["max_at"] or 0)
            min_ready_id = ready_row["min_id"]

            if active_leased > 0:
                return {
                    "action": "silent",
                    "reason": "worker_leased",
                    "active_leased": active_leased,
                    "ready_count": ready_count,
                }

            if ready_count > 0:
                # 2a) 连发防抖：用户刚发完 < burst_debounce_secs 时先静默等下一拍，把连发短句一次合并
                if burst_debounce_secs > 0 and (ts - max_received_at) < burst_debounce_secs:
                    return {
                        "action": "silent",
                        "reason": "burst_debounce",
                        "ready_count": ready_count,
                    }

                # 2b) 唤醒冷却锁：防止冷启动期间每 5 秒连唤 3~93 次！
                cooldown = self._get_kv(conn, "wake_cooldown") or {}
                last_wake_at = int(cooldown.get("last_wake_at") or 0)
                last_min_id = cooldown.get("min_ready_id")
                if last_min_id == min_ready_id and (ts - last_wake_at) < wake_cooldown_secs:
                    return {
                        "action": "silent",
                        "reason": "wake_cooldown",
                        "ready_count": ready_count,
                        "cooldown_remaining_secs": wake_cooldown_secs - (ts - last_wake_at),
                    }

                # 2c) v1.1 Zero-Claim 极速预认领直投：同事务上租约锁并内联消息正文，省掉 worker 首轮 inbox claim！
                if auto_claim_lease_secs > 0 and not dry_run:
                    rows = conn.execute(
                        "SELECT * FROM inbox WHERE status = 'ready' ORDER BY received_at ASC, id ASC"
                    ).fetchall()
                    if rows:
                        target_uid = rows[0]["from_user_id"]
                        batch_rows = [r for r in rows if r["from_user_id"] == target_uid]
                        ids = [r["id"] for r in batch_rows]
                        lease_id = f"lease-{ts}-{secrets.token_hex(6)}"
                        expires_at = ts + max(30, int(auto_claim_lease_secs))
                        placeholders = ",".join("?" for _ in ids)
                        conn.execute(
                            f"""
                            UPDATE inbox
                            SET status = 'leased', lease_id = ?, leased_at = ?, lease_expires_at = ?
                            WHERE id IN ({placeholders})
                            """,
                            [lease_id, ts, expires_at, *ids],
                        )
                        conn.execute("DELETE FROM kv_state WHERE key = 'wake_cooldown'")
                        msgs = [self._row_to_msg(r) for r in batch_rows]
                        latest_ctx = next((m["context_token"] for m in reversed(msgs) if m.get("context_token")), "")
                        combined_full = "\n".join(m["text"] for m in msgs if m.get("text"))
                        truncated = len(combined_full) > max_inline_chars
                        compact_msgs = []
                        remain = max_inline_chars
                        for m in msgs:
                            t = m["text"]
                            if len(t) > remain:
                                t = t[: max(0, remain)] + "...(truncated)"
                                truncated = True
                            remain = max(0, remain - len(t))
                            item = {
                                "message_id": m["message_id"],
                                "kind": m["kind"],
                                "text": t,
                                "received_at": m["received_at"],
                            }
                            if m.get("media_path"):
                                item["media_path"] = m["media_path"]
                            compact_msgs.append(item)
                        return {
                            "action": "wake",
                            "reason": "new_wechat_messages",
                            "payload": {
                                "preclaimed": True,
                                "count": len(msgs),
                                "reclaimed": reclaimed,
                                "data_dir": str(self.data_dir),
                                "lease_id": lease_id,
                                "first_message_id": msgs[0]["message_id"],
                                "combined_text": combined_full[:max_inline_chars] + ("...(truncated)" if truncated else ""),
                                "truncated": truncated,
                                "messages": compact_msgs,
                            },
                        }

                if not dry_run:
                    self._set_kv(
                        conn,
                        "wake_cooldown",
                        {"last_wake_at": ts, "min_ready_id": min_ready_id, "ready_count": ready_count},
                        ts,
                    )
                return {
                    "action": "wake",
                    "reason": "new_wechat_messages",
                    "payload": {
                        "count": ready_count,
                        "reclaimed": reclaimed,
                        "data_dir": str(self.data_dir),
                    },
                }

            # 3) 无新消息时检查守护进程心跳新鲜度（异常按 alert_repeat_secs 退避，绝不刷屏）
            hb_age = self.heartbeat_age(now=ts)
            if hb_age is None or hb_age > heartbeat_max_age_secs:
                hb_alert = self._get_kv(conn, "heartbeat_alert") or {}
                last_hb_wake = int(hb_alert.get("last_woke_at") or 0)
                if ts - last_hb_wake >= alert_repeat_secs:
                    if not dry_run:
                        self._set_kv(conn, "heartbeat_alert", {"last_woke_at": ts, "hb_age": hb_age}, ts)
                    return {
                        "action": "wake",
                        "reason": "daemon_unhealthy",
                        "payload": {"heartbeat_age_secs": hb_age},
                    }
                return {"action": "silent", "reason": "daemon_unhealthy_throttled", "heartbeat_age_secs": hb_age}
            else:
                # 曾发过异常告警，恢复后清除状态并报一次喜
                hb_alert = self._get_kv(conn, "heartbeat_alert")
                if hb_alert and hb_alert.get("last_woke_at"):
                    if not dry_run:
                        conn.execute("DELETE FROM kv_state WHERE key = 'heartbeat_alert'")
                    return {
                        "action": "wake",
                        "reason": "daemon_recovered",
                        "payload": {"heartbeat_age_secs": hb_age},
                    }

            return {"action": "silent", "reason": "idle", "heartbeat_age_secs": hb_age}

    def heartbeat_age(self, now: int | None = None) -> int | None:
        if not self.heartbeat_path.exists():
            return None
        ts = int(time.time()) if now is None else int(now)
        try:
            mtime = int(self.heartbeat_path.stat().st_mtime)
            return max(0, ts - mtime)
        except OSError:
            return None

    def touch_heartbeat(self) -> None:
        self.heartbeat_path.write_text(str(int(time.time())), encoding="utf-8")

    # ---------- KV 状态与 Daemon 告警管理 ----------

    def _get_kv(self, conn: sqlite3.Connection, key: str) -> Any:
        row = conn.execute("SELECT value_json FROM kv_state WHERE key = ?", (key,)).fetchone()
        if not row:
            return None
        try:
            return json.loads(row["value_json"])
        except Exception:
            return None

    def _set_kv(self, conn: sqlite3.Connection, key: str, value: Any, ts: int) -> None:
        conn.execute(
            """
            INSERT INTO kv_state(key, value_json, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at
            """,
            (key, json.dumps(value, ensure_ascii=False), ts),
        )

    def get_kv(self, key: str, default: Any = None) -> Any:
        conn = self._connect()
        try:
            val = self._get_kv(conn, key)
            return default if val is None else val
        finally:
            conn.close()

    def set_kv(self, key: str, value: Any) -> None:
        ts = int(time.time())
        with self._tx() as conn:
            self._set_kv(conn, key, value, ts)

    def delete_kv(self, key: str) -> None:
        with self._tx() as conn:
            conn.execute("DELETE FROM kv_state WHERE key = ?", (key,))

    # ---------- 事务级发送幂等账本与审计 ----------

    def resolve_send_intent(self, idem_key: str, to_user_id: str) -> tuple[str, bool]:
        """先落意图再调接口：同一 idem_key 已成功则直接跳过，未确认则复用同一 client_id。"""
        ts = int(time.time())
        with self._tx() as conn:
            row = conn.execute(
                "SELECT client_id, status FROM send_ledger WHERE idem_key = ?",
                (idem_key,),
            ).fetchone()
            if row:
                return str(row["client_id"]), (row["status"] == "sent")
            client_id = f"mwz-{secrets.token_hex(6)}"
            conn.execute(
                "INSERT INTO send_ledger(idem_key, client_id, to_user_id, status, created_at) VALUES (?, ?, ?, 'pending', ?)",
                (idem_key, client_id, to_user_id, ts),
            )
            return client_id, False

    def mark_send_sent(self, idem_key: str, message_id: str | None = None) -> None:
        ts = int(time.time())
        with self._tx() as conn:
            conn.execute(
                "UPDATE send_ledger SET status = 'sent', message_id = ?, sent_at = ? WHERE idem_key = ?",
                (message_id, ts, idem_key),
            )

    def record_audit(
        self,
        direction: str,
        to_user_id: str,
        client_id: str | None,
        result: str,
        error: str | None = None,
        elapsed_ms: int | None = None,
    ) -> None:
        ts = int(time.time())
        with self._tx() as conn:
            conn.execute(
                """
                INSERT INTO send_audit(at, direction, to_user_id, client_id, result, error, elapsed_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (ts, direction, to_user_id, client_id, result, error, elapsed_ms),
            )

    def inbox_counts(self) -> dict[str, int]:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT status, COUNT(*) AS c FROM inbox GROUP BY status").fetchall()
            counts = {"ready": 0, "leased": 0, "acked": 0}
            for r in rows:
                counts[str(r["status"])] = int(r["c"])
            return counts
        finally:
            conn.close()

    def recent_audits(self, limit: int = 10) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT at, direction, result, error, elapsed_ms FROM send_audit ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    # ---------- 一键从既有 JSON 格式 iLink 桥接数据目录零重扫码无损迁移 ----------

    def migrate_from_legacy(self, old_data_dir: Path) -> dict[str, Any]:
        """无损导入既有 JSON 目录中的 session.json、owner.json、contacts.json 与 seen_ids.json（零重扫码！）。"""
        src = Path(old_data_dir).expanduser().resolve()
        if not src.exists():
            raise FileNotFoundError(f"旧数据目录不存在: {src}")

        report: dict[str, Any] = {"source": str(src), "target": str(self.data_dir), "imported": []}

        old_sess = load_json_safe(src / "session.json", {})
        if isinstance(old_sess, dict) and old_sess.get("bot_token"):
            self.save_session(old_sess)
            report["imported"].append("session.json")

        old_owner = load_json_safe(src / "owner.json", {})
        if isinstance(old_owner, dict) and (old_owner.get("owner_id") or old_owner.get("owner_ids")):
            atomic_write_json(self.owner_path, old_owner, mode=0o600)
            report["imported"].append("owner.json")

        old_contacts = load_json_safe(src / "contacts.json", {})
        if isinstance(old_contacts, dict) and old_contacts:
            count_c = 0
            for uid, cdata in old_contacts.items():
                if not isinstance(cdata, dict):
                    continue
                self.upsert_contact(
                    user_id=str(uid),
                    context_token=cdata.get("context_token"),
                    typing_ticket=cdata.get("typing_ticket"),
                    now=int(cdata.get("updated_at") or time.time()),
                )
                count_c += 1
            report["imported"].append(f"contacts.json ({count_c} contacts)")

        old_seen = load_json_safe(src / "seen_ids.json", [])
        if isinstance(old_seen, list) and old_seen:
            self.mark_seen_many([str(x) for x in old_seen])
            report["imported"].append(f"seen_ids.json ({len(old_seen)} ids)")

        return report
