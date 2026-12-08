"""muse-wechat-zero 统一命令行入口。"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path
from typing import Any

from . import __version__
from .config import get_data_dir
from .daemon import get_daemon_status, run_daemon_forever, start_daemon_background, stop_daemon
from .ilink import ILinkClient
from .store import ZeroStore


def _out(data: Any) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2))


def cmd_doctor(store: ZeroStore, online: bool = False) -> int:
    """真·双模健康自检（明确区分离线快照与在线探活，绝不假报 OK）。"""
    sess = store.load_session()
    owners = sorted(store.load_owner_ids())
    d_st = get_daemon_status(store)
    counts = store.inbox_counts()
    last_err = store.get_kv("last_poll_error")
    alert = store.get_kv("daemon_alert")
    primary = store.primary_owner_id()
    ctx_age = None
    if primary:
        c = store.get_contact(primary)
        if c.get("updated_at"):
            ctx_age = max(0, int(time.time()) - int(c["updated_at"]))

    checks: dict[str, Any] = {
        "version": __version__,
        "data_dir": str(store.data_dir),
        "has_token": bool(sess.get("bot_token")),
        "owner_bound": len(owners) > 0,
        "owner_count": len(owners),
        "daemon": d_st,
        "inbox": counts,
        "context_token_age_secs": ctx_age,
        "context_token_fresh_hint": (ctx_age is not None and ctx_age < 4 * 3600),
        "last_poll_error": last_err,
        "active_alert": alert,
        "recent_audits": store.recent_audits(5),
    }

    if online and sess.get("bot_token"):
        client = ILinkClient(store)
        t0 = time.monotonic()
        try:
            # 用轻量 getconfig 探活（不消费 getupdates 游标）
            if primary and store.get_freshest_context_token(primary):
                ok_probe = client.set_typing(primary, "stop")
                checks["online_probe"] = {
                    "ok": True,
                    "method": "sendtyping_stop",
                    "accepted": ok_probe,
                    "elapsed_ms": int((time.monotonic() - t0) * 1000),
                }
            else:
                checks["online_probe"] = {"ok": False, "reason": "missing_owner_or_context_token"}
        except Exception as e:
            checks["online_probe"] = {"ok": False, "error": str(e)}
    else:
        checks["online_probe"] = "skipped (pass --online to test live network)"

    healthy = bool(checks["has_token"] and checks["owner_bound"] and d_st["running"] and d_st["heartbeat_fresh"] and not alert)
    checks["verdict"] = "HEALTHY" if healthy else "DEGRADED"
    _out(checks)
    return 0 if healthy else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="muse-wx-zero", description="muse-wechat-zero: 零空转、零重复唤醒的 Meta Muse 微信桥")
    p.add_argument("--data-dir", help="指定私有数据目录（默认读取 MWZ_DATA_DIR 或 ~/.muse-wechat-zero）")
    p.add_argument("--version", action="version", version=f"muse-wechat-zero {__version__}")
    sub = p.add_subparsers(dest="cmd", required=True)

    # login / qrcode / bind
    sub.add_parser("qrcode", help="获取微信 iLink 登录二维码")
    pl = sub.add_parser("login", help="等待微信扫码登录完成")
    pl.add_argument("qrcode", help="qrcode 命令输出的二维码 ID")
    pl.add_argument("--wait", type=int, default=300, help="最长等待秒数")

    pb = sub.add_parser("bind", help="开启主人绑定窗口（首位发信人即为主人）")
    pb.add_argument("--wait", type=int, default=600)

    # daemon
    pd = sub.add_parser("daemon", help="管理零 systemd 轻常驻守护进程")
    pd.add_argument("action", choices=["start", "stop", "status", "run"])

    # hook-check (10ms 纯本地判定，供 muse-hook.sh 调用)
    ph = sub.add_parser("hook-check", help="10ms 纯本地 SQLite 唤醒判定（0 网络请求）")
    ph.add_argument("--cooldown", type=int, default=90, help="同批次唤醒冷却秒数（默认 90s，防重复唤醒）")
    ph.add_argument("--debounce", type=int, default=0, help="连发消息防抖合并秒数（默认 0s，极速唤醒）")
    ph.add_argument("--hb-max-age", type=int, default=90, help="守护进程心跳最大容忍秒数")
    ph.add_argument("--auto-claim-lease", type=int, default=0, help="大于 0 时触发 wake 同事务预认领并直投消息正文（推荐 240s）")
    ph.add_argument("--dry-run", action="store_true", help="演练模式，不写入状态")

    # inbox (claim / peek / show / extend / ack / count)
    pi = sub.add_parser("inbox", help="SQLite 收件箱与 Lease 租约操作")
    pi_sub = pi.add_subparsers(dest="inbox_cmd", required=True)
    pi_sub.add_parser("count", help="统计 ready/leased/acked 数量")
    pic = pi_sub.add_parser("claim", help="原子认领所有 ready 消息并上租约锁")
    pic.add_argument("--lease", type=int, default=300, help="租约时长（秒）")
    pip = pi_sub.add_parser("peek", help="发送前复查：合并同一主人新连发消息并续租")
    pip.add_argument("lease_id")
    pip.add_argument("--lease", type=int, default=300)
    pish = pi_sub.add_parser("show", help="查看指定 lease_id 的完整消息内容（不改状态）")
    pish.add_argument("lease_id")
    pie = pi_sub.add_parser("extend", help="延长租约锁时间")
    pie.add_argument("lease_id")
    pie.add_argument("--lease", type=int, default=300)
    pia = pi_sub.add_parser("ack", help="确认批次处理完成并释放租约")
    pia.add_argument("lease_id")

    # reply (v1.1 极速一炮三响：发前 0ms 查连发 + 多气泡同进程幂等发送 + 自动 ack)
    pr = sub.add_parser("reply", help="极速一站式回复（发前自动查连发 + 多气泡发送 + 自动 ack）")
    pr.add_argument("lease_id", help="由预认领 wake 载荷或 inbox claim 返回的 lease_id")
    pr.add_argument("text", help="回复正文（传 '-' 从 stdin 读取；单独一行 '---' 可切分多气泡）")
    pr.add_argument("--force", action="store_true", help="即使检测到刚到达的补充消息也合并后强制发出")
    pr.add_argument("--no-split", action="store_true", help="不按单独一行 '---' 切分多气泡")
    pr.add_argument("--no-ack", action="store_true", help="发送后暂不释放租约（例如后续还要紧接着 send-media）")
    pr.add_argument("--lease", type=int, default=240, help="续租秒数（默认 240s）")

    # send / proactive / send-media / typing
    ps = sub.add_parser("send", help="发送文本回复（带幂等账本与回执校验）")
    ps.add_argument("to_user_id")
    ps.add_argument("context_token")
    ps.add_argument("text", help="正文内容，传 '-' 从 stdin 读取")
    ps.add_argument("--key", dest="idem_key", help="幂等键（建议传本批首条 message_id）")

    pp = sub.add_parser("proactive", help="主动推送消息（自动取最新 context_token）")
    pp.add_argument("text", help="正文内容，传 '-' 从 stdin 读取")
    pp.add_argument("--to", dest="to_user_id", help="目标用户 ID（默认发给主 owner）")
    pp.add_argument("--key", dest="idem_key", help="幂等键")

    pm = sub.add_parser("send-media", help="发送图片/文件/视频")
    pm.add_argument("to_user_id")
    pm.add_argument("context_token")
    pm.add_argument("kind", choices=["image", "file", "video"])
    pm.add_argument("path")
    pm.add_argument("--key", dest="idem_key")

    pt = sub.add_parser("typing", help="开关“对方正在输入...”状态")
    pt.add_argument("to_user_id")
    pt.add_argument("state", choices=["start", "stop"])

    # migrate & doctor
    pmig = sub.add_parser("migrate", help="从既有 JSON 格式 iLink 数据目录零重扫码无损迁移")
    pmig.add_argument("--from", dest="old_dir", required=True, help="旧版桥接 data 目录路径")

    pdoc = sub.add_parser("doctor", help="健康自检（默认离线，加 --online 实测网络）")
    pdoc.add_argument("--online", action="store_true")

    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    store = ZeroStore(get_data_dir(args.data_dir))
    client = ILinkClient(store)

    if args.cmd == "qrcode":
        _out(client.fetch_qrcode())
        return 0
    if args.cmd == "login":
        res = client.wait_login(args.qrcode, wait_secs=args.wait)
        _out(res)
        return 0 if res.get("ok") else 1
    if args.cmd == "bind":
        res = client.bind_owner(wait_secs=args.wait)
        _out(res)
        return 0 if res.get("ok") else 1

    if args.cmd == "daemon":
        if args.action == "start":
            _out(start_daemon_background(store))
            return 0
        if args.action == "stop":
            _out(stop_daemon(store))
            return 0
        if args.action == "status":
            st = get_daemon_status(store)
            _out(st)
            return 0 if (st["running"] and st["heartbeat_fresh"]) else 1
        if args.action == "run":
            return run_daemon_forever(store)

    if args.cmd == "hook-check":
        res = store.evaluate_hook(
            wake_cooldown_secs=args.cooldown,
            burst_debounce_secs=args.debounce,
            heartbeat_max_age_secs=args.hb_max_age,
            dry_run=args.dry_run,
            auto_claim_lease_secs=args.auto_claim_lease,
        )
        _out(res)
        return 0

    if args.cmd == "inbox":
        if args.inbox_cmd == "count":
            _out(store.inbox_counts())
            return 0
        if args.inbox_cmd == "claim":
            _out(store.claim_ready_batch(lease_secs=args.lease))
            return 0
        if args.inbox_cmd == "peek":
            _out(store.peek_and_merge_new(args.lease_id, lease_secs=args.lease))
            return 0
        if args.inbox_cmd == "show":
            _out(store.get_lease_batch(args.lease_id))
            return 0
        if args.inbox_cmd == "extend":
            n = store.extend_lease(args.lease_id, lease_secs=args.lease)
            _out({"lease_id": args.lease_id, "extended_rows": n})
            return 0 if n > 0 else 1
        if args.inbox_cmd == "ack":
            n = store.ack_lease(args.lease_id)
            _out({"lease_id": args.lease_id, "acked_rows": n})
            return 0 if n > 0 else 1

    if args.cmd == "reply":
        raw_text = sys.stdin.read() if args.text == "-" else args.text
        if not raw_text or not raw_text.strip():
            _out({"ok": False, "status": "SEND_TEXT_EMPTY"})
            return 1
        merged = store.peek_and_merge_new(args.lease_id, lease_secs=args.lease)
        if not merged.get("total_count"):
            _out({"ok": False, "status": "LEASE_NOT_FOUND", "lease_id": args.lease_id})
            return 1
        if merged["new_count"] > 0 and not args.force:
            _out(
                {
                    "ok": False,
                    "status": "NEW_MESSAGES_ARRIVED",
                    "lease_id": args.lease_id,
                    "new_count": merged["new_count"],
                    "new_messages": merged["new_messages"],
                    "combined_text": merged["combined_text"],
                    "hint": "主人刚补充了新消息，请合并内容后加 --force 再次调用 reply 发出。",
                }
            )
            return 0

        if args.no_split:
            chunks = [raw_text.strip()]
        else:
            parts = re.split(r"\r?\n[ \t]*---[ \t]*\r?\n", raw_text.strip())
            chunks = [c.strip() for c in parts if c.strip()]
            if len(chunks) > 5:
                chunks = [*chunks[:4], "\n\n".join(chunks[4:])]

        uid = merged["from_user_id"]
        ctx = merged["context_token"]
        base_key = merged["first_message_id"]
        sent_ids: list[str] = []
        for idx, chunk in enumerate(chunks):
            ikey = base_key if idx == 0 else f"{base_key}-{idx + 1}"
            sres = client.send_text(uid, ctx, chunk, idem_key=ikey)
            if not sres.get("ok"):
                _out(
                    {
                        "ok": False,
                        "status": sres.get("status", "SEND_FAILED"),
                        "lease_id": args.lease_id,
                        "sent_count": len(sent_ids),
                        "failed_index": idx,
                        "detail": sres,
                    }
                )
                return 1
            sent_ids.append(str(sres.get("message_id") or sres.get("client_id") or ""))

        acked_rows = 0 if args.no_ack else store.ack_lease(args.lease_id)
        _out(
            {
                "ok": True,
                "status": "REPLY_OK",
                "lease_id": args.lease_id,
                "sent_count": len(sent_ids),
                "message_ids": sent_ids,
                "acked_rows": acked_rows,
            }
        )
        return 0

    if args.cmd == "send":
        text = sys.stdin.read() if args.text == "-" else args.text
        res = client.send_text(args.to_user_id, args.context_token, text, idem_key=args.idem_key)
        _out(res)
        return 0 if res.get("ok") else 1

    if args.cmd == "proactive":
        text = sys.stdin.read() if args.text == "-" else args.text
        res = client.send_proactive(args.to_user_id, text, idem_key=args.idem_key)
        _out(res)
        return 0 if res.get("ok") else 1

    if args.cmd == "send-media":
        mtype = {"image": 2, "file": 4, "video": 5}[args.kind]
        res = client.send_media(args.to_user_id, args.context_token, args.path, mtype, idem_key=args.idem_key)
        _out(res)
        return 0 if res.get("ok") else 1

    if args.cmd == "typing":
        ok = client.set_typing(args.to_user_id, args.state)
        _out({"ok": ok})
        return 0 if ok else 1

    if args.cmd == "migrate":
        res = store.migrate_from_legacy(Path(args.old_dir))
        _out(res)
        return 0

    if args.cmd == "doctor":
        return cmd_doctor(store, online=args.online)

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
