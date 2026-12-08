"""零 systemd 依赖的轻量常驻后台守护进程（setsid + flock 单实例锁 + 错误指数退避）。

专为无 D-Bus / 无 systemd --user 的云端容器（如 Meta Muse VM）设计：
- 仅由本进程负责与微信 iLink 服务器维持长轮询，将收到的主人消息原子写入 SQLite WAL；
- 收到主人新消息瞬间立即点亮“对方正在输入...”提示；
- 网络瞬断时指数退避（2s -> 4s -> 8s -> ... -> 60s）并自动轮转日志，绝不刷爆磁盘；
- 每轮更新 daemon.heartbeat，供 10ms 纯本地 Hook 与自愈拉活机制瞬间感知存活。
"""

from __future__ import annotations

import http.client
import logging
import os
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Callable

from .ilink import ILinkClient
from .store import ZeroStore

POLL_TIMEOUT_SECS = 18  # 主动短于出口网关/iLink 约 20~22s 的空闲断链线，消除 RemoteDisconnected 风暴

try:
    import fcntl
except ImportError:  # Windows 开发单测环境兜底
    fcntl = None  # type: ignore


def _build_logger(log_path: Path) -> logging.Logger:
    logger = logging.getLogger(f"mwz.daemon.{log_path}")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        handler = RotatingFileHandler(str(log_path), maxBytes=512 * 1024, backupCount=2, encoding="utf-8")
        handler.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s %(message)s", "%Y-%m-%d %H:%M:%S"))
        logger.addHandler(handler)
    return logger


def is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def get_daemon_status(store: ZeroStore) -> dict[str, Any]:
    pid = None
    if store.pid_path.exists():
        try:
            pid = int(store.pid_path.read_text(encoding="utf-8").strip())
        except Exception:
            pid = None
    alive = bool(pid and is_pid_alive(pid))
    hb_age = store.heartbeat_age()
    return {
        "running": alive,
        "pid": pid if alive else None,
        "heartbeat_age_secs": hb_age,
        "heartbeat_fresh": hb_age is not None and hb_age <= 90,
        "log_file": str(store.data_dir / "daemon.log"),
    }


def start_daemon_background(store: ZeroStore) -> dict[str, Any]:
    """用 setsid / start_new_session 启动脱离终端的常驻守护进程（幂等：已在跑则直接返回）。"""
    st = get_daemon_status(store)
    if st["running"] and st["heartbeat_fresh"]:
        return {"started": False, "already_running": True, **st}

    cmd = [sys.executable, "-m", "muse_wx_zero.cli", "--data-dir", str(store.data_dir), "daemon", "run"]
    env = os.environ.copy()
    env["MWZ_DATA_DIR"] = str(store.data_dir)
    # 保障模块所在根目录进入 PYTHONPATH（支持未 pip install 直接运行）
    pkg_parent = str(Path(__file__).resolve().parent.parent)
    existing_pp = env.get("PYTHONPATH", "")
    if pkg_parent not in existing_pp.split(os.pathsep):
        env["PYTHONPATH"] = f"{pkg_parent}{os.pathsep}{existing_pp}" if existing_pp else pkg_parent

    log_file = open(store.data_dir / "daemon.stderr.log", "ab")
    try:
        kwargs: dict[str, Any] = {
            "stdin": subprocess.DEVNULL,
            "stdout": log_file,
            "stderr": log_file,
            "env": env,
            "close_fds": True,
        }
        if os.name == "nt":
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS
        else:
            kwargs["start_new_session"] = True
        proc = subprocess.Popen(cmd, **kwargs)
    finally:
        log_file.close()

    # 最多等 2 秒确认写下 PID 与首次心跳
    for _ in range(10):
        time.sleep(0.2)
        cur = get_daemon_status(store)
        if cur["running"]:
            return {"started": True, "already_running": False, **cur}
    return {"started": True, "pid": proc.pid, "warning": "daemon spawned, waiting for first heartbeat"}


def stop_daemon(store: ZeroStore) -> dict[str, Any]:
    st = get_daemon_status(store)
    if not st["running"] or not st["pid"]:
        store.pid_path.unlink(missing_ok=True)
        return {"stopped": True, "was_running": False}
    pid = int(st["pid"])
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        pass
    for _ in range(45):
        if not is_pid_alive(pid):
            break
        time.sleep(0.2)
    store.pid_path.unlink(missing_ok=True)
    return {"stopped": not is_pid_alive(pid), "was_running": True, "pid": pid}


def _is_normal_poll_reset(exc: Exception, elapsed_secs: float) -> bool:
    """区分长轮询正常空闲到期/对端网关挂断 vs 真正快速网络异常。

    - 客户端主动超时（TimeoutError / socket.timeout / SSL read timeout）：长轮询正常结束，应 0.2s 立即续连，绝不退避。
    - 持续 >= 5s 后对端正常关闭（RemoteDisconnected / ConnectionResetError / IncompleteRead）：网关空闲断开，同样 0.2s 立即续连。
    """
    if isinstance(exc, (TimeoutError, socket.timeout)):
        return True
    if isinstance(exc, ssl.SSLError) and "timed out" in str(exc).lower():
        return True
    if isinstance(exc, urllib.error.URLError):
        reason = exc.reason
        if isinstance(reason, (TimeoutError, socket.timeout)):
            return True
        if isinstance(reason, ssl.SSLError) and "timed out" in str(reason).lower():
            return True
        if elapsed_secs >= 5.0 and isinstance(
            reason, (http.client.RemoteDisconnected, http.client.IncompleteRead, ConnectionResetError)
        ):
            return True
    if elapsed_secs >= 5.0 and isinstance(
        exc, (http.client.RemoteDisconnected, http.client.IncompleteRead, ConnectionResetError)
    ):
        return True
    return False


def _fire_typing_async(client: ILinkClient, senders: list[str]) -> None:
    """异步点亮“对方正在输入...”，零阻塞 Daemon 立即进入下一轮 getupdates。"""
    if not senders:
        return

    def _worker() -> None:
        for sender in senders:
            try:
                client.set_typing(sender, "start")
            except Exception:
                pass

    threading.Thread(target=_worker, name="mwz-typing", daemon=True).start()


def _warm_owner_ticket_async(client: ILinkClient, store: ZeroStore) -> None:
    """后台预热主人的 typing_ticket，收到消息瞬间可直接发 sendtyping（省掉 1 次跨洋 getconfig）。"""
    owner = store.primary_owner_id()
    if not owner:
        return

    def _worker() -> None:
        try:
            client.warm_typing_ticket(owner)
        except Exception:
            pass

    threading.Thread(target=_worker, name="mwz-warm-ticket", daemon=True).start()


def _sleep_with_heartbeat(
    store: ZeroStore,
    seconds: float,
    should_stop: Callable[[], bool],
    tick_secs: float = 10.0,
) -> None:
    """分段休眠并周期性续命心跳，避免长退避期间触发心跳过期误报，同时 1s 级响应退出信号。"""
    deadline = time.monotonic() + max(0.0, seconds)
    while not should_stop():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        chunk = min(remaining, tick_secs)
        chunk_end = time.monotonic() + chunk
        while not should_stop():
            left = chunk_end - time.monotonic()
            if left <= 0:
                break
            time.sleep(min(left, 1.0))
        if not should_stop():
            store.touch_heartbeat()


def run_daemon_forever(store: ZeroStore, max_rounds: int | None = None) -> int:
    """守护进程主循环：flock 单实例互斥 -> getupdates 长轮询 -> 入 SQLite -> 心跳 -> 退避。"""
    lock_fd = open(store.lock_path, "w", encoding="utf-8")
    if fcntl is not None:
        try:
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock_fd.close()
            return 0  # 已有实例运行，安静退出

    logger = _build_logger(store.data_dir / "daemon.log")
    store.pid_path.write_text(str(os.getpid()), encoding="utf-8")
    stop_flag = False

    def _on_signal(signum, _frame):
        nonlocal stop_flag
        stop_flag = True
        logger.info("收到终止信号 %s，准备优雅退出", signum)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _on_signal)
        except Exception:
            pass

    client = ILinkClient(store)
    backoff = 1
    fast_err_streak = 0
    rounds = 0
    last_warm_at = 0.0
    logger.info("muse-wechat-zero daemon 启动 (pid=%s, data_dir=%s, poll_timeout=%ss)", os.getpid(), store.data_dir, POLL_TIMEOUT_SECS)
    _warm_owner_ticket_async(client, store)
    last_warm_at = time.monotonic()

    try:
        while not stop_flag:
            if max_rounds is not None and rounds >= max_rounds:
                break
            rounds += 1
            store.touch_heartbeat()
            # 每 7 分钟后台静默续热一次 typing_ticket，确保首响 1 秒内亮起“正在输入...”
            if time.monotonic() - last_warm_at >= 420:
                _warm_owner_ticket_async(client, store)
                last_warm_at = time.monotonic()

            t_poll = time.monotonic()
            try:
                res = client.poll_once(download_media=True, timeout=POLL_TIMEOUT_SECS)
            except Exception as e:
                elapsed = time.monotonic() - t_poll
                store.touch_heartbeat()
                if _is_normal_poll_reset(e, elapsed):
                    # 正常长轮询到期或网关空闲挂断：绝不指数退避，0.2s 立即续连！
                    fast_err_streak = 0
                    backoff = 1
                    store.delete_kv("last_poll_error")
                    _sleep_with_heartbeat(store, 0.2, lambda: stop_flag)
                    continue
                fast_err_streak += 1
                wait_secs = 1 if fast_err_streak <= 2 else backoff
                logger.warning("POLL_ERROR (%s, elapsed=%.1fs, streak=%d), %ss 后重试", type(e).__name__, elapsed, fast_err_streak, wait_secs)
                store.set_kv("last_poll_error", {"at": int(time.time()), "error": f"{type(e).__name__}: {str(e)[:120]}"})
                _sleep_with_heartbeat(store, wait_secs, lambda: stop_flag)
                if fast_err_streak >= 2:
                    backoff = min(15, backoff * 2)
                continue

            store.touch_heartbeat()
            status = res.get("status")
            if res.get("ok"):
                fast_err_streak = 0
                backoff = 1
                store.delete_kv("last_poll_error")
                enqueued = int(res.get("enqueued") or 0)
                if enqueued > 0:
                    logger.info("入队 %d 条新消息 (senders=%s)", enqueued, res.get("senders"))
                    # 异步秒亮“正在输入”，绝不阻塞下一轮 getupdates 监听连发消息
                    _fire_typing_async(client, list(res.get("senders") or []))
            elif status == "NO_TOKEN":
                logger.info("未登录（缺少 session.json），休眠 15s 等待登录")
                _sleep_with_heartbeat(store, 15, lambda: stop_flag)
            elif status in ("TOKEN_STALE", "TOKEN_EXPIRED"):
                logger.warning("会话状态异常: %s，休眠 %ss", status, backoff)
                _sleep_with_heartbeat(store, backoff, lambda: stop_flag)
                backoff = min(30, backoff * 2)
            else:
                logger.warning("轮询异常返回: %s，%ss 后重试", status, backoff)
                _sleep_with_heartbeat(store, backoff, lambda: stop_flag)
                backoff = min(15, backoff * 2)
    finally:
        store.pid_path.unlink(missing_ok=True)
        try:
            lock_fd.close()
        except Exception:
            pass
        logger.info("muse-wechat-zero daemon 已退出")
    return 0
