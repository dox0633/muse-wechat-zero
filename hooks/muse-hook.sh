#!/usr/bin/env bash
# muse-wechat-zero: 纯本地极速 Muse Hook 检测脚本（0 网络请求、0 重复唤醒、自动拉活 Daemon）
# 兼容 Meta Muse 原生 $HATCH_HOOK_RUNTIME（提供 wake / silent / log 函数）。
set -euo pipefail

if [ -n "${HATCH_HOOK_RUNTIME:-}" ] && [ -f "${HATCH_HOOK_RUNTIME}" ]; then
  # shellcheck disable=SC1090
  source "${HATCH_HOOK_RUNTIME}"
else
  # 独立调试/单测兜底协议函数（用显式 if 判空，避免 Bash 默认值展开嵌花括号多拼右括号）
  wake() { local p="${2:-}"; if [ -z "${p}" ]; then p='{}'; fi; printf 'WAKE|%s|%s\n' "$1" "${p}"; }
  silent() { printf 'SILENT|%s\n' "${1:-ok}"; }
  log() { printf '[mwz-hook] %s\n' "$*" >&2; }
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="${MWZ_REPO_DIR:-$(cd "${SCRIPT_DIR}/.." && pwd)}"
DATA_DIR="${MWZ_DATA_DIR:-${HOME}/.muse-wechat-zero}"
PYTHON_BIN="${MWZ_PYTHON:-python3}"
COOLDOWN_SECS="${MWZ_WAKE_COOLDOWN:-90}"
DEBOUNCE_SECS="${MWZ_BURST_DEBOUNCE:-0}"
HB_MAX_AGE="${MWZ_HB_MAX_AGE:-90}"
AUTO_CLAIM_LEASE="${MWZ_AUTO_CLAIM_LEASE:-240}"
DRY_RUN="${HATCH_HOOK_DRY_RUN:-0}"

export PYTHONPATH="${REPO_DIR}${PYTHONPATH:+:${PYTHONPATH}}"
export MWZ_DATA_DIR="${DATA_DIR}"

# 单次 Python 进程完成：守护进程存活检查/自动拉活 + 本地 SQLite <10ms 判定与预认领直投（避免多次拉起解释器）
OUT="$("${PYTHON_BIN}" - "${DATA_DIR}" "${COOLDOWN_SECS}" "${DEBOUNCE_SECS}" "${HB_MAX_AGE}" "${AUTO_CLAIM_LEASE}" "${DRY_RUN}" <<'PY'
import json, sys
from pathlib import Path
from muse_wx_zero.daemon import get_daemon_status, start_daemon_background
from muse_wx_zero.store import ZeroStore

data_dir = Path(sys.argv[1])
cooldown = int(sys.argv[2])
debounce = int(sys.argv[3])
hb_max = int(sys.argv[4])
auto_claim = int(sys.argv[5])
dry = sys.argv[6] == "1"

store = ZeroStore(data_dir)
if not dry and store.session_path.exists():
    st = get_daemon_status(store)
    if not (st["running"] and st["heartbeat_fresh"]):
        start_daemon_background(store)

res = store.evaluate_hook(
    wake_cooldown_secs=cooldown,
    burst_debounce_secs=debounce,
    heartbeat_max_age_secs=hb_max,
    dry_run=dry,
    auto_claim_lease_secs=auto_claim,
)
print(res.get("action", "silent"))
print(res.get("reason", "idle"))
print(json.dumps(res.get("payload", {}), ensure_ascii=False))
PY
)" || {
  log "hook-check failed"
  silent "hook_check_error"
  exit 0
}

ACTION="$(printf '%s\n' "${OUT}" | sed -n '1p')"
REASON="$(printf '%s\n' "${OUT}" | sed -n '2p')"
PAYLOAD="$(printf '%s\n' "${OUT}" | sed -n '3p')"

if [ "${ACTION}" = "wake" ]; then
  log "wake triggered: reason=${REASON}"
  if [ -z "${PAYLOAD}" ]; then
    PAYLOAD='{}'
  fi
  wake "${REASON}" "${PAYLOAD}"
else
  silent "${REASON:-idle}"
fi
