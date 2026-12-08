"""路径解析、原子文件写入与安全权限工具。"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

CHANNEL_VERSION = "2.4.10"
DEFAULT_BASE_URL = "https://ilinkai.weixin.qq.com"
CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"
MEDIA_MAX_BYTES = 100 * 1024 * 1024  # 100 MiB


def get_data_dir(override: str | Path | None = None) -> Path:
    """解析私有运行数据目录（session/db/media 严禁提交至 Git）。"""
    raw = override or os.environ.get("MWZ_DATA_DIR") or os.environ.get("ILINK_DATA_DIR")
    if raw:
        p = Path(raw).expanduser().resolve()
    else:
        p = (Path.home() / ".muse-wechat-zero").resolve()
    p.mkdir(parents=True, exist_ok=True)
    _chmod_safe(p, 0o700)
    return p


def _chmod_safe(path: Path, mode: int) -> None:
    if os.name == "nt":
        return
    try:
        os.chmod(path, mode)
    except OSError:
        pass


def atomic_write_json(path: Path, data: Any, mode: int = 0o600) -> None:
    """原子落盘 JSON 文件，崩溃不损坏原文件，并自动收紧权限。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        _chmod_safe(tmp_path, mode)
        os.replace(tmp_path, path)
    except Exception:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def load_json_safe(path: Path, default: Any) -> Any:
    """安全读取 JSON；不存在或损坏时返回 default 而不崩溃。"""
    if not path.exists():
        return default
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data
    except Exception:
        return default
