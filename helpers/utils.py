from __future__ import annotations

import datetime
import json
import os
import uuid
from datetime import timezone
from typing import Any, Callable, Dict, Optional

QUIET_HOURS = (22, 6)
_DEBUG_ENABLED = False
_LOGGER: Optional[Callable[..., Any]] = None


def configure_helpers(*, debug: bool = False, logger: Optional[Callable[..., Any]] = None) -> None:
    """Configure helper module behavior for debug printing and logging."""
    global _DEBUG_ENABLED, _LOGGER
    _DEBUG_ENABLED = debug
    _LOGGER = logger


def _quiet_hours_now(now: Optional[datetime.datetime] = None) -> bool:
    """Return True if we are between QUIET_HOURS (local time)."""
    reference = now or datetime.datetime.now()
    return QUIET_HOURS[0] <= reference.hour or reference.hour < QUIET_HOURS[1]


def _dbg(msg: str, **ctx: Any) -> None:
    if not _DEBUG_ENABLED:
        return
    extras = (
        " | " + " ".join(f"{k}={v}" for k, v in ctx.items())
    ) if ctx else ""
    print("[DBG]", msg, extras)


def _safe_log(channel: str, message: str, level: str = "INFO") -> None:
    """Use configured logger if available; fallback to print."""
    logger = _LOGGER
    if callable(logger):
        try:
            logger(channel, message, level=level)
            return
        except TypeError:
            try:
                logger(channel, message)
                return
            except Exception:
                pass
        except Exception:
            pass
    print(f"[{level}][{channel}] {message}")


def _load(path: str, default: Any):
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return json.load(handle)
    except Exception:
        return default


def _save(path: str, obj: Any) -> None:
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(obj, handle, indent=2, default=str)


def today_str() -> str:
    return datetime.datetime.now().strftime("%Y-%m-%d")


def _now_utc() -> datetime.datetime:
    return datetime.datetime.now(timezone.utc)


def _age_seconds(iso: str) -> Optional[float]:
    if not iso:
        return None
    try:
        ts = datetime.datetime.fromisoformat(iso.replace("Z", "+00:00"))
        return (_now_utc() - ts).total_seconds()
    except Exception:
        return None


def count_trades_today(log_path: str) -> int:
    if not os.path.exists(log_path):
        return 0
    target, total = today_str(), 0
    with open(log_path, "r", encoding="utf-8") as handle:
        for line in handle:
            if line.startswith(target):
                total += 1
    return total


def _guid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"
