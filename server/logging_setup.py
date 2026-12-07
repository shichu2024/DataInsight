"""Project logging: rotating file, console and an in-memory ring buffer.

Logs are written to ``logs/datainsight.log`` (rotating) and mirrored to stdout so
``run.ps1`` shows them live.  The ring buffer backs the ``/api/logs`` viewer
without re-reading the whole file.
"""
from __future__ import annotations

import logging
import logging.handlers
import os
import sys
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOG_DIR = Path(os.environ.get("DATAINSIGHT_LOG_DIR", ROOT / "logs"))
LOG_FILE = LOG_DIR / "datainsight.log"
MAX_BYTES = int(os.environ.get("DATAINSIGHT_LOG_MAX_BYTES", str(5 * 1024 * 1024)))
BACKUP_COUNT = int(os.environ.get("DATAINSIGHT_LOG_BACKUPS", "5"))
RING_SIZE = int(os.environ.get("DATAINSIGHT_LOG_RING", "800"))

LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40, "CRITICAL": 50}


@dataclass
class LogRecordView:
    ts: str
    level: str
    logger: str
    message: str
    thread: str

    def to_dict(self) -> dict:
        return {
            "ts": self.ts,
            "level": self.level,
            "logger": self.logger,
            "message": self.message,
            "thread": self.thread,
        }


class RingBufferHandler(logging.Handler):
    def __init__(self, capacity: int = RING_SIZE):
        super().__init__()
        self.buffer: deque[LogRecordView] = deque(maxlen=capacity)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            self.buffer.append(
                LogRecordView(
                    ts=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(record.created))
                    + f".{int(record.msecs):03d}",
                    level=record.levelname,
                    logger=record.name,
                    message=record.getMessage()
                    + (f" | {record.exc_text.splitlines()[0]}" if record.exc_text else ""),
                    thread=record.threadName or "",
                )
            )
        except Exception:  # pragma: no cover - logging must never raise
            pass


_RING = RingBufferHandler()
_CONFIGURED = False


def setup_logging(level: str | None = None) -> Path:
    """Configure root logging once; returns the log file path."""
    global _CONFIGURED
    if _CONFIGURED:
        return LOG_FILE
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    root = logging.getLogger()
    root.setLevel(logging.DEBUG)

    formatter = logging.Formatter(
        fmt="%(asctime)s.%(msecs)03d | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    file_handler = logging.handlers.RotatingFileHandler(
        LOG_FILE,
        maxBytes=MAX_BYTES,
        backupCount=BACKUP_COUNT,
        encoding="utf-8",
    )
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(formatter)
    root.addHandler(file_handler)

    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.INFO)
    console.setFormatter(formatter)
    root.addHandler(console)

    _RING.setLevel(logging.DEBUG)
    root.addHandler(_RING)

    logging.getLogger("datainsight").setLevel(LEVELS.get((level or "INFO").upper(), logging.INFO))
    _CONFIGURED = True
    logging.getLogger("datainsight.app").info(
        "logging initialized file=%s level=%s", LOG_FILE, level or "INFO"
    )
    return LOG_FILE


def get_logger(name: str) -> logging.Logger:
    if not name.startswith("datainsight"):
        name = f"datainsight.{name}"
    return logging.getLogger(name)


def recent_logs(limit: int = 200, level: str = "", query: str = "") -> list[dict]:
    limit = max(1, min(int(limit or 200), RING_SIZE))
    threshold = LEVELS.get((level or "").upper(), 0)
    needle = (query or "").strip().lower()
    rows = []
    for entry in reversed(_RING.buffer):
        if threshold and LEVELS.get(entry.level, 0) < threshold:
            continue
        if needle and needle not in (entry.message + " " + entry.logger).lower():
            continue
        rows.append(entry.to_dict())
        if len(rows) >= limit:
            break
    return list(reversed(rows))


def log_stats() -> dict:
    rows = list(_RING.buffer)
    counts: dict[str, int] = {}
    for row in rows:
        counts[row.level] = counts.get(row.level, 0) + 1
    size = LOG_FILE.stat().st_size if LOG_FILE.exists() else 0
    return {
        "file": str(LOG_FILE),
        "size_bytes": size,
        "ring_size": len(rows),
        "counts": counts,
    }


def tail_file(lines: int = 200) -> list[str]:
    if not LOG_FILE.exists():
        return []
    try:
        with LOG_FILE.open("r", encoding="utf-8", errors="replace") as handle:
            data = handle.readlines()
        return [line.rstrip("\n") for line in data[-max(1, int(lines)) :]]
    except OSError:
        return []
