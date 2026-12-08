"""文件读取器：按 path 读取文件并转成表（04_LOCAL_ENGINE.md 第 4.2 节）。

文件只能从允许的目录中读取（约束 C4）。读取的行数超过 limit 时报错，不截断（Q26）。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Protocol

import pandas as pd

from dag_engine.errors import DagError
from dag_engine.policies import is_path_allowed

FORMATS = ("csv", "json", "jsonl", "parquet")
DEFAULT_LIMIT = 5000


class FileReader(Protocol):
    def size(self, path: str) -> int: ...

    def read(self, path: str, format: str | None = None, limit: int | None = None) -> pd.DataFrame: ...


class LocalFileReader:
    """从本地目录读取文件。当前项目用它代替 HOFS。"""

    name = "local"

    def __init__(self, root: str | Path = ".", allowed_dirs: tuple[str, ...] = ("data",),
                 default_limit: int = DEFAULT_LIMIT) -> None:
        self.root = Path(root).resolve()
        self.allowed_dirs = tuple(allowed_dirs)
        self.default_limit = default_limit

    def is_allowed(self, path: str) -> bool:
        return is_path_allowed(path, self.allowed_dirs)

    def resolve(self, path: str) -> Path:
        """把 DSL 中的相对路径转成实际路径。路径不在允许的目录内，或者指向目录之外时报错。"""
        if not self.is_allowed(path):
            raise DagError(f"文件路径 {path!r} 不在允许的目录之内（允许的目录：{', '.join(self.allowed_dirs) or '无'}）",
                           code="FILE_PATH", rule="V14")
        target = (self.root / path).resolve()
        if not target.is_relative_to(self.root):
            raise DagError(f"文件路径 {path!r} 指向了根目录之外", code="FILE_PATH", rule="V14")
        return target

    def size(self, path: str) -> int:
        target = self.resolve(path)
        if not target.is_file():
            raise DagError(f"文件不存在：{path}", code="FILE_NOT_FOUND")
        return target.stat().st_size

    def read(self, path: str, format: str | None = None, limit: int | None = None) -> pd.DataFrame:
        target = self.resolve(path)
        kind = (format or target.suffix.lstrip(".")).lower()
        limit = DEFAULT_LIMIT if limit is None else int(limit)
        if kind not in FORMATS:
            raise DagError(f"不支持的文件格式：{format or target.suffix!r}，可用：{', '.join(FORMATS)}", code="FILE_FORMAT")
        if not target.is_file():
            raise DagError(f"文件不存在：{path}", code="FILE_NOT_FOUND")
        try:
            frame = self._load(target, kind, limit)
        except DagError:
            raise
        except Exception as exc:  # noqa: BLE001 - 解析文件时的各种错误都转成带错误码的错误
            raise DagError(f"读取文件 {path} 失败：{exc}", code="FILE_READ") from exc
        if len(frame) > limit:
            raise DagError(f"文件 {path} 的行数超过 limit={limit}，没有截断", code="ROW_LIMIT")
        return frame

    @staticmethod
    def _load(target: Path, kind: str, limit: int) -> pd.DataFrame:
        if kind == "csv":
            # 多读一行，用来判断文件是否超过了 limit
            return pd.read_csv(target, nrows=limit + 1, encoding=_encoding(target))
        if kind == "json":
            with target.open(encoding="utf-8") as handle:
                data = json.load(handle)
            return _records(data)
        if kind == "jsonl":
            with target.open(encoding="utf-8") as handle:
                rows = [json.loads(line) for line in handle if line.strip()]
            return _records(rows)
        try:
            import pyarrow  # noqa: F401
        except ImportError as exc:
            raise DagError("读取 parquet 文件需要安装 pyarrow", code="FILE_FORMAT") from exc
        return pd.read_parquet(target)


def _encoding(target: Path) -> str:
    with target.open("rb") as handle:
        sample = handle.read(4)
    return "utf-8-sig" if sample.startswith(b"\xef\xbb\xbf") else "utf-8"


def _records(data) -> pd.DataFrame:
    if isinstance(data, dict) and "data" in data:
        data = data["data"]
    if isinstance(data, dict):
        return pd.DataFrame(data)
    if isinstance(data, list):
        return pd.DataFrame(data)
    raise DagError("JSON 文件的内容不是记录的数组，也不是列为键的对象", code="FILE_FORMAT")


__all__ = ["FileReader", "LocalFileReader", "FORMATS", "DEFAULT_LIMIT"]
