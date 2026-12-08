"""结果存储（Q49）：sink 的每项输出写入一个文件，返回它在存储中的位置。

接口是 `ResultStore`。当前项目用本地目录代替 HDFS 和 HOFS，也可以用内存中的实现。
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Iterator, Protocol

import pandas as pd

from dag_engine.errors import DagError

_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_\-]*$")


class ResultStore(Protocol):
    def write(self, run_id: str, name: str, value: Any) -> str: ...

    def read(self, location: str) -> Any: ...

    def list(self, run_id: str) -> list[str]: ...


def check_name(part: str, what: str) -> str:
    if not isinstance(part, str) or not _NAME.match(part):
        raise DagError(f"{what}的名称不合法：{part!r}，只允许字母、数字、下划线和短横线", code="STORE_NAME")
    return part


def _kind(value: Any) -> str:
    return "table" if isinstance(value, pd.DataFrame) else "object"


def to_json_text(value: Any) -> str:
    def default(item: Any) -> Any:
        return item.item() if hasattr(item, "item") else str(item)

    return json.dumps(value, ensure_ascii=False, indent=2, default=default)


class LocalResultStore:
    """本地目录：每项输出一个文件，表写成 CSV，其余写成 JSON。文件已存在时覆盖。"""

    name = "local"

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def path(self, location: str) -> Path:
        run_id, _, name = location.partition("/")
        if not name:
            raise DagError(f"输出的位置不完整：{location!r}", code="STORE_LOCATION")
        return self.root / check_name(run_id, "运行编号") / name

    def write(self, run_id: str, name: str, value: Any) -> str:
        if _kind(value) == "table":
            file_name, text = f"{check_name(name, '输出')}.csv", None
        else:
            file_name, text = f"{check_name(name, '输出')}.json", to_json_text(value)
        target = self.root / check_name(run_id, "运行编号") / file_name
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            if text is None:
                value.to_csv(target, index=False, encoding="utf-8")
            else:
                target.write_text(text, encoding="utf-8")
        except OSError as exc:
            raise DagError(f"写入输出 {name} 失败：{exc}", code="STORE_WRITE") from exc
        return f"{run_id}/{file_name}"

    def read(self, location: str) -> Any:
        target = self.path(location)
        if not target.is_file():
            raise DagError(f"输出不存在：{location}", code="STORE_NOT_FOUND")
        try:
            if target.suffix == ".csv":
                return pd.read_csv(target, encoding="utf-8")
            return json.loads(target.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise DagError(f"读取输出 {location} 失败：{exc}", code="STORE_READ") from exc

    def list(self, run_id: str) -> list[str]:
        folder = self.root / check_name(run_id, "运行编号")
        if not folder.is_dir():
            return []
        return sorted(f"{run_id}/{path.name}" for path in folder.iterdir() if path.is_file())


class InMemoryResultStore:
    """保存在内存中的结果存储。进程退出后数据消失。"""

    name = "memory"

    def __init__(self) -> None:
        self._items: dict[str, Any] = {}

    def write(self, run_id: str, name: str, value: Any) -> str:
        location = f"{check_name(run_id, '运行编号')}/{check_name(name, '输出')}.{_kind(value)}"
        self._items[location] = value.copy() if isinstance(value, pd.DataFrame) else json.loads(to_json_text(value))
        return location

    def read(self, location: str) -> Any:
        if location not in self._items:
            raise DagError(f"输出不存在：{location}", code="STORE_NOT_FOUND")
        return self._items[location]

    def list(self, run_id: str) -> list[str]:
        prefix = f"{run_id}/"
        return sorted(location for location in self._items if location.startswith(prefix))

    def items(self) -> Iterator[tuple[str, Any]]:
        return iter(self._items.items())


def preview(value: Any, limit: int = 50) -> list | None:
    """一项输出的前几行，用于界面预览和接口返回。"""
    if not isinstance(value, pd.DataFrame):
        return None
    head = value.head(limit)
    return json.loads(head.where(pd.notna(head)).astype(object).to_json(orient="records", force_ascii=False))


__all__ = ["ResultStore", "LocalResultStore", "InMemoryResultStore", "preview", "check_name", "to_json_text"]
