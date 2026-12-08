"""引用占位符 ${节点id} 和 ${节点id.路径} 的解析与替换（01_DSL.md 第 6 节）。"""

from __future__ import annotations

import json
import re
from typing import Any, Callable

from dag_engine.errors import DslError
from dag_engine.model import Ref

_ID = r"[A-Za-z_][A-Za-z0-9_]*"
_WHOLE = re.compile(rf"^\$\{{({_ID})((?:\.{_ID})*)\}}$")
_INSIDE = re.compile(rf"\$\{{({_ID})((?:\.{_ID})*)\}}")


def _ref(node_id: str, path_text: str) -> Ref:
    return Ref(node_id, tuple(p for p in path_text.split(".") if p))


def parse_ref(text: Any, *, where: str = "引用") -> Ref:
    """把 '${a.b}' 这样的字符串解析成 Ref。写法不对时抛出 DslError。"""
    if not isinstance(text, str):
        raise DslError(f"{where}必须是字符串", code="DSL_REF_SYNTAX", rule="V16")
    match = _WHOLE.match(text.strip())
    if not match:
        raise DslError(f"{where}的写法不对：{text!r}，应写成 ${{节点id}} 或 ${{节点id.输出路径}}",
                       code="DSL_REF_SYNTAX", rule="V16")
    return _ref(match.group(1), match.group(2))


def find_refs(value: Any) -> list[Ref]:
    """找出一个值（可以是嵌套的 dict、list、标量）中出现的全部引用。"""
    found: list[Ref] = []

    def walk(item: Any) -> None:
        if isinstance(item, str):
            for match in _INSIDE.finditer(item):
                found.append(_ref(match.group(1), match.group(2)))
        elif isinstance(item, dict):
            for val in item.values():
                walk(val)
        elif isinstance(item, list):
            for val in item:
                walk(val)

    walk(value)
    return found


def _to_text(value: Any) -> str:
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, default=str)


def resolve_value(value: Any, lookup: Callable[[Ref], Any]) -> Any:
    """把值中的占位符替换成上游的输出。

    整个字符串就是一个占位符时，结果是该路径上的对象本身（D17）；
    占位符只是字符串的一部分时，结果仍是字符串，对象转成文本后嵌入。
    """
    if isinstance(value, str):
        match = _WHOLE.match(value.strip())
        if match:
            return lookup(_ref(match.group(1), match.group(2)))
        return _INSIDE.sub(lambda m: _to_text(lookup(_ref(m.group(1), m.group(2)))), value)
    if isinstance(value, dict):
        return {k: resolve_value(v, lookup) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve_value(v, lookup) for v in value]
    return value
