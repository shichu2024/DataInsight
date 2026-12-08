"""条件表达式：把 filter.criteria（用条件的 id 引用条件，支持 and、or、not 和括号）解析成语法树。

SQL 组装器把语法树翻译成 SQL 的条件，filter_sort 算子把它翻译成 pandas 的筛选条件，两者共用这里的解析结果。
"""

from __future__ import annotations

import re
from typing import Any, Callable

from dag_engine.errors import DagError

_TOKEN = re.compile(r"\s*(\(|\)|and(?![A-Za-z0-9_])|or(?![A-Za-z0-9_])|not(?![A-Za-z0-9_])|[A-Za-z_][A-Za-z0-9_]*)")


def parse_criteria(criteria: str | None, ids: list[str]) -> tuple | None:
    """返回 (op, ...) 形式的语法树：("and", a, b)、("or", a, b)、("not", a)、("id", 条件id)。

    criteria 为空时各条件用 and 连接。引用了不存在的条件 id、括号不配对、表达式不完整时抛出 DslError。
    """
    known = set(ids)
    if criteria is None or not criteria.strip():
        return _join("and", [("id", i) for i in ids]) if ids else None
    tokens = _tokenize(criteria)
    tree, pos = _parse_or(tokens, 0, known, criteria)
    if pos != len(tokens):
        raise DagError(f"条件表达式 {criteria!r} 在第 {tokens[pos]} 附近有多余的内容", code="DSL_CRITERIA")
    return tree


def _tokenize(text: str) -> list[str]:
    tokens, pos = [], 0
    while pos < len(text):
        match = _TOKEN.match(text, pos)
        if not match or match.end() == pos:
            rest = text[pos:].strip()
            raise DagError(f"条件表达式 {text!r} 中有无法识别的内容：{rest[:20]!r}", code="DSL_CRITERIA")
        tokens.append(match.group(1))
        pos = match.end()
    return tokens


def _join(op: str, items: list) -> tuple | None:
    items = [i for i in items if i is not None]
    if not items:
        return None
    return items[0] if len(items) == 1 else (op, *items)


def _parse_or(tokens: list[str], pos: int, known: set[str], text: str):
    items = []
    while True:
        item, pos = _parse_and(tokens, pos, known, text)
        items.append(item)
        if pos < len(tokens) and tokens[pos] == "or":
            pos += 1
            continue
        return _join("or", items), pos


def _parse_and(tokens: list[str], pos: int, known: set[str], text: str):
    items = []
    while True:
        item, pos = _parse_not(tokens, pos, known, text)
        items.append(item)
        if pos < len(tokens) and tokens[pos] == "and":
            pos += 1
            continue
        return _join("and", items), pos


def _parse_not(tokens: list[str], pos: int, known: set[str], text: str):
    if pos < len(tokens) and tokens[pos] == "not":
        item, pos = _parse_not(tokens, pos + 1, known, text)
        return ("not", item) if item is not None else None, pos
    return _parse_atom(tokens, pos, known, text)


def _parse_atom(tokens: list[str], pos: int, known: set[str], text: str):
    if pos >= len(tokens):
        raise DagError(f"条件表达式 {text!r} 不完整", code="DSL_CRITERIA")
    token = tokens[pos]
    if token == "(":
        tree, pos = _parse_or(tokens, pos + 1, known, text)
        if pos >= len(tokens) or tokens[pos] != ")":
            raise DagError(f"条件表达式 {text!r} 中的括号不配对", code="DSL_CRITERIA")
        return tree, pos + 1
    if token in (")", "and", "or"):
        raise DagError(f"条件表达式 {text!r} 中 {token!r} 的位置不对", code="DSL_CRITERIA")
    if token not in known:
        raise DagError(f"条件表达式 {text!r} 引用了不存在的条件 {token!r}", code="DSL_CRITERIA")
    return ("id", token), pos + 1


def eval_tree(tree: tuple | None, leaf: Callable[[str], Any], combine: Callable[[str, list], Any], negate: Callable[[Any], Any]):
    """按语法树求值：叶子交给 leaf，and/or 交给 combine，not 交给 negate。没有条件时返回 None。"""
    if tree is None:
        return None
    op = tree[0]
    if op == "id":
        return leaf(tree[1])
    if op == "not":
        return negate(eval_tree(tree[1], leaf, combine, negate))
    return combine(op, [eval_tree(child, leaf, combine, negate) for child in tree[1:]])
