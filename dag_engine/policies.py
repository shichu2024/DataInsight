"""两项白名单检查：file 节点的路径和 api 节点的地址（约束 C4）。校验器和客户端共用。"""

from __future__ import annotations

import re

_DRIVE = re.compile(r"^[A-Za-z]:")


def is_path_allowed(path: str, allowed_dirs: tuple[str, ...] | list[str]) -> bool:
    """相对路径，不含 `..`，并且落在某个允许的目录之内。"""
    text = path.strip().replace("\\", "/")
    if not text or text.startswith("/") or _DRIVE.match(text):
        return False
    parts = [seg for seg in text.split("/") if seg not in ("", ".")]
    if not parts or ".." in parts:
        return False
    for allowed in allowed_dirs:
        prefix = [seg for seg in allowed.replace("\\", "/").split("/") if seg]
        if prefix and parts[:len(prefix)] == prefix:
            return True
    return False


def is_url_allowed(url: str, allowed_prefixes: tuple[str, ...] | list[str]) -> bool:
    """地址只写路径（不带协议和主机），并且落在允许的前缀之内。"""
    text = url.strip()
    if not text.startswith("/") or text.startswith("//") or "://" in text or any(ch.isspace() for ch in text):
        return False
    parts = [seg for seg in text.split("?")[0].split("/") if seg]
    for prefix in allowed_prefixes:
        prefix_parts = [seg for seg in prefix.split("?")[0].split("/") if seg]
        if prefix_parts and parts[:len(prefix_parts)] == prefix_parts:
            return True
    return False
