"""读取应用的路由配置文件（06_ROUTING.md 第 5 节，写法见 docs/DAG_ROUTING.md 第 4 节）。

环境变量 `DATAINSIGHT_DAG_ROUTING` 指定文件的路径。没有指定时使用默认的路由规则。
"""

from __future__ import annotations

import json
from pathlib import Path

import config
from dag_engine.errors import DagError
from dag_engine.executors.registry import ExecutorRegistry
from dag_engine.router.rules import RoutingRules


def load_rules() -> RoutingRules:
    """读出路由规则。文件读不到、内容不合法，或者写了引擎没有自带的执行器时，返回错误码 INVALID_ROUTING，并在信息中写明文件路径。"""
    path = config.DAG_ROUTING_FILE
    try:
        rules = RoutingRules.from_dict(json.loads(Path(path).read_text(encoding="utf-8"))) if path else RoutingRules()
        ExecutorRegistry.builtin().enabled(rules)  # 规则里出现的执行器必须是引擎自带的
    except OSError as exc:
        raise DagError(f"读不到路由配置文件 {path}：{exc.strerror or exc}", code="INVALID_ROUTING") from exc
    except json.JSONDecodeError as exc:
        raise DagError(f"路由配置文件 {path} 不是合法的 JSON：{exc.msg}（第 {exc.lineno} 行）", code="INVALID_ROUTING") from exc
    except DagError as exc:
        raise DagError(f"路由配置文件 {path}：{exc.message}" if path else exc.message, code=exc.code) from exc
    return rules


__all__ = ["load_rules"]
