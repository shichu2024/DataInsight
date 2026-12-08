"""通用逻辑 DAG 引擎。

输入是 DSL（JSON），输出是 sink 节点声明的各项结果。入口是 `DagEngine`，
配置是 `EngineConfig`。设计说明见 docs/ 和 sdd/ 目录。
"""

from dag_engine.config import EngineConfig
from dag_engine.engine import DagEngine, RunHandle

__all__ = ["DagEngine", "EngineConfig", "RunHandle"]
