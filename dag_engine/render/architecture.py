"""引擎自身的结构图：初始化时用字符画出来，写入日志。

外框和连线只用少数几种字符，中文只出现在节点名称中，所以在等宽字体的日志里不会错位。
"""

from __future__ import annotations

from dag_engine.render.ascii import ASCII_STYLE

_DIAGRAM = """\
逻辑 DAG 引擎
  DSL ──► 1 parse ──► 2 validate ──► 3 render ──► 4 route ──► 5 execute ──► 6 output
 解析为 DAG        按规则表校验      画出字符 DAG 图    选出执行器        逐个节点执行      写入结果存储
                                      │                                │
                                      └──► 日志                        能力过滤，然后做规模判定
                                                                       │
                                              ┌────────────────────────┼────────────────────────┐
                                              │                        │                        │
                                              ▼                        ▼                        ▼
                                        QE 执行器                Local 执行器              Spark 执行器
                                     单表 sql、sink             全部节点、子任务        全部节点、pipeline 子任务
                                              │                        │                        │
                                     组装 SQL，交给 QE        在进程内运行算子          改写成 pipeline，交给 pipelinemgr
                                              │                        │                        │
                                        QE（查询引擎）         QE、文件、接口          数据集、pipelinemgr、DataCube
                                              │                        │                        │
                                        结果写入 HDFS           结果写入 HOFS             结果经同步写入 HOFS"""

_EXTRA = {"▼": "v"}


def render_architecture(style: str = "unicode") -> str:
    """引擎的结构图。style 为 ascii 时改用纯 ASCII 字符。"""
    if style == "ascii":
        table = {**ASCII_STYLE, **_EXTRA}
        return "\n".join("".join(table.get(ch, ch) for ch in line) for line in _DIAGRAM.split("\n"))
    return _DIAGRAM


__all__ = ["render_architecture"]
