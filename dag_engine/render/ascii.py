"""字符 DAG 图：用字符把整个 DAG 画出来，写入日志，也用于界面上的实时进度。

布局规则见 sdd/design.md 第 3.2 节：
- 节点按"距数据源的最长路径"分到各个列，按子任务和书写顺序排在各个行上。
- 列与列之间是一条宽 5 格的连线区：第 0 格走向上的连线，第 1 格走向下的连线，第 3、4 格是进入节点的箭头。
- 行与行之间有两条总线行：上面一条（到达行）汇集指向下一节点的连线，下面一条（出发行）发出本节点出发的连线。
"""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass
from typing import Mapping

from dag_engine.model import Dag, Node

WIRE = 5
STATUS_MARKS = {"pending": "..", "running": ">>", "ok": "OK", "failed": "!!", "skipped": "--"}

# 连线字符与方向的对应：N 上、E 右、S 下、W 左
_SHAPES = {("┼", (1, 1, 1, 1)), ("├", (1, 1, 1, 0)), ("┤", (1, 0, 1, 1)), ("┴", (1, 1, 0, 1)), ("┬", (0, 1, 1, 1)),
           ("│", (1, 0, 1, 0)), ("─", (0, 1, 0, 1)), ("┌", (0, 1, 1, 0)), ("┐", (0, 0, 1, 1)),
           ("└", (1, 1, 0, 0)), ("┘", (1, 0, 0, 1))}
_GLYPHS = {(bool(n), bool(e), bool(s), bool(w)): ch for ch, (n, e, s, w) in _SHAPES}
_DIRS = {ch: (bool(n), bool(e), bool(s), bool(w)) for ch, (n, e, s, w) in _SHAPES}
_DIRS[" "] = (False, False, False, False)

ASCII_STYLE = {"│": "|", "─": "-", "┐": ".", "└": "'", "┘": "'", "┌": ".", "├": "+", "┤": "+", "┴": "+", "┬": "+",
               "┼": "+", "►": ">", "╔": ".", "═": "-", "╗": ".", "║": "|", "╚": "'", "╝": "'"}


def display_width(text: str) -> int:
    """终端显示宽度：全角字符和宽字符按 2 格计算。"""
    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 0 if unicodedata.combining(ch) else 1
               for ch in text)


def _merge(current: str, new: str) -> str:
    if current == " " or current == new:
        return new
    if new == " ":
        return current
    if "►" in (current, new):
        return "►"
    merged = tuple(a or b for a, b in zip(_DIRS[current], _DIRS[new]))
    return _GLYPHS.get(merged, "┼")


@dataclass(frozen=True)
class Position:
    layer: int
    row: int


@dataclass(frozen=True)
class Layout:
    positions: Mapping[str, Position]
    edges: tuple[tuple[str, str, str], ...]   # 上游 id、下游 id、输出路径（空串表示整表）


def layout(dag: Dag) -> Layout:
    """计算每个节点所在的列和行，以及全部引用。"""
    positions: dict[str, Position] = {}
    last_layer: list[int] = []      # 每一行上最右边一个节点所在的列
    edges = []
    for node in dag:
        layer = 0
        for ref in node.references:
            target = positions[ref.node_id]
            layer = max(layer, target.layer + 1)
            edges.append((ref.node_id, node.id, ".".join(ref.path)))
        # 链路上的节点尽量排在第一个输入所在的行，这样相邻两列的引用可以画成一条直线
        row = None
        if node.references:
            first = positions[node.references[0].node_id].row
            if layer > last_layer[first]:
                row = first
        if row is None:
            row = len(last_layer)
            last_layer.append(layer)
        else:
            last_layer[row] = layer
        positions[node.id] = Position(layer, row)
    return Layout(positions, tuple(edges))


class _Canvas:
    def __init__(self, width: int, height: int) -> None:
        self.rows = [[" "] * width for _ in range(height)]

    def put(self, x: int, y: int, ch: str) -> None:
        if 0 <= y < len(self.rows) and 0 <= x < len(self.rows[y]):
            self.rows[y][x] = _merge(self.rows[y][x], ch)

    def text(self, lines: list[str], x: int, y: int) -> None:
        for offset, line in enumerate(lines):
            for index, ch in enumerate(line):
                self.put(x + index, y + offset, ch)

    def render(self, style: str) -> str:
        table = ASCII_STYLE if style == "ascii" else {}
        return "\n".join("".join(table.get(ch, ch) for ch in row).rstrip() for row in self.rows)


def _label(node: Node, tag: str) -> tuple[str, str]:
    kind = node.operator if node.type == "python" else node.type
    return f"{tag} {node.id}", kind


def render_ascii(dag: Dag, *, statuses: Mapping[str, str] | None = None, title: str | None = None,
                 engine: str | None = None, style: str = "unicode") -> str:
    """画出 DAG 的字符图。statuses 是 {节点 id: 状态}，状态为 pending、running、ok、failed 或 skipped。"""
    lay = layout(dag)
    tags = {sub.name: f"T{index}{'*' if sub.pipeline else ''}" for index, sub in enumerate(dag.subtasks, 1)}
    labels = {node.id: _label(node, tags[node.subtask]) for node in dag}
    left = max(display_width(v[0]) for v in labels.values())
    right = max(display_width(v[1]) for v in labels.values())
    box = left + right + 10                    # 边框、间隔和两格的状态位，与方框中那一行的长度一致
    status_of = {node.id: STATUS_MARKS.get((statuses or {}).get(node.id, "pending"), "..") for node in dag}
    rows = len({p.row for p in lay.positions.values()})
    node_x = [layer * (box + WIRE) for layer in range(max(p.layer for p in lay.positions.values()) + 1)]
    row_top = [1 + row * 5 for row in range(rows)]      # 每个节点占 3 行，上面一条到达行，下面一条出发行
    width = node_x[-1] + box + WIRE + 1
    canvas = _Canvas(width, row_top[-1] + 4)

    def wire_x(layer: int) -> int:
        return node_x[layer] + box

    def mid(row: int) -> int:
        return row_top[row] + 1

    def arrive(row: int) -> int:                # 指向这一行的连线所走的总线行
        return row_top[row] - 1

    def depart(row: int) -> int:                # 从这一行出发的连线所走的总线行
        return row_top[row] + 3

    for node_id, (name, kind) in labels.items():
        pos = lay.positions[node_id]
        x, y = node_x[pos.layer], row_top[pos.row]
        double = dag.nodes[node_id].type == "sink"
        top, side, bottom = ("╔═╗", "║", "╚═╝") if double else ("┌─┐", "│", "└─┘")
        canvas.text([top[0] + top[1] * (box - 2) + top[2]], x, y)
        body = f" {name}{' ' * (left - display_width(name))}  {kind}{' ' * (right - display_width(kind))}  "
        canvas.text([side + body + status_of[node_id] + " " + side], x, y + 1)
        canvas.text([bottom[0] + bottom[1] * (box - 2) + bottom[2]], x, y + 2)

    for source, target, path in lay.edges:
        src, dst = lay.positions[source], lay.positions[target]
        if dst.layer == src.layer + 1 and src.row == dst.row:      # 相邻两列、同一行：直接连线
            y, x = mid(src.row), wire_x(src.layer)
            canvas.text(["────►"], x, y)
            continue
        channel, bend, arrow = wire_x(src.layer) + 1, wire_x(dst.layer - 1) + 3, wire_x(dst.layer - 1) + 4
        y = mid(src.row)
        canvas.put(channel - 1, y, "─")
        canvas.put(channel, y, "┤" if dst.row < src.row else "┐")
        if dst.row < src.row:
            bus = arrive(dst.row)
            for row in range(bus + 1, y):
                canvas.put(channel, row, "│")
            canvas.put(channel, bus, "┘")
        else:
            bus = arrive(dst.row) if dst.row > src.row else depart(src.row)
            for row in range(y + 1, bus):
                canvas.put(channel, row, "│")
            canvas.put(channel, bus, "└")
        for column in range(channel + 1, bend):
            canvas.put(column, bus, "─")
        canvas.put(bend, bus, "┐" if dst.row != src.row else "┌")
        for row in range(min(bus, mid(dst.row)) + 1, max(bus, mid(dst.row))):
            canvas.put(bend, row, "│")
        canvas.put(bend, mid(dst.row), "└")
        canvas.put(arrow, mid(dst.row), "►")

    return _decorate(canvas.render(style), dag, lay, title, engine, bool(statuses))


def _decorate(graph: str, dag: Dag, lay: Layout, title: str | None, engine: str | None, with_status: bool) -> str:
    header = f"DAG「{title or dag.name}」：{len(dag.nodes)} 个节点，{len(lay.edges)} 条引用，{len(dag.subtasks)} 个子任务"
    if engine:
        header += f"，执行器 {engine}"
    lines = [header]
    for index, sub in enumerate(dag.subtasks, 1):
        lines.append(f"  T{index}{'*' if sub.pipeline else ''} {sub.name}：" + " → ".join(node.id for node in sub.nodes))
    if any(sub.pipeline for sub in dag.subtasks):
        lines.append("  （带 * 的是 pipeline 子任务）")
    lines.extend(graph.split("\n"))
    if with_status:
        lines.append("  状态：.. 未开始   >> 执行中   OK 成功   !! 失败   -- 未执行")
    edges = "；".join(f"{s}{('.' + p) if p else ''} → {t}" for s, t, p in lay.edges)
    return "\n".join([*lines, f"  引用：{edges}"])


__all__ = ["render_ascii", "layout", "display_width", "STATUS_MARKS"]
