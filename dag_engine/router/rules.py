"""路由规则（06_ROUTING.md 第 5 节）：候选执行器的先后顺序、各自适合的数据规模、哪些执行器停用。

前三项可以写成 JSON，由 `from_dict` 生成；规模判定的函数只能在代码中给出。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Mapping

from dag_engine.errors import DagError
from dag_engine.model import Dag

ScaleJudge = Callable[[Dag], tuple[bool, list[str]]]     # 返回“是否大规模”和依据
SCALE_MEANINGS = {"any": "不限", "small": "只适合小规模数据", "large": "适合大规模数据"}


def _invalid(message: str) -> DagError:
    return DagError(f"路由规则不合法：{message}", code="INVALID_ROUTING")


@dataclass(frozen=True)
class RoutingRules:
    priority: tuple[str, ...] = ()                              # 排在前面的执行器，没有写到的排在后面
    scale: Mapping[str, str] = field(default_factory=dict)      # 覆盖执行器适合的规模
    disabled: tuple[str, ...] = ()                              # 不参与路由的执行器
    judge: ScaleJudge | None = None                             # 替换规模判定的做法

    def to_dict(self) -> dict:
        """可以写成 JSON 的三项。"""
        return {"priority": list(self.priority), "scale": dict(self.scale), "disabled": list(self.disabled)}

    @classmethod
    def of(cls, rules: RoutingRules | Mapping | None) -> RoutingRules:
        if rules is None:
            return cls()
        return rules if isinstance(rules, RoutingRules) else cls.from_dict(rules)

    @classmethod
    def from_dict(cls, data: Mapping) -> RoutingRules:
        """从字典生成规则。有不认识的项、取值不对时返回错误码 INVALID_ROUTING。"""
        if not isinstance(data, Mapping):
            raise _invalid("要是一个对象")
        unknown = sorted(set(data) - {"priority", "scale", "disabled"})
        if unknown:
            raise _invalid(f"有不认识的项 {', '.join(unknown)}，只能写 priority、scale、disabled")
        return cls(_names(data.get("priority", []), "priority"), _scales(data.get("scale", {})),
                   _names(data.get("disabled", []), "disabled"))


def _names(value, key: str) -> tuple[str, ...]:
    """priority 和 disabled 的写法：由执行器名称组成的数组，不重复。"""
    if not isinstance(value, (list, tuple)) or not all(isinstance(item, str) and item for item in value):
        raise _invalid(f"{key} 要是由执行器名称组成的数组，现在是 {value!r}")
    if len(set(value)) != len(value):
        raise _invalid(f"{key} 中有重复的执行器名称：{value!r}")
    return tuple(value)


def _scales(value) -> dict[str, str]:
    """scale 的写法：{执行器名称: any、small 或 large}。"""
    if not isinstance(value, Mapping):
        raise _invalid(f"scale 要是 {{执行器名称: 规模}} 这样的对象，现在是 {value!r}")
    result = {}
    for name, scale in value.items():
        if not isinstance(name, str) or not name or scale not in SCALE_MEANINGS:
            raise _invalid(f"scale 中 {name!r} 的取值不对：规模只能是 any、small、large，现在是 {scale!r}")
        result[name] = scale
    return result


__all__ = ["RoutingRules", "ScaleJudge", "SCALE_MEANINGS"]
