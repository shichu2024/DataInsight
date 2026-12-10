"""执行器注册表（06_ROUTING.md 第 4 节）：记录当前有哪些执行器，以及每个执行器声明的能力。

路由只读这里的声明，不实例化执行器。引擎自带 QE、Local 和 Spark 三个执行器，使用方可以关闭它们，
也可以从外部注册新的执行器，或者用同名的新执行器替换它们。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Callable, Iterable

from dag_engine.errors import DagError
from dag_engine.model import NODE_TYPES
from dag_engine.router.rules import RoutingRules

NAME = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
SCALES = ("any", "small", "large")
TRAITS = ("name", "priority", "supports", "supports_pipeline", "supports_multi_table_sql", "scale", "description")
ExecutorFactory = Callable[[Any], Any]      # 参数是 EngineConfig，返回一个执行器对象


def _invalid(name: str, message: str) -> DagError:
    return DagError(f"执行器 {name} 的{message}", code="INVALID_EXECUTOR")


@dataclass(frozen=True)
class ExecutorSpec:
    """一个执行器的声明和生成方式。"""

    name: str
    create: ExecutorFactory
    priority: int = 100                 # 数值小的排在前面
    supports: tuple[str, ...] = ()      # 支持的节点类型
    supports_pipeline: bool = False
    supports_multi_table_sql: bool = True
    scale: str = "any"                  # 适合的数据规模：any 不限，small 只适合小规模，large 适合大规模
    description: str = ""

    @classmethod
    def of(cls, executor: Any, **overrides: Any) -> ExecutorSpec:
        """从执行器类上读出各项声明，overrides 中给出的项以给出的为准。

        也可以是一个返回执行器的函数，这时各项声明都要在 overrides 中给出。
        """
        if not callable(executor):
            raise _invalid(str(overrides.get("name", "")), "写法不对：要注册的是 BaseExecutor 的子类，或者是接收引擎配置、返回执行器的函数")
        traits: dict[str, Any] = {key: getattr(executor, key) for key in TRAITS if hasattr(executor, key)} if isinstance(executor, type) else {}
        traits.update(overrides)
        name = traits.get("name")
        if not isinstance(name, str) or not NAME.match(name):
            raise _invalid(str(name), f"名称 {name!r} 不合法：名称以小写字母开头，只能包含小写字母、数字和下划线，长度不超过 32")
        supports = traits.get("supports")
        if not isinstance(supports, (tuple, list)) or not supports:
            raise _invalid(name, "supports 没有给出：要列出支持的节点类型，至少写一个")
        unknown = [item for item in supports if item not in NODE_TYPES]
        if unknown:
            raise _invalid(name, f"supports 不合法：{unknown[0]!r} 不是节点类型，只能是 {', '.join(NODE_TYPES)}")
        scale = traits.get("scale", "any")
        if scale not in SCALES:
            raise _invalid(name, f"scale 不合法：只能是 {'、'.join(SCALES)}，现在是 {scale!r}")
        priority = traits.get("priority", 100)
        if isinstance(priority, bool) or not isinstance(priority, int) or priority < 1:
            raise _invalid(name, f"priority 不合法：必须是正整数，现在是 {priority!r}")
        return cls(name, executor, priority, tuple(supports), bool(traits.get("supports_pipeline", False)),
                   bool(traits.get("supports_multi_table_sql", True)), scale, str(traits.get("description", "")))

    def describe(self) -> dict:
        """清单接口中的一项。"""
        return {"name": self.name, "priority": self.priority, "scale": self.scale, "supports": list(self.supports),
                "supports_pipeline": self.supports_pipeline, "supports_multi_table_sql": self.supports_multi_table_sql,
                "description": self.description}


class ExecutorRegistry:
    """一组执行器，按 priority 从小到大排列，priority 相同的按注册的先后排列。

    注册表不会被修改：注册和移除都返回一个新的注册表，原来的保持不变。
    """

    def __init__(self, *executors: Any) -> None:
        specs: dict[str, ExecutorSpec] = {}
        for executor in executors:
            spec = executor if isinstance(executor, ExecutorSpec) else ExecutorSpec.of(executor)
            specs[spec.name] = spec            # 名称相同的后者替换前者，位置不变
        self._specs: tuple[ExecutorSpec, ...] = tuple(sorted(specs.values(), key=lambda spec: spec.priority))

    @classmethod
    def builtin(cls, *names: str) -> ExecutorRegistry:
        """引擎自带的执行器：QE、Local 和 Spark。给出名称时只带这几个，名称必须都是自带的执行器。"""
        from dag_engine.executors.local import LocalExecutor
        from dag_engine.executors.qe import QeExecutor
        from dag_engine.executors.spark import SparkExecutor
        classes = {"qe": QeExecutor, "local": LocalExecutor, "spark": SparkExecutor}
        unknown = [name for name in names if name not in classes]
        if unknown:
            raise DagError(f"没有名为 {unknown[0]!r} 的自带执行器，自带的执行器有：{'、'.join(classes)}", code="INVALID_EXECUTOR")
        kept = classes if not names else {name: classes[name] for name in names}
        return cls(*kept.values())

    @property
    def specs(self) -> tuple[ExecutorSpec, ...]:
        return self._specs

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(spec.name for spec in self._specs)

    def __contains__(self, name: object) -> bool:
        return any(spec.name == name for spec in self._specs)

    def __len__(self) -> int:
        return len(self._specs)

    def spec(self, name: str) -> ExecutorSpec:
        """名称对应的声明。没有这个执行器时返回错误。"""
        for spec in self._specs:
            if spec.name == name:
                return spec
        raise DagError(f"没有注册名为 {name!r} 的执行器，当前注册的有：{', '.join(self.names) or '无'}", code="INVALID_EXECUTOR")

    def get(self, name: str) -> ExecutorFactory:
        return self.spec(name).create

    def create(self, name: str, config: Any) -> Any:
        """按名称生成一个执行器对象。每次运行生成一个新的。"""
        return self.spec(name).create(config)

    def register(self, *executors: Any) -> ExecutorRegistry:
        """加入若干个执行器，依次注册。名称已经存在时替换原来的那个。没有给出任何执行器时原样返回。"""
        specs = list(self._specs)
        for executor in executors:
            added = executor if isinstance(executor, ExecutorSpec) else ExecutorSpec.of(executor)
            specs = [spec for spec in specs if spec.name != added.name] + [added]
        return ExecutorRegistry(*specs)

    def remove(self, *names: str) -> ExecutorRegistry:
        """移除执行器，移除之后不再参与路由。"""
        dropped = set(names)
        return ExecutorRegistry(*[spec for spec in self._specs if spec.name not in dropped])

    def describe(self) -> list[dict]:
        return [spec.describe() for spec in self._specs]

    def enabled(self, rules: RoutingRules | None = None) -> tuple[ExecutorSpec, ...]:
        """参与路由的执行器及其先后顺序：停用的不参加，`rules.priority` 中列出的排在前面。"""
        rules = rules or RoutingRules()
        known = set(self.names)
        unknown = (set(rules.priority) | set(rules.scale) | set(rules.disabled)) - known
        if unknown:
            raise DagError(f"路由规则里有未注册的执行器：{', '.join(sorted(unknown))}", code="INVALID_ROUTING")
        rank = {name: index for index, name in enumerate(rules.priority)}
        return tuple(spec for spec in sorted(self._specs, key=lambda spec: rank.get(spec.name, len(rank)))
                     if spec.name not in rules.disabled)


BuiltinExecutors = bool | Iterable[str]     # 开关的取值：全部保留、全部关闭，或者保留的自带执行器的名称


def builtin_of(choice: BuiltinExecutors) -> ExecutorRegistry:
    """按开关的取值给出自带的执行器：True 是全部，False 一个都不带，名称的列表只带写到的那些（没有写到的即关闭）。"""
    if choice is True:
        return ExecutorRegistry.builtin()
    if choice is False:
        return ExecutorRegistry()
    if isinstance(choice, str):
        raise DagError(f"关闭自带的执行器时要写出保留哪些执行器的名称的列表，不能只写 {choice!r}", code="INVALID_EXECUTOR")
    return ExecutorRegistry.builtin(*choice) if choice else ExecutorRegistry()


def executors_of(executors: Iterable[Any] | ExecutorRegistry | None = None,
                 builtin: BuiltinExecutors = True) -> ExecutorRegistry:
    """引擎配置中的 executors：已经是一个注册表就原样使用，否则是若干个执行器，注册到自带的执行器之上。

    builtin 是自带的执行器的开关，取值见 builtin_of。
    """
    if isinstance(executors, ExecutorRegistry):
        return executors
    return builtin_of(builtin).register(*(executors or ()))


__all__ = ["ExecutorRegistry", "ExecutorSpec", "ExecutorFactory", "SCALES", "BuiltinExecutors", "builtin_of", "executors_of"]
