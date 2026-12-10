"""执行器注册表（06_ROUTING.md 第 4 节）。"""

import pytest

from dag_engine.config import EngineConfig
from dag_engine.errors import DagError
from dag_engine.executors.base import BaseExecutor
from dag_engine.executors.local import LocalExecutor
from dag_engine.executors.qe import QeExecutor
from dag_engine.executors.registry import ExecutorRegistry, ExecutorSpec, builtin_of
from dag_engine.executors.spark import SparkExecutor
from dag_engine.model import NODE_TYPES


class Flink(BaseExecutor):
    """从外部注册的执行器，用来检查注册、替换和排序。"""

    name = "flink"
    supports = NODE_TYPES
    priority = 20
    scale = "small"
    supports_multi_table_sql = False


def error(**traits) -> DagError:
    with pytest.raises(DagError) as info:
        ExecutorRegistry.builtin().register(ExecutorSpec.of(Flink, **traits))
    return info.value


def test_engine_ships_qe_local_and_spark():
    registry = ExecutorRegistry.builtin()
    assert registry.names == ("qe", "local", "spark")
    assert registry.get("qe") is QeExecutor and registry.get("local") is LocalExecutor and registry.get("spark") is SparkExecutor
    assert EngineConfig().executors.names == ("qe", "local", "spark")


@pytest.mark.parametrize("kept", [("qe", "spark"), ["spark"], ("spark", "qe"), ()])
def test_builtin_executors_can_be_kept_by_name(kept):
    """按名称关闭自带的执行器：写出的名称保留，没有写到的关闭。"""
    registry = builtin_of(kept)
    assert registry.names == tuple(name for name in ("qe", "local", "spark") if name in kept)
    assert all(registry.get(name) is cls for name, cls in (("qe", QeExecutor), ("local", LocalExecutor), ("spark", SparkExecutor))
               if name in kept)


def test_closing_by_name_rejects_names_that_are_not_builtin():
    with pytest.raises(DagError) as info:
        builtin_of(("qe", "flink"))
    assert info.value.code == "INVALID_EXECUTOR" and "'flink'" in info.value.message and "qe、local、spark" in info.value.message
    with pytest.raises(DagError) as info:
        builtin_of("local")
    assert info.value.code == "INVALID_EXECUTOR" and "列表" in info.value.message


def test_register_adds_an_executor_and_keeps_the_old_registry():
    first = ExecutorRegistry.builtin()
    second = first.register(Flink)
    # priority 相同的按注册的先后排列，所以 Flink 排在 Local 的后面。
    assert first.names == ("qe", "local", "spark") and second.names == ("qe", "local", "flink", "spark")
    assert second.get("flink") is Flink and second.remove("qe", "spark").names == ("local", "flink")


def test_registering_an_existing_name_replaces_the_executor():
    class RemoteQe(QeExecutor):
        description = "走远端 QE 的执行器"

    registry = ExecutorRegistry.builtin().register(RemoteQe)
    assert registry.names == ("qe", "local", "spark") and registry.get("qe") is RemoteQe
    assert registry.spec("qe").description == "走远端 QE 的执行器"


def test_same_priority_keeps_registration_order():
    class First(BaseExecutor):
        name, supports = "first", ("sink",)

    class Second(BaseExecutor):
        name, supports = "second", ("sink",)

    assert ExecutorRegistry(Second, First).names == ("second", "first")


def test_a_factory_is_registered_with_its_traits():
    seen = []

    def make(config):
        seen.append(config)
        return Flink(config)

    registry = ExecutorRegistry.builtin().register(ExecutorSpec.of(make, name="flink", supports=NODE_TYPES, scale="small"))
    assert isinstance(registry.create("flink", "配置"), Flink) and seen == ["配置"]
    with pytest.raises(DagError) as info:
        ExecutorSpec.of(make, name="flink")
    assert info.value.code == "INVALID_EXECUTOR" and "supports" in info.value.message
    assert registry.describe()[1]["supports"] == list(NODE_TYPES)


@pytest.mark.parametrize("traits, problem", [
    ({"name": "Local"}, "名称"),
    ({"name": "1st"}, "名称"),
    ({"name": "a-b"}, "名称"),
    ({"name": ""}, "名称"),
    ({"name": "a" * 33}, "名称"),
    ({"scale": "huge"}, "scale"),
    ({"priority": 0}, "priority"),
    ({"supports": ("sql", "graph")}, "graph"),
    ({"supports": ()}, "supports"),
])
def test_invalid_declarations_are_rejected(traits, problem):
    item = error(**traits)
    assert item.code == "INVALID_EXECUTOR" and problem in item.message


def test_the_registered_thing_must_be_a_class_or_a_function():
    with pytest.raises(DagError) as info:
        ExecutorRegistry.builtin().register(ExecutorSpec.of("flink", name="flink", supports=("sink",)))
    assert info.value.code == "INVALID_EXECUTOR" and "执行器" in info.value.message


def test_catalog_description_lists_each_executor():
    described = {entry["name"]: entry for entry in ExecutorRegistry.builtin().register(Flink).describe()}
    assert described["flink"] == {"name": "flink", "priority": 20, "scale": "small", "supports": list(NODE_TYPES),
                                  "supports_pipeline": False, "supports_multi_table_sql": False, "description": ""}
    assert described["local"] == {"name": "local", "priority": 20, "scale": "small", "supports": list(NODE_TYPES),
                                  "supports_pipeline": False, "supports_multi_table_sql": False,
                                  "description": "在引擎进程内执行算子，适合小规模数据"}
    assert described["qe"]["supports_multi_table_sql"] is False and described["qe"]["scale"] == "any"
    assert described["spark"]["priority"] == 30 and set(described) == {"qe", "flink", "local", "spark"}
