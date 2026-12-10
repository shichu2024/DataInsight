"""引擎配置：算子注册表、各个外部组件、各种上限。应用通过 `EngineConfig.create` 生成一份配置。"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping

from dag_engine.clients.api_client import ApiClient, HttpApiClient
from dag_engine.clients.file_reader import FileReader, LocalFileReader
from dag_engine.clients.pipeline_manager import (DatasetStore, InMemoryDatasetStore, InProcessPipelineManager,
                                                 PipelineManager, ResultSync)
from dag_engine.clients.qe_client import QEClient, HttpQEClient, SqliteQEClient, empty_client
from dag_engine.clients.result_store import InMemoryResultStore, LocalResultStore, ResultStore
from dag_engine.dsl.validator import ValidationOptions
from dag_engine.executors.registry import BuiltinExecutors, ExecutorRegistry, executors_of
from dag_engine.operators.builtin import builtin_registry
from dag_engine.router.rules import RoutingRules
from dag_engine.runtime.registry import OperatorRegistry

DEFAULT_MAX_TABLE_ROWS = 100000          # 节点之间传递的表的行数上限
DEFAULT_LARGE_FILE_BYTES = 50 * 1024 * 1024
DEFAULT_LARGE_SQL_ROWS = 1000000


@dataclass(frozen=True)
class EngineConfig:
    """引擎运行需要的全部外部对象。外部组件都是接口，可以替换成真实的实现。"""

    registry: OperatorRegistry = field(default_factory=builtin_registry)
    qe: QEClient = field(default_factory=empty_client)
    api: ApiClient | None = None
    files: FileReader | None = None
    # 参与路由的执行器，以及路由的规则（06_ROUTING.md）。默认是自带的 QE、Local 和 Spark，可以按名称关闭，可以从外部注册和替换
    executors: ExecutorRegistry = field(default_factory=ExecutorRegistry.builtin)
    routing: RoutingRules = field(default_factory=RoutingRules)
    # 各个执行器把结果写入的存储：qe 对应 HDFS，其余对应 HOFS
    result_stores: Mapping[str, ResultStore] = field(default_factory=lambda: {"default": InMemoryResultStore()})
    datasets: DatasetStore = field(default_factory=InMemoryDatasetStore)
    pipelines: PipelineManager | None = None
    sync: ResultSync | None = None
    table_map: Mapping[str, str] = field(default_factory=dict)       # 逻辑表名 → 物理表名
    allowed_file_dirs: tuple[str, ...] = ("data",)                    # file 节点可以读取的目录
    allowed_api_prefixes: tuple[str, ...] = ()                        # api 节点可以访问的地址前缀
    max_table_rows: int = DEFAULT_MAX_TABLE_ROWS
    large_file_bytes: int = DEFAULT_LARGE_FILE_BYTES                  # 规模判定：文件超过多少字节算大
    large_sql_rows: int = DEFAULT_LARGE_SQL_ROWS                      # 规模判定：查询超过多少行算大
    preview_rows: int = 50
    graph_style: str = "unicode"                                      # unicode 或 ascii

    @property
    def validation_options(self) -> ValidationOptions:
        return ValidationOptions(self.allowed_file_dirs, self.allowed_api_prefixes)

    def store(self, engine: str) -> ResultStore:
        """某个执行器写入的存储。没有单独指定的执行器使用 default。"""
        return self.result_stores.get(engine) or self.result_stores["default"]

    @classmethod
    def create(cls, *, output_dir: str | Path, db_path: str | Path | None = None, table_map: Mapping[str, str] | None = None,
               file_root: str | Path = ".", allowed_file_dirs: tuple[str, ...] = ("data",),
               api_base_url: str = "", api_token: str | None = None, allowed_api_prefixes: tuple[str, ...] = (),
               registry: OperatorRegistry | None = None, qe_base_url: str = "", qe_token: str | None = None,
               executors=None, builtin_executors: BuiltinExecutors = True, routing: RoutingRules | Mapping | None = None,
               **limits: int) -> EngineConfig:
        """为当前项目生成配置：本地数据文件作为数仓和文件目录，本地目录作为各类存储的替身。

        QE 的来源二选一：给了 `qe_base_url` 就按 QE 的接口约定通过网络调用，否则用 `db_path` 生成进程内的替身。
        `executors` 是从外部注册的执行器，注册到自带的 QE、Local 和 Spark 之上，名称相同的替换；
        `builtin_executors` 是自带的执行器的开关：True（默认）全部保留，False 全部关闭，名称的列表只保留写到的，没有写到的关闭；
        `routing` 是路由规则。
        """
        output = Path(output_dir)
        hofs = LocalResultStore(output / "hofs")
        operators = registry or builtin_registry()
        if qe_base_url:
            qe: QEClient = HttpQEClient(qe_base_url, token=qe_token)
        elif db_path:
            qe = SqliteQEClient(db_path, table_map)
        else:
            qe = empty_client()
        return cls(
            registry=operators,
            qe=qe,
            api=HttpApiClient(api_base_url, token=api_token, allowed_prefixes=allowed_api_prefixes) if api_base_url else None,
            files=LocalFileReader(file_root, allowed_file_dirs),
            executors=executors_of(executors, builtin_executors),
            routing=RoutingRules.of(routing),
            result_stores={"qe": LocalResultStore(output / "hdfs"), "spark": hofs, "default": hofs},
            datasets=InMemoryDatasetStore(),
            pipelines=InProcessPipelineManager(operators, limits.get("max_table_rows", DEFAULT_MAX_TABLE_ROWS)),
            table_map=dict(table_map or {}),
            allowed_file_dirs=tuple(allowed_file_dirs),
            allowed_api_prefixes=tuple(allowed_api_prefixes),
            **limits,
        )


__all__ = ["EngineConfig"]
