"""Shared execution primitives for the layered architecture.

The demo keeps three simple layers:

* ChatBI: scheduling + local skill execution
* OneQuery: local SQL/AI operators, estimation and rewrite
* Compute Engine: Spark local/cluster execution

All three share the same pipeline operators, so results stay comparable.
"""
from layered.operators import (
    AGGREGATE_METRICS,
    METRIC_SPECS,
    aggregate,
    analyze,
    apply_filter,
    apply_limit,
    apply_project,
    sql_query,
)
from layered.compile import (
    AI_OPERATORS,
    LOGICAL_TABLE_MAP,
    estimate_pipeline,
    logical_to_pipeline,
    rewrite_pipeline,
)
from layered.pipeline import run_local
from layered.sources import SOURCE_PLUGINS, detect_source

__all__ = [
    "AGGREGATE_METRICS",
    "AI_OPERATORS",
    "LOGICAL_TABLE_MAP",
    "METRIC_SPECS",
    "SOURCE_PLUGINS",
    "aggregate",
    "analyze",
    "apply_filter",
    "apply_limit",
    "apply_project",
    "detect_source",
    "estimate_pipeline",
    "logical_to_pipeline",
    "rewrite_pipeline",
    "run_local",
    "sql_query",
]
