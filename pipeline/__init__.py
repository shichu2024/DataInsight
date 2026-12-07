"""Pipeline engine package.

Importing this package registers all built-in plugins (sources, operators,
python, sinks).  Call :func:`bootstrap` once at process start to also load the
custom Python plugins from disk.
"""
from __future__ import annotations

from pipeline import registry  # noqa: F401 - re-exported
from pipeline import operators, python_plugin, sinks, sources  # noqa: F401 - register builtins
from pipeline import custom as custom_plugins
from pipeline.designer import design, design_with_template, summarize
from pipeline.engine import PipelineExecutor, run_pipeline
from pipeline.model import Node, ParamSpec, Pipeline

__all__ = [
    "Node",
    "ParamSpec",
    "Pipeline",
    "PipelineExecutor",
    "bootstrap",
    "custom_plugins",
    "design",
    "design_with_template",
    "registry",
    "reload_custom",
    "run_pipeline",
    "summarize",
]

_BOOTSTRAPPED: dict | None = None


def bootstrap(force: bool = False) -> dict:
    """Load custom plugins once and return the load report."""
    global _BOOTSTRAPPED
    if _BOOTSTRAPPED is None or force:
        _BOOTSTRAPPED = custom_plugins.load_all()
    return _BOOTSTRAPPED


def reload_custom() -> dict:
    global _BOOTSTRAPPED
    _BOOTSTRAPPED = custom_plugins.reload()
    return _BOOTSTRAPPED
