"""引擎的错误类型。所有错误都带有稳定的错误码，便于调用方判断。"""

from __future__ import annotations


class DagError(Exception):
    """引擎错误的基类。"""

    code = "DAG_ERROR"

    def __init__(self, message: str, *, code: str | None = None, node_id: str | None = None,
                 subtask: str | None = None, rule: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = code or self.code
        self.node_id = node_id
        self.subtask = subtask
        self.rule = rule

    def where(self) -> str:
        parts = [p for p in (self.subtask, self.node_id, self.rule) if p]
        return f" ({', '.join(parts)})" if parts else ""

    def __str__(self) -> str:
        return f"[{self.code}]{self.where()} {self.message}"

    def to_dict(self) -> dict:
        return {"code": self.code, "message": self.message, "subtask": self.subtask,
                "node_id": self.node_id, "rule": self.rule}


class DslError(DagError):
    """输入不是合法的 DSL，无法解析成 DAG。"""

    code = "DSL_INVALID"


class ValidationError(DagError):
    """校验不通过。details 中是全部违规项。"""

    code = "DSL_VALIDATION_FAILED"

    def __init__(self, violations: list[dict]) -> None:
        first = violations[0]
        summary = "; ".join(f"[{v['rule']}] {v['message']}" for v in violations[:5])
        more = f" 等共 {len(violations)} 项" if len(violations) > 5 else ""
        super().__init__(f"校验不通过：{summary}{more}", node_id=first.get("node_id"),
                         subtask=first.get("subtask"), rule=first.get("rule"))
        self.violations = violations

    def to_dict(self) -> dict:
        return {**super().to_dict(), "violations": self.violations}


class RouteError(DagError):
    """没有可以处理这个 DAG 的执行器。"""

    code = "NO_EXECUTOR"


class UnsupportedNode(DagError):
    """执行器不支持这种节点。"""

    code = "UNSUPPORTED_NODE"


class NodeError(DagError):
    """节点执行出错。cause 是原始异常。"""

    code = "NODE_FAILED"

    def __init__(self, message: str, *, node_id: str, subtask: str, cause: BaseException | None = None,
                 code: str | None = None) -> None:
        super().__init__(message, code=code, node_id=node_id, subtask=subtask)
        self.__cause__ = cause


class ExecutionError(DagError):
    """执行阶段以失败结束。保留出错节点的位置。"""

    code = "EXECUTION_FAILED"

    def __init__(self, error: DagError) -> None:
        super().__init__(error.message, code=error.code, node_id=error.node_id,
                         subtask=error.subtask, rule=error.rule)
        self.violations = getattr(error, "violations", [])
