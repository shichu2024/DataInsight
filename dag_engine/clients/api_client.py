"""产品 API 服务的客户端（Q25、约束 C4）。

基地址、认证信息和地址白名单由引擎配置，不写在 DSL 中。DSL 的 api 节点只写路径，
客户端把它拼在基地址后面，并在发请求之前再检查一次地址是否在白名单内。
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any, Callable, Mapping, Protocol

import pandas as pd

from dag_engine.errors import DagError
from dag_engine.policies import is_url_allowed

METHODS = ("GET", "POST", "PUT", "PATCH")
DEFAULT_TIMEOUT = 10.0
DEFAULT_MAX_BYTES = 20 * 1024 * 1024

# (请求, 超时秒数) -> (状态码, 响应正文)
Opener = Callable[[urllib.request.Request, float], tuple[int, bytes]]


class ApiClient(Protocol):
    def is_allowed(self, url: str) -> bool: ...

    def read(self, method: str, url: str, body: Any = None, columns: list | None = None) -> pd.DataFrame: ...


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """不跟随跳转：跳转可能把请求带到白名单之外的主机。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D401
        return None


def _open(request: urllib.request.Request, timeout: float) -> tuple[int, bytes]:
    with urllib.request.build_opener(_NoRedirect).open(request, timeout=timeout) as response:
        return response.status, response.read(DEFAULT_MAX_BYTES + 1)


class HttpApiClient:
    """用 urllib 调用接口。`opener` 可以替换，测试时不发真实的请求。"""

    name = "http"

    def __init__(self, base_url: str = "", *, token: str | None = None, allowed_prefixes: tuple[str, ...] = (),
                 timeout: float = DEFAULT_TIMEOUT, opener: Opener = _open) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.allowed_prefixes = tuple(allowed_prefixes)
        self.timeout = timeout
        self._open = opener

    def is_allowed(self, url: str) -> bool:
        return is_url_allowed(url, self.allowed_prefixes)

    def fetch(self, method: str, url: str, body: Any = None) -> Any:
        """调用接口，返回解析后的 JSON。状态码不是 2xx 或响应不是 JSON 时报错。"""
        method = str(method).upper()
        if method not in METHODS:
            raise DagError(f"不支持的请求方法：{method!r}，可用：{', '.join(METHODS)}", code="API_METHOD")
        if not self.is_allowed(url):
            raise DagError(f"接口地址 {url!r} 不在允许的范围之内（允许的前缀：{', '.join(self.allowed_prefixes) or '无'}）",
                           code="API_URL", rule="V15")
        headers = {"Accept": "application/json"}
        data = None
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        request = urllib.request.Request(self.base_url + url, data=data, headers=headers, method=method)
        try:
            status, payload = self._open(request, self.timeout)
        except urllib.error.HTTPError as exc:
            raise DagError(f"接口 {url} 返回状态码 {exc.code}", code="API_HTTP") from exc
        except urllib.error.URLError as exc:
            raise DagError(f"接口 {url} 无法访问：{exc.reason}", code="API_UNREACHABLE") from exc
        except OSError as exc:
            raise DagError(f"接口 {url} 无法访问：{exc}", code="API_UNREACHABLE") from exc
        if not 200 <= status < 300:
            raise DagError(f"接口 {url} 返回状态码 {status}", code="API_HTTP")
        if len(payload) > DEFAULT_MAX_BYTES:
            raise DagError(f"接口 {url} 的响应超过 {DEFAULT_MAX_BYTES} 字节", code="API_SIZE")
        try:
            return json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise DagError(f"接口 {url} 的响应不是 JSON", code="API_NOT_JSON") from exc

    def read(self, method: str, url: str, body: Any = None, columns: list | None = None) -> pd.DataFrame:
        return self.to_frame(self.fetch(method, url, body), columns)

    def to_frame(self, response: Any, columns: list | None = None) -> pd.DataFrame:
        """把响应转成表。响应中名为 data 的内容是数据；嵌套的字段用点号拍平成一列。"""
        data = response["data"] if isinstance(response, dict) and "data" in response else response
        if isinstance(data, dict):
            frame = pd.DataFrame(data)
        elif isinstance(data, list) and all(isinstance(row, dict) for row in data):
            frame = pd.DataFrame([_flatten(row) for row in data])
        else:
            raise DagError("接口返回的数据不是记录的数组，也不是列为键的对象", code="API_SHAPE")
        if columns:
            missing = [str(column) for column in columns if column not in frame.columns]
            if missing:
                raise DagError(f"columns 中的列不在接口返回的数据中：{', '.join(missing)}"
                               f"（可用的列：{', '.join(map(str, frame.columns))}）", code="MISSING_COLUMN", rule="V4")
            frame = frame[list(columns)]
        return frame.reset_index(drop=True)


def _flatten(row: Mapping[str, Any], prefix: str = "") -> dict:
    result: dict = {}
    for key, value in row.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            result.update(_flatten(value, f"{name}."))
        else:
            result[name] = value
    return result


__all__ = ["ApiClient", "HttpApiClient", "METHODS"]
