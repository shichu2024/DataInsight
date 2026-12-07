"""Discover the DeepSeek Harness LLM configuration.

The desktop Harness stores the signed-in account token in
``$DSH_HOME/.credentials.yaml`` and the default model in
``$DSH_HOME/profiles/<profile>/cordis.patch.yml``.  This module reads both with
a tiny YAML-subset parser (no PyYAML dependency) so the project can reuse the
model the user already configured in Harness.

Precedence:

1. Explicit environment (``DEEPSEEK_API_KEY`` / ``DEEPSEEK_BASE_URL`` /
   ``DEEPSEEK_MODEL``) always wins.
2. Harness account credentials (``deepseek-account-platform/default``) plus the
   profile default model.
3. Local deterministic reasoner (no model).
"""
from __future__ import annotations

import json
import os
import re
import time
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

DSH_DEFAULT_BASE_URL = "https://api.deepseek.com/anthropic"
DSH_MODELS_ORIGIN = "https://api.deepseek.com"

_MODELS_CACHE: tuple[float, list[str]] | None = None


def dsh_home() -> Path:
    explicit = os.environ.get("DSH_HOME", "").strip()
    if explicit:
        return Path(explicit)
    return Path.home() / ".dsh"


def dsh_profile() -> str:
    return os.environ.get("DSH_PROFILE", "").strip() or "desktop"


# --------------------------------------------------------------- YAML subset
def _parse_scalar(raw: str):
    value = raw.strip()
    if not value:
        return None
    if (value.startswith('"') and value.endswith('"')) or (value.startswith("'") and value.endswith("'")):
        return value[1:-1]
    if value in {"null", "~"}:
        return None
    if value.lower() in {"true", "false"}:
        return value.lower() == "true"
    try:
        return int(value)
    except ValueError:
        pass
    try:
        return float(value)
    except ValueError:
        pass
    return value


def parse_yaml_subset(text: str) -> dict:
    """Parse simple block YAML: nested mappings and ``- key: value`` lists.

    Supports the subset used by DSH credentials and profile patches.  Lists are
    returned as lists of dicts; inline ``[a, b]`` arrays are parsed for parity
    with the knowledge frontmatter.
    """
    root: dict = {}
    # stack of (indent, container, pending_key)
    stack: list[tuple[int, object, str | None]] = [(-1, root, None)]
    last_key: str | None = None

    for raw_line in text.splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))
        line = raw_line.strip()

        # pop to the matching parent
        while stack and indent <= stack[-1][0]:
            stack.pop()
        if not stack:
            stack = [(-1, root, None)]
        _, container, _ = stack[-1]

        if line.startswith("- "):
            item_text = line[2:].strip()
            if not isinstance(container, list):
                # convert the pending dict value into a list
                continue
            if ":" in item_text:
                key, _, value = item_text.partition(":")
                item = {key.strip(): _parse_scalar(value)}
                container.append(item)
                stack.append((indent, item, key.strip()))
            else:
                container.append(_parse_scalar(item_text))
            continue

        if ":" not in line:
            continue
        key, _, value = line.partition(":")
        key = key.strip()
        value = value.strip()

        if value == "":
            # could be a mapping or, if the next line starts with "- ", a list
            child: object = {}
            if isinstance(container, dict):
                container[key] = child
            elif isinstance(container, list) and container:
                container[-1][key] = child
            stack.append((indent, child, key))
        else:
            if value.startswith("[") and value.endswith("]"):
                parsed = [_parse_scalar(v) for v in value[1:-1].split(",") if v.strip()]
            else:
                parsed = _parse_scalar(value)
            if isinstance(container, dict):
                container[key] = parsed
            elif isinstance(container, list) and container and isinstance(container[-1], dict):
                container[-1][key] = parsed

    # fix dicts that should have been lists (a mapping whose only keys are "-")
    return root


def _yaml_to_lists(node):
    """A mapping whose single child key is ``-`` cannot happen with our parser;
    real DSH files use ``- id:`` items so this is a no-op guard."""
    return node


# --------------------------------------------------------------- credentials
def credential_records(home: Path | None = None) -> dict:
    path = (home or dsh_home()) / ".credentials.yaml"
    if not path.is_file():
        return {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return {}
    data = parse_yaml_subset(text)
    records = data.get("records")
    return records if isinstance(records, dict) else {}


def account_token(home: Path | None = None) -> str:
    records = credential_records(home)
    record = records.get("deepseek-account-platform/default") or records.get("deepseek-account/default")
    if not isinstance(record, dict):
        return ""
    payload = record.get("payload")
    if not isinstance(payload, dict):
        return ""
    token = payload.get("token")
    return str(token).strip() if token else ""


def account_device_id(home: Path | None = None) -> str:
    records = credential_records(home)
    record = records.get("deepseek-account-platform/device")
    if isinstance(record, dict) and isinstance(record.get("payload"), dict):
        return str(record["payload"].get("id") or "").strip()
    return ""


# ------------------------------------------------------------------ profile
def profile_config(profile: str | None = None, home: Path | None = None) -> dict:
    base = (home or dsh_home()) / "profiles" / (profile or dsh_profile())
    result: dict = {"path": str(base), "provider": "", "model": "", "reasoning_effort": "", "providers": {}}
    patch = base / "cordis.patch.yml"
    if not patch.is_file():
        return result
    try:
        text = patch.read_text(encoding="utf-8")
    except OSError:
        return result

    # agent-default-model entry block
    block_match = re.search(
        r"^\s*-\s*id:\s*agent-default-model\s*$(.*?)(?=^-\s*id:|\Z)",
        text,
        re.S | re.M,
    )
    if block_match:
        block = block_match.group(1)
        provider = re.search(r"^\s*provider:\s*([\w.\-]+)", block, re.M)
        model = re.search(r"^\s*model:\s*([\w.\-/]+)", block, re.M)
        effort = re.search(r"^\s*reasoningEffort:\s*([\w.\-]+)", block, re.M)
        if provider:
            result["provider"] = provider.group(1).strip()
        if model:
            result["model"] = model.group(1).strip()
        if effort:
            result["reasoning_effort"] = effort.group(1).strip()

    result["providers"] = pi_ai_providers(text)
    return result


def _indent_of(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def pi_ai_providers(text: str) -> dict:
    """Parse ``llm-pi-ai.providers`` blocks from a profile patch.

    Returns ``{provider: {baseURL, apiKeyEnv, api, models: [ids]}}``.
    """
    match = re.search(r"^\s*-\s*id:\s*llm-pi-ai\s*$(.*?)(?=^-\s*id:|\Z)", text, re.S | re.M)
    if not match:
        return {}
    block = match.group(1).splitlines()
    providers: dict = {}
    in_providers = False
    provider_indent = None
    current = None
    for line in block:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        indent = _indent_of(line)
        stripped = line.strip()
        if stripped == "providers:":
            in_providers = True
            provider_indent = indent
            continue
        if not in_providers:
            continue
        if indent <= provider_indent:
            break
        key, _, value = stripped.partition(":")
        value = value.strip()
        if indent == provider_indent + 2 and not value and not stripped.startswith("-"):
            current = {"baseURL": "", "apiKeyEnv": "", "api": "", "models": []}
            providers[key.strip()] = current
            continue
        if current is None:
            continue
        if stripped.startswith("- "):
            item = stripped[2:].strip()
            if item.startswith("id:"):
                current["models"].append(item.split(":", 1)[1].strip().strip("'\""))
            continue
        if key.strip() in {"baseURL", "apiKeyEnv", "api", "displayName"}:
            current[key.strip()] = value.strip().strip("'\"")
    return providers


def account_models(home: Path | None = None) -> list[str]:
    """Fetch the account model ids with a small cache; never raises."""
    global _MODELS_CACHE
    now = time.time()
    if _MODELS_CACHE and now - _MODELS_CACHE[0] < 600:
        return _MODELS_CACHE[1]
    token = account_token(home)
    if not token:
        return []
    try:
        request = urllib.request.Request(
            f"{DSH_MODELS_ORIGIN}/models",
            headers={"x-dsh-auth-token": token, "User-Agent": "DataInsight/0.1"},
        )
        with urllib.request.urlopen(request, timeout=6) as response:
            payload = json.loads(response.read().decode("utf-8"))
        ids = [str(item.get("id")) for item in payload.get("data", []) if item.get("id")]
        _MODELS_CACHE = (now, ids)
        return ids
    except Exception:  # noqa: BLE001 - catalog is best-effort
        _MODELS_CACHE = (now, [])
        return []


def _pick_account_model(wanted: str, available: list[str]) -> tuple[str, str]:
    """Return (model, note) choosing a model that the account can actually run."""
    if not wanted:
        return (available[0] if available else "deepseek-flash", "使用账号默认模型")
    if wanted in available:
        return wanted, "使用 Harness 配置的模型"
    alias = {
        "deepseek-v4.1-flash": "deepseek-flash",
        "deepseek-v4-flash": "deepseek-flash",
        "deepseek-flash": "deepseek-flash",
        "deepseek-v4-pro": "deepseek-v4-pro",
    }
    direct = alias.get(wanted)
    if direct and (not available or direct in available):
        return direct, f"映射 {wanted} → {direct}"
    for candidate in available:
        if wanted.split("/")[-1] in candidate or candidate in wanted:
            return candidate, f"匹配 {wanted} → {candidate}"
    fallback = "deepseek-flash" if not available or "deepseek-flash" in available else available[0]
    return fallback, f"{wanted} 不在账号目录中，回退 {fallback}"


def resolve_route() -> LlmRoute:
    """Resolve the model route by precedence (env → DSH provider → account → none)."""
    disabled = os.environ.get("DATAINSIGHT_LLM", "auto").strip().lower() in {"0", "false", "off", "none"}
    if disabled:
        return LlmRoute(mode="none", source="disabled", detail="DATAINSIGHT_LLM=off")

    api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    if api_key:
        base = os.environ.get("DEEPSEEK_BASE_URL", "https://api.deepseek.com/chat/completions").strip()
        model = os.environ.get("DEEPSEEK_MODEL", "deepseek-chat").strip()
        return LlmRoute(
            mode="openai",
            provider="deepseek",
            model=model,
            base_url=base,
            token=api_key,
            source="env:DEEPSEEK_API_KEY",
            detail="使用环境变量中的 OpenAI 兼容 API Key",
        )

    profile = profile_config()
    provider_name = profile.get("provider") or "deepseek-account"
    model_name = profile.get("model") or "deepseek-flash"

    # 1) Harness 配置的 pi-ai provider（例如 volcengine），优先复用其 apiKeyEnv
    provider_cfg = (profile.get("providers") or {}).get(provider_name) or {}
    if provider_cfg:
        key_env = str(provider_cfg.get("apiKeyEnv") or "").strip()
        provider_key = os.environ.get(key_env, "").strip() if key_env else ""
        base_url = str(provider_cfg.get("baseURL") or "").strip()
        if provider_key and base_url:
            base = base_url.rstrip("/")
            if not base.endswith("/chat/completions"):
                base = f"{base}/chat/completions"
            return LlmRoute(
                mode="openai",
                provider=provider_name,
                model=model_name,
                base_url=base,
                token=provider_key,
                source=f"dsh:provider:{provider_name}",
                detail=f"复用 Harness 配置的 {provider_name} 提供方（环境变量 {key_env}）",
            )

    # 2) Harness 账号 token（DeepSeek 官方 Anthropic Messages）
    token = account_token()
    if token:
        base = os.environ.get("DSH_LLM_BASE_URL", DSH_DEFAULT_BASE_URL).strip().rstrip("/")
        picked, note = _pick_account_model(model_name, account_models())
        return LlmRoute(
            mode="dsh-account",
            provider="deepseek-account",
            model=picked,
            base_url=base,
            token=token,
            reasoning_effort=profile.get("reasoning_effort") or os.environ.get("DSH_REASONING_EFFORT", "high"),
            source="dsh:account",
            detail=f"复用 Harness 登录账号；{note}",
        )

    return LlmRoute(
        mode="none",
        provider="",
        model="",
        source="none",
        detail=(
            f"未找到 DEEPSEEK_API_KEY，也未找到 Harness 账号 token 或 {provider_name} 的 API Key；"
            "使用本地确定性推理"
        ),
    )


# ---------------------------------------------------------------- resolution
@dataclass
class LlmRoute:
    mode: str  # "dsh-account" | "openai" | "none"
    provider: str = ""
    model: str = ""
    base_url: str = ""
    token: str = ""
    reasoning_effort: str = ""
    source: str = ""
    detail: str = ""
    extra_headers: dict = field(default_factory=dict)

    @property
    def available(self) -> bool:
        return self.mode != "none" and bool(self.token)

    def public(self) -> dict:
        return {
            "mode": self.mode,
            "provider": self.provider,
            "model": self.model,
            "base_url": self.base_url,
            "reasoning_effort": self.reasoning_effort,
            "source": self.source,
            "detail": self.detail,
            "available": self.available,
        }


def dsh_status() -> dict:
    home = dsh_home()
    profile = profile_config()
    return {
        "home": str(home),
        "profile": dsh_profile(),
        "has_credentials": bool(account_token(home)),
        "has_account_token": bool(account_token(home)),
        "profile_config": profile,
        "route": resolve_route().public(),
    }
