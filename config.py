"""Central configuration for DataInsight.

The app is intentionally dependency-light: the web server, persistence and agent
loop use the Python standard library.  pandas / python-pptx are used for the
analytics and report skills.
"""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("DATAINSIGHT_DATA_DIR", ROOT / "data"))
WEB_DIR = ROOT / "web"
KNOWLEDGE_DIR = ROOT / "knowledge"
SKILLS_DIR = ROOT / "skills"
REPORTS_DIR = DATA_DIR / "reports"

WAREHOUSE_DB = DATA_DIR / "warehouse.db"
APP_DB = DATA_DIR / "app.db"

# Pipeline engine
PIPELINE_OUTPUT_DIR = DATA_DIR / "pipeline_outputs"
PIPELINE_UPLOAD_DIR = DATA_DIR / "pipeline_inputs"
CUSTOM_PLUGINS_FILE = DATA_DIR / "custom_plugins.json"
PIPELINE_SAMPLE_ROWS = int(os.environ.get("DATAINSIGHT_PIPELINE_SAMPLE", "12"))
PIPELINE_MAX_NODES = int(os.environ.get("DATAINSIGHT_PIPELINE_MAX_NODES", "40"))
PIPELINE_PYTHON_TIMEOUT_MS = int(os.environ.get("DATAINSIGHT_PIPELINE_PY_TIMEOUT", "8000"))

# Logical DAG engine
DAG_OUTPUT_DIR = DATA_DIR / "dag_outputs"       # 各个执行器写入的结果（hdfs、hofs）和同步目录
DAG_INPUT_DIR = DATA_DIR / "dag_inputs"         # 保存成文件的查询结果，file 节点可以读取
DAG_MAX_TABLE_ROWS = int(os.environ.get("DATAINSIGHT_DAG_MAX_ROWS", "500000"))

HOST = os.environ.get("DATAINSIGHT_HOST", "127.0.0.1")
PORT = int(os.environ.get("DATAINSIGHT_PORT", "8765"))

# Agent runtime
DEMO_DELAY_MS = int(os.environ.get("DATAINSIGHT_DEMO_DELAY_MS", "110"))
SPARK_ROW_THRESHOLD = int(os.environ.get("DATAINSIGHT_SPARK_THRESHOLD", "120000"))
MAX_SQL_ROWS = int(os.environ.get("DATAINSIGHT_MAX_SQL_ROWS", "5000"))

# Optional real LLM.  The app is fully functional with the deterministic
# reasoner; when a key is present the same agent loop uses DeepSeek for intent
# parsing, SQL authoring and narrative synthesis.
DEEPSEEK_API_KEY = os.environ.get("DEEPSEEK_API_KEY", "").strip()
DEEPSEEK_BASE_URL = os.environ.get(
    "DEEPSEEK_BASE_URL", "https://api.deepseek.com/chat/completions"
).strip()
DEEPSEEK_MODEL = os.environ.get("DEEPSEEK_MODEL", "deepseek-chat").strip()
LLM_ENABLED = os.environ.get("DATAINSIGHT_LLM", "auto").lower()
LLM_TIMEOUT = float(os.environ.get("DATAINSIGHT_LLM_TIMEOUT", "35"))
LLM_AVAILABLE = bool(DEEPSEEK_API_KEY) and LLM_ENABLED not in {"0", "false", "off"}

APP_NAME = "DataInsight"
APP_VERSION = "0.1.0"
AGENT_RUNTIME = "DSH Agent Loop · Plan → Act → Observe → Reflect"


def ensure_dirs() -> None:
    for path in (DATA_DIR, REPORTS_DIR, PIPELINE_OUTPUT_DIR, PIPELINE_UPLOAD_DIR, DAG_OUTPUT_DIR, DAG_INPUT_DIR):
        path.mkdir(parents=True, exist_ok=True)
