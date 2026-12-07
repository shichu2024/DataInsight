"""SQLite persistence for conversations, messages and agent artifacts."""
from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from config import APP_DB, ensure_dirs


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def _connect() -> sqlite3.Connection:
    ensure_dirs()
    con = sqlite3.connect(APP_DB, timeout=20)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA foreign_keys=ON")
    return con


def init() -> None:
    with _connect() as con:
        con.executescript(
            """
            CREATE TABLE IF NOT EXISTS conversations (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                agents TEXT NOT NULL DEFAULT '[]',
                pinned INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS messages (
                id TEXT PRIMARY KEY,
                conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
                role TEXT NOT NULL,
                content TEXT NOT NULL,
                created_at TEXT NOT NULL,
                payload TEXT NOT NULL DEFAULT '{}'
            );
            CREATE INDEX IF NOT EXISTS idx_messages_conversation
                ON messages(conversation_id, created_at);
            CREATE INDEX IF NOT EXISTS idx_conversations_updated
                ON conversations(updated_at DESC);
            """
        )


def _row_conversation(row: sqlite3.Row, last: str = "", count: int = 0) -> dict:
    try:
        agents = json.loads(row["agents"])
    except Exception:
        agents = []
    return {
        "id": row["id"],
        "title": row["title"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "agents": agents,
        "pinned": bool(row["pinned"]),
        "preview": last,
        "message_count": count,
    }


def list_conversations(limit: int = 60) -> list[dict]:
    init()
    with _connect() as con:
        rows = con.execute(
            """
            SELECT c.*,
                   (SELECT content FROM messages m
                     WHERE m.conversation_id = c.id ORDER BY m.created_at DESC LIMIT 1) AS last_content,
                   (SELECT COUNT(*) FROM messages m WHERE m.conversation_id = c.id) AS msg_count
              FROM conversations c
             ORDER BY c.pinned DESC, c.updated_at DESC
             LIMIT ?
            """,
            (limit,),
        ).fetchall()
    result = []
    for row in rows:
        preview = (row["last_content"] or "").replace("\n", " ").strip()
        result.append(_row_conversation(row, preview[:90], row["msg_count"]))
    return result


def create_conversation(agents: list[str] | None = None, title: str = "新对话") -> dict:
    init()
    cid = "conv_" + uuid.uuid4().hex[:10]
    stamp = now_iso()
    with _connect() as con:
        con.execute(
            "INSERT INTO conversations (id,title,created_at,updated_at,agents) VALUES (?,?,?,?,?)",
            (cid, title, stamp, stamp, json.dumps(agents or [], ensure_ascii=False)),
        )
        row = con.execute("SELECT * FROM conversations WHERE id=?", (cid,)).fetchone()
    return _row_conversation(row)


def get_conversation(cid: str) -> dict | None:
    init()
    with _connect() as con:
        row = con.execute("SELECT * FROM conversations WHERE id=?", (cid,)).fetchone()
        if not row:
            return None
        messages = con.execute(
            "SELECT * FROM messages WHERE conversation_id=? ORDER BY created_at, rowid", (cid,)
        ).fetchall()
    result = _row_conversation(row)
    result["messages"] = []
    for msg in messages:
        try:
            payload = json.loads(msg["payload"])
        except Exception:
            payload = {}
        result["messages"].append(
            {
                "id": msg["id"],
                "role": msg["role"],
                "content": msg["content"],
                "created_at": msg["created_at"],
                "payload": payload,
            }
        )
    return result


def append_message(cid: str, role: str, content: str, payload: dict | None = None) -> dict:
    init()
    mid = "msg_" + uuid.uuid4().hex[:12]
    stamp = now_iso()
    payload_json = json.dumps(payload or {}, ensure_ascii=False)
    with _connect() as con:
        con.execute(
            "INSERT INTO messages (id,conversation_id,role,content,created_at,payload) VALUES (?,?,?,?,?,?)",
            (mid, cid, role, content, stamp, payload_json),
        )
        con.execute("UPDATE conversations SET updated_at=? WHERE id=?", (stamp, cid))
    return {"id": mid, "role": role, "content": content, "created_at": stamp, "payload": payload or {}}


def rename_conversation(cid: str, title: str) -> None:
    init()
    with _connect() as con:
        con.execute(
            "UPDATE conversations SET title=?, updated_at=? WHERE id=?",
            (title.strip()[:80] or "未命名对话", now_iso(), cid),
        )


def set_agents(cid: str, agents: list[str]) -> None:
    init()
    with _connect() as con:
        con.execute("UPDATE conversations SET agents=? WHERE id=?", (json.dumps(agents), cid))


def toggle_pin(cid: str) -> None:
    init()
    with _connect() as con:
        con.execute("UPDATE conversations SET pinned = 1 - pinned WHERE id=?", (cid,))


def delete_conversation(cid: str) -> None:
    init()
    with _connect() as con:
        con.execute("DELETE FROM conversations WHERE id=?", (cid,))


def count_conversations() -> int:
    init()
    with _connect() as con:
        return int(con.execute("SELECT COUNT(*) FROM conversations").fetchone()[0])


def seed_demo(force: bool = False) -> int:
    """Populate three believable history entries when the store is empty.

    Rich artifacts are inserted by scripts/seed_demo.py once the agents are
    available; this lightweight seed keeps the sidebar useful at first boot.
    """
    init()
    if count_conversations() and not force:
        return 0
    demos = [
        {
            "title": "华东大区 3 月 GMV 为什么下滑？",
            "agents": ["insight"],
            "ago": timedelta(hours=3, minutes=12),
            "user": "华东大区 3 月 GMV 为什么下滑？帮我找出异常并给出归因。",
            "assistant": (
                "## 结论先行\n\n2026 年 3 月华东大区 GMV 约 **¥2,146 万**，环比下降 **12.8%**。"
                "异常集中在 **3 月 9–17 日**，与华东仓补货延迟高度吻合。\n\n"
                "- 日 GMV 最低降至常态的 **56%**，稳健 Z-score 为 **-4.2**。\n"
                "- 户外运动与家用电器受损最大，合计贡献了 **61%** 的跌幅。\n"
                "- 3 月 18 日起恢复，未观察到二次下滑。\n\n"
                "建议优先复盘华东仓安全库存与补货提前期，并在报告中把该事件标注为已知异常。"
            ),
        },
        {
            "title": "2026 年各品类销售结构",
            "agents": ["query"],
            "ago": timedelta(days=1, hours=2),
            "user": "看一下 2026 年各品类的销售额结构，并找出增长最快的品类。",
            "assistant": (
                "2026 年 1–10 月累计 GMV **¥7,599 万**。数码电子仍是第一大品类（**43.0%**），"
                "但增速最快的是户外运动，同比增长 **26.4%**；美妆个护同比增长 **18.1%**。"
                "家用电器占比下降 2.1 个百分点，是结构调整的主要拖累项。"
            ),
        },
        {
            "title": "Q3 经营复盘报告",
            "agents": ["report"],
            "ago": timedelta(days=2, hours=5),
            "user": "把刚才的分析整理成一份 Q3 经营复盘 PPT。",
            "assistant": (
                "已生成《2026 Q3 经营复盘》演示文稿，共 7 页，包含执行摘要、收入趋势、"
                "品类贡献、异常与风险、行动建议和口径附录。版式使用 ppt-master 叙事模板，"
                "图表为原生可编辑对象。"
            ),
        },
    ]
    with _connect() as con:
        for demo in demos:
            cid = "conv_" + uuid.uuid4().hex[:10]
            stamp = (datetime.now().astimezone() - demo["ago"]).isoformat(timespec="seconds")
            con.execute(
                "INSERT INTO conversations (id,title,created_at,updated_at,agents) VALUES (?,?,?,?,?)",
                (cid, demo["title"], stamp, stamp, json.dumps(demo["agents"])),
            )
            for role, content, offset in (("user", demo["user"], 0), ("assistant", demo["assistant"], 1)):
                ts = (datetime.now().astimezone() - demo["ago"] + timedelta(seconds=offset)).isoformat(timespec="seconds")
                con.execute(
                    "INSERT INTO messages (id,conversation_id,role,content,created_at,payload) VALUES (?,?,?,?,?,?)",
                    ("msg_" + uuid.uuid4().hex[:12], cid, role, content, ts, "{}"),
                )
    return len(demos)
