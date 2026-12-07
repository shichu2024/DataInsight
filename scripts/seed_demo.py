"""Create rich, realistic history entries by running the actual agent team.

This is intentionally not a fake fixture: every artifact is produced by the same
skills the live app uses, including charts, insights and a native PPTX.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from agent.orchestrator import run_turn  # noqa: E402
from server import store  # noqa: E402

DEMOS = [
    {
        "title": "2026 年各品类销售结构",
        "query": "查询 2026 年各品类销售额，按 GMV 排序并给出集中度判断。",
        "agents": ["query"],
        "ago": timedelta(hours=3, minutes=18),
        "pinned": 0,
    },
    {
        "title": "近 24 个月增长拐点与异常",
        "query": "分析近 24 个月 GMV 的异常、趋势与动态阈值，找出增长拐点并预测未来 3 个月。",
        "agents": ["insight"],
        "ago": timedelta(days=1, hours=2),
        "pinned": 1,
    },
    {
        "title": "2026 年经营复盘报告",
        "query": "基于 2026 年经营数据生成一份经营复盘 PPT，包含趋势、异常、贡献和建议。",
        "agents": ["query", "insight", "report"],
        "ago": timedelta(days=2, hours=5),
        "pinned": 0,
    },
]


def build_runs(events):
    runs = {}
    for event in events:
        etype = event.get("type")
        agent_id = event.get("agent")
        if etype == "agent_start" and agent_id:
            runs[agent_id] = {
                "agent": agent_id,
                "title": event.get("title"),
                "description": event.get("description"),
                "color": event.get("color"),
                "icon": event.get("icon"),
                "status": "running",
                "duration_ms": None,
                "steps": [],
                "summary": "",
            }
        elif etype == "agent_plan" and agent_id in runs:
            runs[agent_id]["steps"] = [
                {
                    "id": step.get("id"),
                    "title": step.get("title"),
                    "detail": step.get("detail", ""),
                    "icon": step.get("icon", "dot"),
                    "status": "pending",
                    "summary": "",
                    "duration_ms": None,
                }
                for step in event.get("steps", [])
            ]
        elif etype == "step_end" and agent_id in runs:
            for step in runs[agent_id]["steps"]:
                if step["id"] == event.get("step_id"):
                    step["status"] = event.get("status", "done")
                    step["summary"] = event.get("summary", "")
                    step["duration_ms"] = event.get("duration_ms")
                    break
        elif etype == "agent_summary" and agent_id in runs:
            runs[agent_id]["summary"] = event.get("content", "")
        elif etype == "agent_end" and agent_id in runs:
            runs[agent_id]["status"] = "done"
            runs[agent_id]["duration_ms"] = event.get("duration_ms")
    final = next((e for e in reversed(events) if e["type"] == "final"), None)
    order = (final or {}).get("agents") or list(runs)
    return [runs[agent] for agent in order if agent in runs]


def main():
    store.init()
    # Clear old conversations for a deterministic first-run experience.
    for conv in store.list_conversations(limit=200):
        store.delete_conversation(conv["id"])

    for demo in DEMOS:
        events = []

        def emit(event):
            events.append(event)

        conv = store.create_conversation(demo["agents"], demo["title"])
        stamp = (datetime.now().astimezone() - demo["ago"]).isoformat(timespec="seconds")
        store.append_message(conv["id"], "user", demo["query"])
        run_turn(conv["id"], demo["query"], demo["agents"], [], emit, animate=False, delay_ms=0)
        final = [e for e in events if e["type"] == "final"]
        if not final:
            raise RuntimeError(f"demo failed: {demo['title']}")
        final = final[-1]
        plan = next((e for e in events if e["type"] == "plan"), None)
        payload = {
            "artifacts": final["artifacts"],
            "agents": final["agents"],
            "followups": final["followups"],
            "runtime": final.get("runtime") or {},
            "plan": plan,
            "runs": build_runs(events),
            "duration_ms": final.get("duration_ms"),
        }
        store.append_message(conv["id"], "assistant", final["content"], payload)
        store.rename_conversation(conv["id"], demo["title"])
        # Re-date the conversation so the sidebar reads like a real history.
        import sqlite3
        from config import APP_DB

        with sqlite3.connect(APP_DB) as con:
            con.execute("UPDATE conversations SET created_at=?, updated_at=?, pinned=? WHERE id=?", (stamp, stamp, demo["pinned"], conv["id"]))
            con.execute("UPDATE messages SET created_at=? WHERE conversation_id=? AND role='user'", (stamp, conv["id"]))
            con.execute("UPDATE messages SET created_at=? WHERE conversation_id=? AND role='assistant'",
                        ((datetime.fromisoformat(stamp) + timedelta(seconds=3)).isoformat(timespec="seconds"), conv["id"]))
        print(f"  ✓ {demo['title']}: {len(final['artifacts'])} artifacts, {final['duration_ms']} ms")

    print(f"\nseeded {len(DEMOS)} conversations")


if __name__ == "__main__":
    main()
