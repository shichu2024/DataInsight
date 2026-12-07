"""End-to-end HTTP smoke test. Start app.py first, then run:
    python scripts/smoke_test.py
"""
from __future__ import annotations

import json
import sys
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8765"


def get(path: str):
    with urllib.request.urlopen(BASE + path, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def post(path: str, payload: dict):
    req = urllib.request.Request(
        BASE + path,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        return resp.read().decode("utf-8")


def main():
    health = get("/api/health")
    assert health["ok"], health
    boot = get("/api/bootstrap")
    assert len(boot["agents"]) == 3
    assert boot["dataset"]["total_rows"] > 100_000
    print("✓ bootstrap", boot["dataset"]["total_rows"], "rows,", boot["knowledge"]["documents"], "docs")

    raw = post("/api/chat", {"message": "查询 2026 年各品类销售额", "agents": ["query"], "animate": False})
    lines = [json.loads(line) for line in raw.splitlines() if line.strip()]
    kinds = [event.get("artifact", {}).get("kind") for event in lines if event.get("type") == "artifact"]
    done = [event for event in lines if event.get("type") == "done"]
    assert done, "missing done event"
    assert "sql" in kinds and "chart" in kinds and "table" in kinds, kinds
    assert any(event.get("type") == "message" and event.get("content") for event in lines), "missing final message"
    cid = done[-1]["conversation_id"]
    print("✓ chat stream", len(lines), "events, artifacts:", ", ".join(k for k in kinds if k))
    print("  conversation:", cid, done[-1]["title"])

    conv = get(f"/api/conversations/{cid}")["conversation"]
    assert len(conv["messages"]) == 2
    assert conv["messages"][0]["role"] == "user"
    assert conv["messages"][1]["payload"]["artifacts"]
    assert conv["messages"][1]["payload"].get("runs"), "trace runs not persisted"
    print("✓ history persisted", len(conv["messages"]), "messages,", len(conv["messages"][1]["payload"]["artifacts"]), "artifacts")

    logs = get("/api/logs?limit=100")
    assert logs["entries"], "no log entries"
    assert logs["stats"]["file"].endswith("datainsight.log"), logs["stats"]
    messages = " ".join(entry["message"] for entry in logs["entries"])
    assert "chat start" in messages and "turn end" in messages, messages[:300]
    print("✓ logs", len(logs["entries"]), "entries,", logs["stats"]["size_bytes"], "bytes")

    delete(cid)
    print("✓ cleanup")

    # Conversation-aware report: the follow-up "生成报告" must reuse the prior
    # user topic rather than analysing the literal words "生成报告".
    conv = post_json("/api/conversations", {"agents": ["query"]})["conversation"]
    cid = conv["id"]
    first = post("/api/chat", {"message": "查询 2026 年各品类销售额", "agents": ["query"], "conversation_id": cid, "animate": False})
    first_events = [json.loads(line) for line in first.splitlines() if line.strip()]
    assert any(e.get("type") == "done" for e in first_events)
    second = post("/api/chat", {"message": "基于当前对话生成一份经营报告 PPT", "agents": ["report"], "conversation_id": cid, "animate": False})
    second_events = [json.loads(line) for line in second.splitlines() if line.strip()]
    report = [e for e in second_events if e.get("type") == "artifact" and e.get("artifact", {}).get("kind") == "report"]
    assert report, "report artifact missing in conversation-aware run"
    assert set(report[-1]["artifact"]["data"].get("preview", [{}])[0].keys()) >= {"type", "title"}
    final_conv = get(f"/api/conversations/{cid}")["conversation"]
    runs = final_conv["messages"][-1]["payload"].get("runs", [])
    assert [r["agent"] for r in runs] == ["query", "insight", "report"], [r["agent"] for r in runs]
    print("✓ conversation-aware report", report[-1]["artifact"]["data"]["slides"], "slides, agents:", ",".join(r["agent"] for r in runs))
    delete(cid)


def post_json(path: str, payload: dict):
    with urllib.request.urlopen(
        urllib.request.Request(
            BASE + path,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        ),
        timeout=20,
    ) as resp:
        return json.loads(resp.read().decode("utf-8"))


def delete(cid: str):
    req = urllib.request.Request(BASE + f"/api/conversations/{cid}", method="DELETE")
    with urllib.request.urlopen(req, timeout=10) as resp:
        assert json.loads(resp.read().decode("utf-8"))["ok"]


if __name__ == "__main__":
    main()
