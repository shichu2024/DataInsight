import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from agent.orchestrator import run_turn

events = []


def emit(event):
    events.append(event)
    if event["type"] in {"plan", "agent_start", "step_end", "final", "error"}:
        print(event["type"], event.get("agent", ""), event.get("title", ""), event.get("summary", event.get("message", ""))[:120])


query = sys.argv[1] if len(sys.argv) > 1 else "分析近 24 个月 GMV 的异常、趋势与动态阈值，找出增长拐点并预测未来 3 个月，最后生成 PPT 报告。"
agents = sys.argv[2].split(",") if len(sys.argv) > 2 else ["insight", "report"]
run_turn("conv_smoke", query, agents, [], emit, animate=False, delay_ms=0)
final = [e for e in events if e["type"] == "final"][-1]
print("\n=== TITLE ===", final["title"])
print("\n=== CONTENT ===\n", final["content"][:3000])
print("\n=== ARTIFACTS ===")
for a in final["artifacts"]:
    print(a["kind"], a.get("title"), a.get("agent"))
Path("data/smoke_events.json").write_text(json.dumps(events, ensure_ascii=False, indent=2), encoding="utf-8")
