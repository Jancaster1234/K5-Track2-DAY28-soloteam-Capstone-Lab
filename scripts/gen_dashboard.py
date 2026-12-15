"""Sinh infra/grafana/dashboards/day28.json (chạy lại khi sửa panel)."""
import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "prometheus"}
panels, pid = [], 0


def panel(title, kind, targets, w=8, h=7, unit=None, desc="", extra=None):
    global pid
    pid += 1
    p = {
        "id": pid, "title": title, "type": kind, "datasource": DS, "description": desc,
        "targets": [{"refId": chr(65 + i), "expr": e, "legendFormat": l, "datasource": DS}
                    for i, (e, l) in enumerate(targets)],
        "fieldConfig": {"defaults": {"unit": unit or "short"}, "overrides": []},
        "options": {}, "gridPos": {"w": w, "h": h},
    }
    if kind == "timeseries":
        p["fieldConfig"]["defaults"]["custom"] = {"lineWidth": 2, "fillOpacity": 10, "showPoints": "never"}
        p["options"] = {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}}
    if kind == "stat":
        p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "area"}
    if extra:
        for k, v in extra.items():
            p[k] = v if not isinstance(v, dict) else {**p.get(k, {}), **v}
    panels.append(p)


def thresholds(steps):
    return {"fieldConfig": {"defaults": {"thresholds": {"mode": "absolute", "steps": steps}}, "overrides": []}}


# Hàng 1 - tình trạng tổng
panel("Target Prometheus đang up", "stat", [("sum(up)", "up"), ("count(up)", "tổng")], w=4, h=5,
      desc="10 target: agent-api, litellm, 3 MCP, pipeline, qdrant, research-agent, sandbox-runner, prometheus")
panel("Gold version đã publish", "stat", [("max(day28_pipeline_gold_version)", "gold_version")], w=4, h=5)
panel("Độ tươi Gold (giây từ lần publish)", "stat",
      [("time() - max(day28_pipeline_published_seconds)", "giây")], w=4, h=5, unit="s",
      desc="Gold chỉ đổi khi nguồn đổi; xem cùng 'Bước pipeline' để biết pipeline vẫn chạy")
panel("Agent availability 1h (SLO 99%)", "stat", [("day28:agent_availability:ratio_1h", "availability")],
      w=4, h=5, unit="percentunit",
      extra=thresholds([{"color": "red", "value": None}, {"color": "orange", "value": 0.95},
                        {"color": "green", "value": 0.99}]))
panel("Chi phí LLM tích lũy (USD)", "stat", [("sum(litellm_spend_metric_total)", "USD")], w=4, h=5,
      unit="currencyUSD")
panel("Alert đang firing", "stat", [('count(ALERTS{alertstate="firing"}) or vector(0)', "firing")], w=4, h=5,
      extra=thresholds([{"color": "green", "value": None}, {"color": "red", "value": 1}]))

# Hàng 2 - agent & gateway
panel("p95 thời gian: agent-api vs LiteLLM", "timeseries", [
    ("day28:agent_latency:p95_5m", "agent-api /chat p95"),
    ("histogram_quantile(0.95, sum by (le) (rate(litellm_request_total_latency_metric_bucket[5m])))",
     "LiteLLM request p95"),
    ("histogram_quantile(0.95, sum by (le) (rate(litellm_llm_api_latency_metric_bucket[5m])))",
     "LLM provider p95"),
], w=12, unit="s")
panel("Lượt chat theo kết quả", "timeseries",
      [("sum by (outcome) (increase(day28_agent_chats_total[5m]))", "{{outcome}}")], w=12)
panel("Token vào/ra qua LiteLLM (token/phút)", "timeseries", [
    ("sum(rate(litellm_input_tokens_metric_total[5m])) * 60", "input"),
    ("sum(rate(litellm_output_tokens_metric_total[5m])) * 60", "output"),
], w=8)
panel("Chi phí LLM theo model (USD/giờ)", "timeseries",
      [("sum by (model) (increase(litellm_spend_metric_total[1h]))", "{{model}}")], w=8, unit="currencyUSD")
panel("Ngân sách còn lại theo virtual key", "bargauge",
      [("max by (api_key_alias) (litellm_remaining_api_key_budget_metric)", "{{api_key_alias}}")], w=8,
      unit="currencyUSD")

# Hàng 3 - công cụ & phân quyền
panel("Lời gọi công cụ MCP theo tool", "timeseries",
      [("sum by (server, tool) (increase(day28_mcp_tool_calls_total[5m]))", "{{server}}/{{tool}}")], w=8)
panel("Bị từ chối theo vai trò (MCP + agent)", "timeseries", [
    ("sum by (role, tool) (increase(day28_mcp_tool_denied_total[15m]))", "MCP {{role}} -> {{tool}}"),
    ("sum by (role, tool) (increase(day28_agent_tool_denied_total[15m]))", "agent {{role}} -> {{tool}}"),
], w=8)
panel("p95 thời gian công cụ MCP", "timeseries", [
    ("histogram_quantile(0.95, sum by (le, tool) (rate(day28_mcp_tool_seconds_bucket[5m])))", "{{tool}}"),
], w=8, unit="s")

# Hàng 4 - dữ liệu
panel("Độ trễ CDC (nguồn -> Bronze)", "timeseries",
      [("day28_pipeline_cdc_delay_seconds", "cdc delay")], w=8, unit="s")
panel("Bước pipeline theo kết quả (15 phút)", "timeseries",
      [("sum by (step, outcome) (increase(day28_pipeline_steps_total[15m]))", "{{step}} {{outcome}}")], w=8)
panel("Số dòng theo bảng", "bargauge", [("max by (table) (day28_pipeline_rows)", "{{table}}")], w=8)

# Hàng 5 - sandbox & A2A
panel("Sandbox: lượt chạy theo kết quả", "timeseries",
      [("sum by (outcome) (increase(day28_sandbox_runs_total[15m]))", "{{outcome}}")], w=8)
panel("A2A research-agent: task theo kết quả", "timeseries",
      [("sum by (outcome) (increase(day28_a2a_tasks_total[15m]))", "{{outcome}}")], w=8)
panel("LiteLLM: request & lỗi", "timeseries", [
    ("sum(rate(litellm_proxy_total_requests_metric_total[5m])) * 60", "request/phút"),
    ("sum(rate(litellm_proxy_failed_requests_metric_total[5m])) * 60", "lỗi/phút"),
], w=8)

# xếp lưới 24 cột
x = y = row_h = 0
for p in panels:
    g = p["gridPos"]
    if x + g["w"] > 24:
        x, y, row_h = 0, y + row_h, 0
    g["x"], g["y"] = x, y
    x += g["w"]
    row_h = max(row_h, g["h"])

dash = {
    "uid": "day28-capstone", "title": "Day 28 - Trợ lý dữ liệu nội bộ", "tags": ["day28"],
    "timezone": "browser", "schemaVersion": 41, "version": 1, "refresh": "30s",
    "time": {"from": "now-3h", "to": "now"}, "panels": panels, "editable": False,
    "annotations": {"list": []}, "templating": {"list": []},
}
out = Path(__file__).resolve().parent.parent / "infra/grafana/dashboards/day28.json"
out.write_text(json.dumps(dash, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")
print(f"{out.name}: {len(panels)} panel")
