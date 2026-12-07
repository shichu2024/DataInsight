"""Native PPTX rendering engine, aligned with the ppt-master design system.

ppt-master (https://github.com/hugohe3/ppt-master) popularised a narrative-first,
editable-deck workflow.  This module keeps the same principles — one message per
slide, a reusable design system, native editable charts and traceable numbers —
while remaining dependency-light (python-pptx only).
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LEGEND_POSITION, XL_MARKER_STYLE
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt

from skills.common import fmt_metric, fmt_num, month_label, pct

INK = RGBColor(0x0B, 0x1F, 0x1A)
INK_2 = RGBColor(0x22, 0x3A, 0x32)
GREEN = RGBColor(0x0E, 0x7C, 0x66)
GREEN_DARK = RGBColor(0x0A, 0x4F, 0x42)
MINT = RGBColor(0xDF, 0xEE, 0xE8)
PAPER = RGBColor(0xF7, 0xF5, 0xEF)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
AMBER = RGBColor(0xE0, 0xA3, 0x3A)
CORAL = RGBColor(0xD9, 0x6B, 0x4B)
MUTED = RGBColor(0x6B, 0x7A, 0x73)
LINE = RGBColor(0xE3, 0xE1, 0xD7)
BLUE = RGBColor(0x4E, 0x6E, 0x9E)

FONT = "Microsoft YaHei"
FONT_LATIN = "Aptos"

W, H = 13.333, 7.5


def _rgb(hex_value: str) -> RGBColor:
    return RGBColor.from_string(hex_value.replace("#", ""))


def _bg(slide, color: RGBColor) -> None:
    fill = slide.background.fill
    fill.solid()
    fill.fore_color.rgb = color


def _rect(slide, x, y, w, h, color, radius=False, line=None, transparency=0):
    shape_type = MSO_SHAPE.ROUNDED_RECTANGLE if radius else MSO_SHAPE.RECTANGLE
    shape = slide.shapes.add_shape(shape_type, Inches(x), Inches(y), Inches(w), Inches(h))
    shape.fill.solid()
    shape.fill.fore_color.rgb = color
    if line:
        shape.line.color.rgb = line
        shape.line.width = Pt(0.8)
    else:
        shape.line.fill.background()
    shape.shadow.inherit = False
    if radius:
        try:
            shape.adjustments[0] = 0.12
        except Exception:
            pass
    return shape


def _text(slide, x, y, w, h, text, size=14, color=INK, bold=False, font=FONT, align=PP_ALIGN.LEFT, anchor=MSO_ANCHOR.TOP, spacing=1.0):
    box = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = box.text_frame
    tf.word_wrap = True
    tf.margin_left = 0
    tf.margin_right = 0
    tf.margin_top = 0
    tf.margin_bottom = 0
    tf.vertical_anchor = anchor
    p = tf.paragraphs[0]
    p.alignment = align
    p.line_spacing = spacing
    run = p.add_run()
    run.text = text
    run.font.size = Pt(size)
    run.font.bold = bold
    run.font.color.rgb = color
    run.font.name = font
    return box


def _paragraphs(slide, x, y, w, h, items, size=13, color=INK_2, bullet_color=GREEN, gap=8):
    box = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = box.text_frame
    tf.word_wrap = True
    tf.margin_left = 0
    tf.margin_right = 0
    tf.margin_top = 0
    for idx, item in enumerate(items):
        p = tf.paragraphs[0] if idx == 0 else tf.add_paragraph()
        p.space_after = Pt(gap)
        p.line_spacing = 1.22
        run = p.add_run()
        run.text = "•  "
        run.font.size = Pt(size)
        run.font.color.rgb = bullet_color
        run.font.name = FONT
        run = p.add_run()
        run.text = item
        run.font.size = Pt(size)
        run.font.color.rgb = color
        run.font.name = FONT
    return box


def _footer(slide, page: int, source: str = "DataInsight · 零售增长数仓 · 数据截至 2026-10-31"):
    _text(slide, 0.7, 7.08, 9.6, 0.25, source, 8.5, MUTED)
    _text(slide, 11.9, 7.08, 0.74, 0.25, f"{page:02d}", 9, MUTED, align=PP_ALIGN.RIGHT)


def _kicker(slide, text, y=0.45, color=GREEN):
    _text(slide, 0.7, y, 5.5, 0.28, text.upper(), 9.5, color, bold=True)
    _rect(slide, 0.7, y + 0.31, 0.48, 0.04, color)


def _slide_title(slide, title, y=0.9, size=26, width=11.8):
    _text(slide, 0.7, y, width, 0.72, title, size, INK, bold=True, spacing=1.02)


def _card(slide, x, y, w, h, label, value, sub="", accent=GREEN):
    if isinstance(accent, str):
        accent = _rgb(accent)
    _rect(slide, x, y, w, h, WHITE, radius=True, line=LINE)
    _rect(slide, x, y, 0.055, h, accent, radius=False)
    _text(slide, x + 0.24, y + 0.18, w - 0.4, 0.24, label, 9.5, MUTED)
    _text(slide, x + 0.24, y + 0.48, w - 0.4, 0.42, value, 22, INK, bold=True, font=FONT_LATIN)
    if sub:
        _text(slide, x + 0.24, y + 1.0, w - 0.4, 0.24, sub, 8.5, MUTED)


def _line_chart(slide, x, y, w, h, labels, series, colors, number_format="0.0", legend=True, labels_visible=False):
    data = CategoryChartData()
    data.categories = labels
    for name, values in series:
        data.add_series(name, values)
    chart = slide.shapes.add_chart(XL_CHART_TYPE.LINE_MARKERS, Inches(x), Inches(y), Inches(w), Inches(h), data).chart
    chart.has_legend = legend
    chart.legend.position = XL_LEGEND_POSITION.BOTTOM
    chart.legend.include_in_layout = False
    chart.legend.font.size = Pt(9)
    chart.legend.font.name = FONT
    chart.font.name = FONT
    chart.font.size = Pt(9)
    chart.value_axis.has_major_gridlines = True
    chart.value_axis.major_gridlines.format.line.color.rgb = RGBColor(0xEC, 0xEA, 0xE1)
    chart.value_axis.format.line.color.rgb = RGBColor(0xEC, 0xEA, 0xE1)
    chart.value_axis.tick_labels.font.size = Pt(8.5)
    chart.value_axis.tick_labels.font.color.rgb = MUTED
    chart.value_axis.tick_labels.number_format = number_format
    chart.value_axis.tick_labels.number_format_is_linked = False
    chart.category_axis.tick_labels.font.size = Pt(8.5)
    chart.category_axis.tick_labels.font.color.rgb = MUTED
    chart.category_axis.format.line.color.rgb = RGBColor(0xEC, 0xEA, 0xE1)
    for idx, s in enumerate(chart.series):
        s.format.line.color.rgb = colors[idx % len(colors)]
        s.format.line.width = Pt(2.4 if idx == 0 else 1.6)
        s.smooth = False
        s.marker.style = XL_MARKER_STYLE.CIRCLE
        s.marker.size = 4
        s.marker.format.fill.solid()
        s.marker.format.fill.fore_color.rgb = colors[idx % len(colors)]
        s.marker.format.line.color.rgb = colors[idx % len(colors)]
    return chart


def _bar_chart(slide, x, y, w, h, labels, values, color=GREEN, horizontal=False, labels_visible=True):
    data = CategoryChartData()
    data.categories = labels
    data.add_series("GMV", values)
    chart_type = XL_CHART_TYPE.BAR_CLUSTERED if horizontal else XL_CHART_TYPE.COLUMN_CLUSTERED
    chart = slide.shapes.add_chart(chart_type, Inches(x), Inches(y), Inches(w), Inches(h), data).chart
    chart.has_legend = False
    chart.font.size = Pt(9)
    chart.font.name = FONT
    chart.value_axis.has_major_gridlines = False
    chart.value_axis.visible = False
    chart.category_axis.tick_labels.font.size = Pt(9)
    chart.category_axis.tick_labels.font.color.rgb = INK_2
    chart.category_axis.format.line.fill.background()
    plot = chart.plots[0]
    plot.gap_width = 55
    plot.has_data_labels = labels_visible
    plot.data_labels.font.size = Pt(8.5)
    plot.data_labels.font.color.rgb = INK
    plot.data_labels.number_format = '0.0"万"'
    plot.data_labels.number_format_is_linked = False
    series = chart.series[0]
    series.format.fill.solid()
    series.format.fill.fore_color.rgb = color
    series.format.line.fill.background()
    return chart


def _donut(slide, x, y, w, h, labels, values):
    data = CategoryChartData()
    data.categories = labels
    data.add_series("share", values)
    chart = slide.shapes.add_chart(XL_CHART_TYPE.DOUGHNUT, Inches(x), Inches(y), Inches(w), Inches(h), data).chart
    chart.has_legend = True
    chart.legend.position = XL_LEGEND_POSITION.RIGHT
    chart.legend.font.size = Pt(8.5)
    chart.legend.font.name = FONT
    chart.font.name = FONT
    plot = chart.plots[0]
    plot.has_data_labels = True
    plot.data_labels.font.size = Pt(8)
    plot.data_labels.number_format = '0.0"%"'
    plot.data_labels.number_format_is_linked = False
    return chart


def build_deck(data: dict, output_path: Path) -> dict:
    prs = Presentation()
    prs.slide_width = Inches(W)
    prs.slide_height = Inches(H)
    blank = prs.slide_layouts[6]

    kpis = data["kpis"]
    trend = data.get("trend") or {}
    category = data.get("category") or []
    anomalies = data.get("anomalies") or []
    findings = data.get("findings") or []
    forecast = data.get("forecast") or {}
    recommendations = data.get("recommendations") or []
    period = data.get("period", "近 12 个月")
    report_title = data.get("title", "经营数据洞察")

    # ---------------------------------------------------------------- cover
    slide = prs.slides.add_slide(blank)
    _bg(slide, INK)
    _rect(slide, 9.1, -1.5, 6.8, 6.8, GREEN_DARK, radius=False)
    _rect(slide, 11.2, 4.7, 3.8, 3.8, RGBColor(0x12, 0x30, 0x28), radius=False)
    _text(slide, 0.75, 0.62, 5.2, 0.3, "DATAINSIGHT · DSH AGENT SDK", 9.5, RGBColor(0x9E, 0xC9, 0xBA), bold=True)
    _rect(slide, 0.75, 1.02, 0.6, 0.045, AMBER)
    _text(slide, 0.75, 2.32, 8.6, 1.6, report_title, 38, WHITE, bold=True, spacing=1.06)
    _text(slide, 0.76, 3.42, 8.0, 0.6, data.get("subtitle", "增长、结构与风险的全景复盘"), 17, RGBColor(0xD3, 0xE6, 0xDE))
    _text(slide, 0.76, 4.55, 6.2, 0.3, f"分析周期  {period}", 11, RGBColor(0xB8, 0xD2, 0xC8))
    _text(slide, 0.76, 4.95, 6.2, 0.3, f"生成时间  {data.get('generated_at', '')}", 11, RGBColor(0xB8, 0xD2, 0xC8))
    _text(slide, 0.76, 5.35, 7.5, 0.3, "数据源  零售增长数仓 · SQLite 镜像 · 171,026 行订单", 11, RGBColor(0x9E, 0xC9, 0xBA))
    _text(slide, 0.76, 6.72, 5.4, 0.3, "机密 · 仅限内部经营决策", 10, RGBColor(0x8F, 0xB3, 0xA5))
    _text(slide, 11.15, 6.72, 1.5, 0.3, "01 / 07", 10, RGBColor(0x8F, 0xB3, 0xA5), align=PP_ALIGN.RIGHT)

    # ------------------------------------------------------------- summary
    slide = prs.slides.add_slide(blank)
    _bg(slide, PAPER)
    _kicker(slide, "EXECUTIVE SUMMARY")
    _slide_title(slide, data.get("headline", "增长中枢仍在，但结构性风险需要单独管理"), 0.82, 25)
    _text(slide, 0.7, 1.52, 11.4, 0.35, f"{period} · 关键经营指标与结论", 10.5, MUTED)
    card_w = 2.92
    for idx, item in enumerate(kpis[:4]):
        _card(
            slide,
            0.7 + idx * (card_w + 0.21),
            2.06,
            card_w,
            1.38,
            item.get("label", ""),
            item.get("display", "—"),
            item.get("sub", ""),
            item.get("accent", GREEN),
        )
    _rect(slide, 0.7, 3.78, 11.9, 0.02, LINE)
    _text(slide, 0.7, 4.05, 4.2, 0.3, "三条关键结论", 13, INK, bold=True)
    for idx, finding in enumerate(findings[:3]):
        x = 0.7 + idx * 3.98
        _text(slide, x, 4.55, 0.5, 0.5, f"0{idx + 1}", 21, AMBER if idx == 1 else GREEN, bold=True, font=FONT_LATIN)
        title = finding.get("title", "")
        _text(slide, x + 0.52, 4.53, 3.15, 0.52, title, 12.5, INK, bold=True, spacing=1.0)
        _text(slide, x + 0.52, 5.2, 3.25, 1.2, finding.get("summary", ""), 9.5, INK_2, spacing=1.15)
    _footer(slide, 2)

    # --------------------------------------------------------------- trend
    slide = prs.slides.add_slide(blank)
    _bg(slide, PAPER)
    _kicker(slide, "REVENUE MOMENTUM")
    _slide_title(slide, data.get("trend_title", "GMV 保持上行，但增速在 Q1 后放缓"), 0.82, 25)
    months = [month_label(m) for m in trend.get("months", [])]
    values = [round(v / 10000, 1) for v in trend.get("values", [])]
    fitted = [round(v / 10000, 1) for v in trend.get("fitted", [])]
    if months:
        _line_chart(slide, 0.7, 1.65, 8.35, 4.75, months, [("实际 GMV（万元）", values), ("线性趋势", fitted)], [GREEN, BLUE])
    _rect(slide, 9.35, 1.65, 3.25, 4.75, WHITE, radius=True, line=LINE)
    _text(slide, 9.62, 1.9, 2.7, 0.28, "趋势读数", 12, INK, bold=True)
    stats = [
        ("同比", f"{trend.get('yoy', 0):+.1f}%" if trend.get("yoy") is not None else "—"),
        ("年化趋势", f"{trend.get('cagr', 0):+.1f}%" if trend.get("cagr") is not None else "—"),
        ("月度斜率", f"{trend.get('slope_month', 0) / 10000:+.1f} 万"),
        ("拟合优度", f"R² {trend.get('r2', 0):.2f}"),
    ]
    for idx, (label, value) in enumerate(stats):
        y = 2.4 + idx * 0.82
        _text(slide, 9.62, y, 1.1, 0.22, label, 8.8, MUTED)
        _text(slide, 10.55, y - 0.03, 1.8, 0.3, value, 14, INK, bold=True, font=FONT_LATIN)
        _rect(slide, 9.62, y + 0.38, 2.65, 0.012, LINE)
    _text(slide, 9.62, 5.72, 2.65, 0.5, "最近 3 个月环比：" + "、".join(f"{v:+.1f}%" for v in (trend.get("mom") or [])[-3:]), 8.5, MUTED)
    _footer(slide, 3)

    # ----------------------------------------------------------- structure
    slide = prs.slides.add_slide(blank)
    _bg(slide, PAPER)
    _kicker(slide, "GROWTH MIX")
    _slide_title(slide, data.get("mix_title", "品类结构：户外运动贡献主要增量"), 0.82, 25)
    cat_top = sorted(category, key=lambda c: -float(c.get("revenue") or 0))[:6]
    if cat_top:
        _bar_chart(
            slide, 0.65, 1.7, 7.25, 4.8,
            [c["category"] for c in cat_top],
            [round(float(c["revenue"]) / 10000, 1) for c in cat_top],
            GREEN,
        )
    _text(slide, 8.25, 1.75, 4.3, 0.28, "增量贡献拆解", 12, INK, bold=True)
    contributions = data.get("contributions") or []
    for idx, row in enumerate(contributions[:6]):
        y = 2.25 + idx * 0.7
        _text(slide, 8.25, y, 1.55, 0.25, row["category"], 9.2, INK_2)
        value = float(row["delta"]) / 10000
        _text(slide, 11.38, y, 1.1, 0.25, f"{value:+.1f} 万", 9.2, GREEN if value >= 0 else CORAL, bold=True, font=FONT_LATIN)
        width = min(1.55, abs(float(row["contribution"])) / 42 * 1.55)
        _rect(slide, 9.85, y + 0.3, 1.45, 0.075, RGBColor(0xEC, 0xEA, 0xE1))
        _rect(slide, 9.85, y + 0.3, max(0.05, width), 0.075, GREEN if value >= 0 else CORAL)
    _text(slide, 8.25, 6.15, 4.2, 0.5, "贡献度 = 单品类增量 / 全部品类净增量；拆分窗口为分析周期前后半段。", 8, MUTED)
    _footer(slide, 4)

    # ---------------------------------------------------------------- risk
    slide = prs.slides.add_slide(blank)
    _bg(slide, PAPER)
    _kicker(slide, "RISK & ANOMALY", color=CORAL)
    _slide_title(slide, data.get("risk_title", "异常事件解释了本周期的大部分波动"), 0.82, 25)
    top = anomalies[0] if anomalies else None
    _rect(slide, 0.7, 1.62, 4.55, 4.75, INK, radius=True)
    _text(slide, 0.98, 1.9, 3.8, 0.25, "影响最大的异常", 9.5, RGBColor(0xF2, 0xC9, 0x8E), bold=True)
    if top:
        _text(slide, 0.98, 2.3, 3.9, 0.5, top["date"], 25, WHITE, bold=True, font=FONT_LATIN)
        _text(slide, 0.98, 2.96, 3.9, 0.35, top.get("event", "未登记事件"), 13, RGBColor(0xF2, 0xC9, 0x8E))
        _text(slide, 0.98, 3.6, 3.9, 0.55, fmt_metric(top.get("value"), "revenue"), 26, WHITE, bold=True, font=FONT_LATIN)
        _text(slide, 0.98, 4.22, 3.9, 0.3, f"较同星期基线 {top.get('deviation_pct', 0):+.1f}%", 10, RGBColor(0xD3, 0xE6, 0xDE))
        if top.get("kind") == "level_shift":
            _text(slide, 0.98, 4.75, 3.9, 0.3, f"持续性水平偏移 · 连续 {top.get('duration_days', 1)} 天", 10, RGBColor(0xD3, 0xE6, 0xDE))
        else:
            _text(slide, 0.98, 4.75, 3.9, 0.3, f"稳健 Z-score  {top.get('z', 0):+.1f}", 10, RGBColor(0xD3, 0xE6, 0xDE))
        _rect(slide, 0.98, 5.35, 1.0, 0.04, CORAL)
        _text(slide, 0.98, 5.52, 3.9, 0.62, "已标记为已知业务事件，建议纳入事件日历并单独归因。", 9, RGBColor(0xF5, 0xEC, 0xE6))
    _text(slide, 5.62, 1.72, 6.0, 0.3, "异常清单", 12, INK, bold=True)
    for idx, item in enumerate(anomalies[:3]):
        y = 2.18 + idx * 1.18
        _rect(slide, 5.62, y, 6.9, 0.95, WHITE, radius=True, line=LINE)
        dot = CORAL if item.get("direction") == "down" else AMBER
        _rect(slide, 5.86, y + 0.34, 0.13, 0.13, dot, radius=True)
        _text(slide, 6.12, y + 0.18, 1.45, 0.3, item["date"], 10.5, INK, bold=True, font=FONT_LATIN)
        _text(slide, 7.46, y + 0.18, 2.3, 0.3, item.get("event", ""), 9.2, MUTED)
        _text(slide, 9.9, y + 0.18, 1.55, 0.3, fmt_metric(item.get("value"), "revenue"), 9.8, INK, bold=True, font=FONT_LATIN)
        _text(slide, 11.45, y + 0.18, 0.85, 0.3, f"{item.get('z', 0):+.1f}σ", 9.2, dot, bold=True, font=FONT_LATIN)
        severity_label = {"critical": "高风险", "warning": "关注", "positive": "正向", "info": "洞察"}.get(item.get("severity"), item.get("severity", ""))
        _text(slide, 6.12, y + 0.55, 5.95, 0.3, f"偏离基线 {item.get('deviation_pct', 0):+.1f}% · {severity_label}", 8.2, MUTED)
    _footer(slide, 5)

    # ------------------------------------------------------------- forecast
    slide = prs.slides.add_slide(blank)
    _bg(slide, PAPER)
    _kicker(slide, "OUTLOOK & ACTIONS")
    _slide_title(slide, data.get("forecast_title", "未来 3 个月：温和增长，按区间管理库存"), 0.82, 25)
    fs = forecast.get("forecasts") or []
    if fs:
        _bar_chart(
            slide, 0.65, 1.7, 6.35, 4.3,
            [month_label(f["month"]) for f in fs],
            [round(f["value"] / 10000, 1) for f in fs],
            AMBER,
        )
    _text(slide, 0.72, 6.1, 5.9, 0.6, "线性趋势 × 月度季节因子；区间为 ±1.5σ，仅用于规划参考。", 8.2, MUTED)
    _rect(slide, 7.35, 1.65, 5.28, 4.85, WHITE, radius=True, line=LINE)
    _text(slide, 7.65, 1.9, 4.7, 0.3, "优先行动", 12, INK, bold=True)
    for idx, rec in enumerate(recommendations[:4]):
        y = 2.35 + idx * 0.95
        _text(slide, 7.65, y, 0.4, 0.3, f"0{idx + 1}", 12, GREEN, bold=True, font=FONT_LATIN)
        _text(slide, 8.08, y - 0.02, 4.15, 0.75, rec, 9.4, INK_2, spacing=1.12)
    _footer(slide, 6)

    # -------------------------------------------------------------- appendix
    slide = prs.slides.add_slide(blank)
    _bg(slide, PAPER)
    _kicker(slide, "APPENDIX")
    _slide_title(slide, "口径、方法与数据资产", 0.82, 25)
    columns = [
        ("指标口径", ["GMV 排除取消订单，含退款订单", "订单量 = COUNT(DISTINCT order_id)", "客单价 = GMV / 订单量", "退款率 = 退款单 / 有效订单"]),
        ("分析方法", ["异常：同星期基线残差 + MAD + 水平偏移", "阈值：前 28 天滚动均值 ± 2.2σ", "趋势：最小二乘 + 同比 + 年化趋势", "预测：线性趋势 × 季节因子"]),
        ("数据资产", ["fact_orders：171,026 行", "dim_customer：24,000 行", "dim_product / dim_region", "marketing_spend：月度渠道 ROI"]),
    ]
    for idx, (title, items) in enumerate(columns):
        x = 0.7 + idx * 4.0
        _text(slide, x, 1.8, 3.5, 0.3, title, 12, GREEN, bold=True)
        _rect(slide, x, 2.18, 3.45, 0.02, LINE)
        _paragraphs(slide, x, 2.4, 3.55, 3.5, items, 9.5, INK_2, GREEN, 9)
    _rect(slide, 0.7, 6.1, 11.9, 0.02, LINE)
    _text(slide, 0.7, 6.28, 11.8, 0.55, "本报告由 DataInsight 多智能体系统生成：查询 Agent 负责 NL2SQL，洞察 Agent 负责统计与归因，报告 Agent 复用 ppt-master 叙事与版式规范渲染原生可编辑 PPTX。", 8.2, MUTED)
    _footer(slide, 7)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(output_path))
    return {
        "slides": len(prs.slides),
        "bytes": output_path.stat().st_size,
        "path": str(output_path),
    }
