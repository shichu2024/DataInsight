"""Deterministic natural-language understanding and safe SQL authoring.

This is the fallback reasoner used when no model key is configured, and the
grounding layer for model-assisted parsing.  It is deliberately explicit:
every inferred entity is surfaced in the UI so users can inspect the reasoning.
"""
from __future__ import annotations

import calendar
import re
from dataclasses import asdict, dataclass, field
from datetime import date, timedelta

from server import warehouse

LATEST_MONTH = "2026-10"
LATEST_DAY = "2026-10-31"

_LATEST_CACHE: tuple[str, str] | None = None


def latest_bounds(refresh: bool = False) -> tuple[str, str]:
    """Return (latest_month, latest_day) from the real warehouse.

    Falls back to the bundled constants when the warehouse is unavailable, so
    intent parsing never fails because of storage.
    """
    global _LATEST_CACHE
    if _LATEST_CACHE and not refresh:
        return _LATEST_CACHE
    try:
        _, max_day = warehouse.order_date_range()
        if max_day:
            _LATEST_CACHE = (max_day[:7], max_day)
            return _LATEST_CACHE
    except Exception:  # noqa: BLE001 - fall back to constants
        pass
    _LATEST_CACHE = (LATEST_MONTH, LATEST_DAY)
    return _LATEST_CACHE

METRICS = {
    "refund_rate": {
        "label": "退款率",
        "sql": "ROUND(100.0 * SUM(f.is_refund) / COUNT(*), 2)",
        "format": "percent",
        "unit": "%",
        "direction": "lower",
    },
    "margin": {
        "label": "利润率",
        "sql": "ROUND(100.0 * SUM(f.profit) / SUM(f.revenue), 2)",
        "format": "percent",
        "unit": "%",
        "direction": "higher",
    },
    "aov": {
        "label": "客单价",
        "sql": "ROUND(SUM(f.revenue) * 1.0 / COUNT(DISTINCT f.order_id), 2)",
        "format": "currency",
        "unit": "元",
        "direction": "higher",
    },
    "profit": {
        "label": "利润",
        "sql": "ROUND(SUM(f.profit), 2)",
        "format": "currency_wan",
        "unit": "元",
        "direction": "higher",
    },
    "orders": {
        "label": "订单量",
        "sql": "COUNT(DISTINCT f.order_id)",
        "format": "number",
        "unit": "单",
        "direction": "higher",
    },
    "customers": {
        "label": "客户数",
        "sql": "COUNT(DISTINCT f.customer_id)",
        "format": "number",
        "unit": "人",
        "direction": "higher",
    },
    "quantity": {
        "label": "销量",
        "sql": "SUM(f.quantity)",
        "format": "number",
        "unit": "件",
        "direction": "higher",
    },
    "revenue": {
        "label": "GMV",
        "sql": "ROUND(SUM(f.revenue), 2)",
        "format": "currency_wan",
        "unit": "元",
        "direction": "higher",
    },
}

DIMENSIONS = {
    "order_month": {"label": "月份", "sql": "f.order_month", "chart": "line", "order": "dim ASC"},
    "category": {"label": "品类", "sql": "f.category", "chart": "bar", "order": "metric DESC"},
    "region": {"label": "大区", "sql": "f.region", "chart": "hbar", "order": "metric DESC"},
    "channel": {"label": "渠道", "sql": "f.channel", "chart": "donut", "order": "metric DESC"},
    "product_name": {"label": "商品", "sql": "f.product_name", "chart": "hbar", "order": "metric DESC"},
    "customer_type": {"label": "新老客", "sql": "f.customer_type", "chart": "donut", "order": "metric DESC"},
    "segment": {"label": "客户分层", "sql": "c.segment", "chart": "bar", "order": "metric DESC"},
    "year": {"label": "年度", "sql": "CAST(f.year AS TEXT)", "chart": "bar", "order": "dim ASC"},
}

REGIONS = ["华东", "华南", "华北", "华中", "西南", "东北", "西北"]
CHANNELS = ["天猫", "京东", "抖音", "小程序", "线下门店"]
CATEGORIES = ["数码电子", "家用电器", "服饰鞋包", "美妆个护", "食品饮料", "户外运动", "家居生活", "母婴玩具"]

CN_NUM = {"一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9, "十": 10, "十二": 12}

EXPLICIT_TIME = re.compile(
    r"(近|最近|过去)\s*(\d{1,3}|[一二两三四五六七八九十]+)\s*(天|日|个月|月|年)|"
    r"20\d{2}\s*[-/年]|20\d{2}\s*年?\s*[Qq][1-4]|今年|去年|上半年|下半年|全量|全部订单|全周期"
)


def has_explicit_time(query: str) -> bool:
    return bool(EXPLICIT_TIME.search(query or ""))


@dataclass
class Intent:
    question: str
    metric: str = "revenue"
    metric_label: str = "GMV"
    dimension: str | None = "order_month"
    dimension_label: str = "月份"
    date_start: str = "2025-11-01"
    date_end: str = "2026-10-31"
    date_label: str = "近 12 个月"
    filters: dict = field(default_factory=dict)
    top_n: int = 10
    intent_type: str = "trend"
    comparison: str | None = None
    confidence: float = 0.82
    rationale: str = "识别为时间趋势分析"
    chart_type: str = "line"
    explicit_full_scan: bool = False
    query_type: str = "aggregate"  # aggregate | rows
    entity: str = ""  # customer | product | order | ""
    source: str = "rule"  # rule | llm

    def to_dict(self) -> dict:
        return asdict(self)


def _last_day(year: int, month: int) -> str:
    return date(year, month, calendar.monthrange(year, month)[1]).isoformat()


def _month_range(start: tuple[int, int], end: tuple[int, int]) -> tuple[str, str]:
    return f"{start[0]:04d}-{start[1]:02d}-01", _last_day(*end)


def parse_date_range(query: str) -> tuple[str, str, str, bool]:
    """Return (start, end, human label, full_scan_hint)."""
    text = query.replace(" ", "")
    latest_month_value, latest_day_value = latest_bounds()
    latest_year = int(latest_month_value[:4])
    latest_month = int(latest_month_value[5:7])
    full_scan = bool(re.search(r"全量|全部订单|历史全量|全周期|全部数据", text))

    # Explicit range: 2025-01 ~ 2025-06 / 2025年1月到6月
    m = re.search(r"(20\d{2})[-/年](\d{1,2})月?\s*(?:到|至|~|-)\s*(20\d{2})[-/年](\d{1,2})月?", text)
    if m:
        y1, m1, y2, m2 = map(int, m.groups())
        start, end = _month_range((y1, m1), (y2, m2))
        return start, end, f"{y1}.{m1:02d}–{y2}.{m2:02d}", full_scan

    # Quarter: 2026 Q3 / 2026年第三季度
    q = re.search(r"(20\d{2})年?[Qq]([1-4])", text)
    if q:
        year, quarter = int(q.group(1)), int(q.group(2))
        m1 = (quarter - 1) * 3 + 1
        start, end = _month_range((year, m1), (year, m1 + 2))
        return start, end, f"{year} Q{quarter}", full_scan

    # Explicit year+month
    m = re.search(r"(20\d{2})年?(\d{1,2})月", text)
    if m:
        year, month = int(m.group(1)), int(m.group(2))
        if 1 <= month <= 12:
            return f"{year}-{month:02d}-01", _last_day(year, month), f"{year}.{month:02d}", full_scan

    # Explicit year
    m = re.search(r"(20\d{2})年?(?:度|全年)?", text)
    if m and not re.search(r"近|最近|过去", text):
        year = int(m.group(1))
        if 2024 <= year <= 2026:
            end_year = min(year, latest_year)
            end_month = latest_month if end_year == latest_year else 12
            start, end = _month_range((year, 1), (end_year, end_month))
            return start, end, f"{year} 年", full_scan

    if re.search(r"今年|本年", text):
        start, end = _month_range((latest_year, 1), (latest_year, latest_month))
        return start, end, f"{latest_year} 年至今", full_scan
    if re.search(r"去年|上年", text):
        start, end = _month_range((latest_year - 1, 1), (latest_year - 1, 12))
        return start, end, f"{latest_year - 1} 年", full_scan

    if re.search(r"上半年", text):
        start, end = _month_range((latest_year, 1), (latest_year, 6))
        return start, end, f"{latest_year} 上半年", full_scan
    if re.search(r"下半年", text):
        start, end = _month_range((latest_year, 7), (latest_year, 12))
        return start, end, f"{latest_year} 下半年", full_scan

    # last N days
    m = re.search(r"(?:近|最近|过去)(\d{1,3}|[一二两三四五六七八九十]+)天", text)
    if m:
        n = _num(m.group(1))
        end = date.fromisoformat(latest_day_value)
        start = end - timedelta(days=n - 1)
        return start.isoformat(), end.isoformat(), f"近 {n} 天", full_scan

    # last N months
    m = re.search(r"(?:近|最近|过去)(\d{1,2}|[一二两三四五六七八九十]+)个?月", text)
    if m:
        n = max(1, _num(m.group(1)))
        # n months ending with the latest complete month, inclusive.
        start_idx = latest_year * 12 + (latest_month - 1) - (n - 1)
        start_year, start_month0 = divmod(start_idx, 12)
        return f"{start_year:04d}-{start_month0 + 1:02d}-01", _last_day(latest_year, latest_month), f"近 {n} 个月", full_scan

    # a bare month (3月) defaults to the latest year
    m = re.search(r"(?<!\d)(\d{1,2})月", text)
    if m:
        month = int(m.group(1))
        if 1 <= month <= 12:
            return f"{latest_year}-{month:02d}-01", _last_day(latest_year, month), f"{latest_year}.{month:02d}", full_scan

    # default: trailing 12 months ending at the latest month in the warehouse
    start_idx = latest_year * 12 + (latest_month - 1) - 11
    start_year, start_month0 = divmod(start_idx, 12)
    return (
        f"{start_year:04d}-{start_month0 + 1:02d}-01",
        latest_day_value,
        "近 12 个月",
        full_scan,
    )


def _num(value: str) -> int:
    if value.isdigit():
        return int(value)
    if value == "十二":
        return 12
    if value == "十":
        return 10
    return CN_NUM.get(value, 6)


def previous_period(start: str, end: str) -> tuple[str, str]:
    s, e = date.fromisoformat(start), date.fromisoformat(end)
    span = (e - s).days + 1
    prev_end = s - timedelta(days=1)
    prev_start = prev_end - timedelta(days=span - 1)
    return prev_start.isoformat(), prev_end.isoformat()


def parse_intent(query: str) -> Intent:
    text = query.lower()
    metric = "revenue"
    # Ordered: most specific metric first.
    if re.search(r"退款率|退货率|退款占比", query):
        metric = "refund_rate"
    elif re.search(r"利润率|毛利率|净利率", query):
        metric = "margin"
    elif re.search(r"客单价|aov|平均订单金额", text):
        metric = "aov"
    elif re.search(r"利润|毛利", query):
        metric = "profit"
    elif re.search(r"订单量|订单数|多少单|下单量", query):
        metric = "orders"
    elif re.search(r"客户数|用户数|买家数|多少人", query):
        metric = "customers"
    elif re.search(r"销量|件数|卖了多少件", query):
        metric = "quantity"

    dimension = None
    dimension_label = "整体"
    wants_trend_dim = bool(re.search(r"趋势|每月|月度|月份|走势|逐月|时间序列", query))
    if re.search(r"商品|产品|单品|爆品|sku|top\s*\d*", text):
        dimension = "product_name"
    elif re.search(r"品类|类目|分类|品类结构|商品结构", query):
        dimension = "category"
    elif wants_trend_dim and not re.search(r"品类|类目|商品|产品", query):
        # A trend question about a region/channel still groups by time; the
        # region/channel becomes a filter instead of the output dimension.
        dimension = "order_month"
    elif re.search(r"地区|区域|大区|省份|城市", query):
        dimension = "region"
    elif re.search(r"渠道|平台|天猫|京东|抖音|小程序|线下", query):
        dimension = "channel"
    elif re.search(r"新老|新客|老客|客户类型", query):
        dimension = "customer_type"
    elif re.search(r"人群|分层|会员|segment|画像", query):
        dimension = "segment"
    elif re.search(r"趋势|每月|月度|月份|走势|逐月|时间序列", query):
        dimension = "order_month"
    elif re.search(r"每年|年度|逐年|同比", query):
        dimension = "year"

    intent_type = "kpi"
    if re.search(r"为什么|原因|归因|下滑|下降|异常|诊断|怎么回事|问题", query):
        intent_type = "diagnosis"
    elif re.search(r"趋势|走势|每月|逐月|月度", query):
        intent_type = "trend"
    elif re.search(r"排名|排行|top|最高|最低|最好|最差|前\d+", text):
        intent_type = "ranking"
    elif re.search(r"占比|结构|贡献|分别|各|分布", query):
        intent_type = "breakdown"
    elif re.search(r"对比|相比|同比|环比|vs", text):
        intent_type = "comparison"

    if dimension is None:
        dimension = "order_month" if intent_type in {"trend", "diagnosis", "comparison"} else None
    if intent_type == "diagnosis" and dimension is None:
        dimension = "category"
    if dimension:
        dimension_label = DIMENSIONS[dimension]["label"]
    if intent_type in {"trend", "diagnosis"} and dimension == "order_month":
        chart = "line"
    elif dimension in DIMENSIONS:
        chart = DIMENSIONS[dimension]["chart"]
        if metric in {"refund_rate", "margin"} and chart == "donut":
            chart = "bar"
    else:
        chart = "kpi"

    filters = {}
    for region in REGIONS:
        if region in query:
            filters["region"] = region
            break
    for category in CATEGORIES:
        if category in query:
            filters["category"] = category
            break
    for channel in CHANNELS:
        if channel in query:
            filters["channel"] = channel
            break
    if "新客" in query:
        filters["customer_type"] = "新客"
    elif "老客" in query:
        filters["customer_type"] = "老客"

    start, end, label, full_scan = parse_date_range(query)
    top = re.search(r"(?:top|前)\s*(\d{1,2})", text)
    top_n = int(top.group(1)) if top else 10
    comparison = None
    if "同比" in query:
        comparison = "yoy"
    elif "环比" in query:
        comparison = "mom"
    elif intent_type == "comparison":
        comparison = "previous"

    confidence = 0.72
    if metric != "revenue" or dimension or filters:
        confidence = 0.86
    if re.search(r"为什么|归因|异常", query):
        confidence = 0.9
    if not re.search(r"销售额|gmv|收入|订单|利润|品类|地区|渠道|趋势|退款", query, re.I):
        confidence = min(confidence, 0.68)

    rationale = _rationale(metric, dimension, filters, label, intent_type)

    # Detail/listing questions ("查询 10 个客户", "列出前 5 个商品") are not
    # aggregate KPI questions. Detect the entity and switch to rows mode.
    entity_map = {
        "客户": "customer",
        "用户": "customer",
        "会员": "customer",
        "商品": "product",
        "产品": "product",
        "sku": "product",
        "订单": "order",
    }
    entity = ""
    for noun, key in entity_map.items():
        if noun.lower() in text:
            entity = key
            break
    list_verb = bool(re.search(r"查询|列出|展示|显示|给我|返回|看看|看一下|拉取|取", query))
    list_noun = bool(re.search(r"明细|清单|列表|原始数据|记录", query))
    has_number = bool(re.search(r"\d{1,4}\s*(个|条|位|名|笔)?", text))
    if entity and list_verb and (has_number or re.search(r"这些|所有|全部", query)):
        query_type = "rows"
        metric = "rows"
        metric_label = "明细"
        dimension = None
        dimension_label = "明细"
        intent_type = "list"
        chart = "table"
        rationale = f"明细查询：返回 {top_n} 条 {entity} 记录，不做聚合"
        return Intent(
            question=query,
            metric=metric,
            metric_label=metric_label,
            dimension=None,
            dimension_label=dimension_label,
            date_start=start,
            date_end=end,
            date_label=label,
            filters=filters,
            top_n=top_n,
            intent_type="list",
            comparison=None,
            confidence=0.9,
            rationale=rationale,
            chart_type="table",
            explicit_full_scan=full_scan,
            query_type="rows",
            entity=entity,
        )
    if list_noun and list_verb and not entity:
        entity = "order"

    return Intent(
        question=query,
        metric=metric,
        metric_label=METRICS[metric]["label"],
        dimension=dimension,
        dimension_label=dimension_label,
        date_start=start,
        date_end=end,
        date_label=label,
        filters=filters,
        top_n=top_n,
        intent_type=intent_type,
        comparison=comparison,
        confidence=confidence,
        rationale=rationale,
        chart_type=chart,
        explicit_full_scan=full_scan,
        query_type="rows" if (entity and list_noun) else "aggregate",
        entity=entity,
    )


def _rationale(metric: str, dimension: str | None, filters: dict, label: str, intent_type: str) -> str:
    bits = [f"指标：{METRICS[metric]['label']}", f"时间：{label}"]
    if dimension:
        bits.append(f"维度：{DIMENSIONS[dimension]['label']}")
    if filters:
        bits.append("过滤：" + "、".join(f"{k}={v}" for k, v in filters.items()))
    bits.append(f"任务：{intent_type}")
    return "；".join(bits)


def _build_rows_plan(intent: Intent) -> dict:
    """Deterministic detail-table SQL used when the model is unavailable."""
    limit = max(1, min(int(intent.top_n or 10), 200))
    entity = intent.entity or "order"
    if entity == "customer":
        sql = (
            "SELECT customer_id, customer_name, segment, region, signup_date, lifetime_value "
            "FROM dim_customer ORDER BY lifetime_value DESC LIMIT ?"
        )
        params: tuple = (limit,)
        title = f"{limit} 位客户明细"
    elif entity == "product":
        sql = (
            "SELECT product_id, product_name, category, unit_price, unit_cost, launch_date "
            "FROM dim_product ORDER BY unit_price DESC LIMIT ?"
        )
        params = (limit,)
        title = f"{limit} 个商品明细"
    else:
        sql = (
            "SELECT order_id, order_date, customer_id, product_name, category, region, channel, "
            "revenue, status FROM fact_orders WHERE status != 'cancelled' "
            "AND order_date >= ? AND order_date <= ? ORDER BY order_date DESC LIMIT ?"
        )
        params = (intent.date_start, intent.date_end, limit)
        title = f"{limit} 条订单明细"
    return {
        "sql": sql,
        "params": params,
        "title": title,
        "dimension": None,
        "dimension_label": "明细",
        "metric": "rows",
        "metric_label": "明细",
        "chart": "table",
        "format": "number",
        "unit": "行",
        "mode": "rows",
        "entity": entity,
    }


def build_sql(intent: Intent) -> dict:
    if intent.query_type == "rows":
        return _build_rows_plan(intent)
    metric_sql = METRICS[intent.metric]["sql"]
    dim_sql = DIMENSIONS[intent.dimension]["sql"] if intent.dimension else None
    dim_label = DIMENSIONS[intent.dimension]["label"] if intent.dimension else None
    order = DIMENSIONS[intent.dimension]["order"] if intent.dimension else ""
    if intent.intent_type in {"ranking", "breakdown"} and intent.dimension not in {"order_month", "year"}:
        order = "metric DESC"
    if intent.dimension == "product_name":
        order = "metric DESC"

    params: list = [intent.date_start, intent.date_end]
    where = ["f.status != 'cancelled'", "f.order_date >= ?", "f.order_date <= ?"]
    for key, value in intent.filters.items():
        if key in {"region", "category", "channel", "customer_type"}:
            where.append(f"f.{key} = ?")
            params.append(value)
    join = ""
    if intent.dimension == "segment":
        join = " JOIN dim_customer c ON f.customer_id = c.customer_id"

    select = ["1 AS _one"]
    group = ""
    if dim_sql:
        select = [f"{dim_sql} AS dim"]
        group = f" GROUP BY {dim_sql}"
    select.append(f"{metric_sql} AS metric")
    select.append("COUNT(DISTINCT f.order_id) AS orders")
    if intent.metric == "refund_rate":
        select.append("SUM(f.is_refund) AS refunds")
    if intent.metric in {"revenue", "profit"}:
        select.append("COUNT(DISTINCT f.order_id) AS order_count")
        select.append("ROUND(SUM(f.revenue) * 1.0 / COUNT(DISTINCT f.order_id), 2) AS aov")

    sql = "SELECT " + ", ".join(select) + " FROM fact_orders f" + join
    sql += " WHERE " + " AND ".join(where) + group
    if dim_sql:
        sql += f" ORDER BY {order}"
        if intent.dimension in {"product_name", "category", "region", "channel", "segment"}:
            sql += f" LIMIT {max(3, min(50, intent.top_n))}"
        else:
            sql += " LIMIT 60"
    title = _title(intent)
    return {
        "sql": sql,
        "params": tuple(params),
        "title": title,
        "dimension": intent.dimension,
        "dimension_label": dim_label,
        "metric": intent.metric,
        "metric_label": intent.metric_label,
        "chart": intent.chart_type,
        "format": METRICS[intent.metric]["format"],
        "unit": METRICS[intent.metric]["unit"],
    }


def _title(intent: Intent) -> str:
    prefix = intent.date_label
    filters = ""
    if intent.filters:
        filters = " · " + " / ".join(str(v) for v in intent.filters.values())
    if intent.dimension:
        return f"{prefix}{filters} {intent.dimension_label} {intent.metric_label}"
    return f"{prefix}{filters} {intent.metric_label}"


def comparison_sql(intent: Intent) -> tuple[str, tuple]:
    prev_start, prev_end = previous_period(intent.date_start, intent.date_end)
    filter_params: list = []
    where = [
        "status != 'cancelled'",
        "((order_date >= ? AND order_date <= ?) OR (order_date >= ? AND order_date <= ?))",
    ]
    for key, value in intent.filters.items():
        if key in {"region", "category", "channel", "customer_type"}:
            where.append(f"{key} = ?")
            filter_params.append(value)
    metric = METRICS[intent.metric]["sql"].replace("f.", "")
    sql = (
        f"SELECT CASE WHEN order_date >= ? THEN 'current' ELSE 'previous' END AS period, "
        f"{metric} AS metric, COUNT(DISTINCT order_id) AS orders "
        f"FROM fact_orders WHERE " + " AND ".join(where) + " GROUP BY period"
    )
    # CASE parameter first, then the four range placeholders, then filters.
    params = [intent.date_start, intent.date_start, intent.date_end, prev_start, prev_end, *filter_params]
    return sql, tuple(params)


def suggestions() -> list[dict]:
    return [
        {
            "icon": "spark",
            "title": "洞察增长拐点",
            "prompt": "分析近 24 个月 GMV 的异常、趋势与动态阈值，找出增长拐点并预测未来 3 个月。",
            "agents": ["insight"],
            "tag": "深度分析",
        },
        {
            "icon": "query",
            "title": "拆解品类结构",
            "prompt": "查询 2026 年各品类销售额与利润，按 GMV 排序，并给出集中度判断。",
            "agents": ["query"],
            "tag": "NL2SQL",
        },
        {
            "icon": "presentation",
            "title": "生成经营复盘",
            "prompt": "基于当前对话生成一份 2026 年经营复盘 PPT，包含趋势、异常、贡献和建议。",
            "agents": ["report"],
            "tag": "ppt-master",
        },
    ]


def build_insight_sqls(intent: Intent) -> dict:
    """Queries used by the insight agent.

    The analysis window is always the user's requested window.  For short
    windows we also fetch a bounded look-back (56 days) so rolling baselines and
    same-weekday anomaly detection have enough history; callers must only show
    results inside ``start..end``.
    """
    start, end = intent.date_start, intent.date_end
    _, latest_day = latest_bounds()
    if intent.explicit_full_scan:
        # Only an explicit request ("全量 / 全部订单") widens the window.
        start = "2024-11-01"
        end = latest_day

    try:
        window_days = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1
    except ValueError:
        window_days = 0
    lookback_days = 56 if 0 < window_days < 90 else 0
    fetch_start = start
    if lookback_days:
        fetch_start = (date.fromisoformat(start) - timedelta(days=lookback_days)).isoformat()

    def where_for(from_date: str) -> tuple[str, list]:
        clause = ["f.status != 'cancelled'", "f.order_date >= ?", "f.order_date <= ?"]
        values: list = [from_date, end]
        for key, value in intent.filters.items():
            if key in {"region", "category", "channel", "customer_type"}:
                clause.append(f"f.{key} = ?")
                values.append(value)
        return " AND ".join(clause), values

    fetch_clause, fetch_params = where_for(fetch_start)
    window_clause, window_params = where_for(start)

    monthly = (
        "SELECT f.order_month AS dim, ROUND(SUM(f.revenue),2) AS revenue, "
        "COUNT(DISTINCT f.order_id) AS orders, ROUND(SUM(f.profit),2) AS profit, "
        "ROUND(100.0*SUM(f.is_refund)/COUNT(*),2) AS refund_rate "
        f"FROM fact_orders f WHERE {fetch_clause} GROUP BY f.order_month ORDER BY dim"
    )
    daily = (
        "SELECT f.order_date AS dim, ROUND(SUM(f.revenue),2) AS revenue, "
        "COUNT(DISTINCT f.order_id) AS orders "
        f"FROM fact_orders f WHERE {fetch_clause} GROUP BY f.order_date ORDER BY dim"
    )
    category = (
        "SELECT f.category AS dim, ROUND(SUM(f.revenue),2) AS revenue, "
        "ROUND(SUM(f.profit),2) AS profit, COUNT(DISTINCT f.order_id) AS orders "
        f"FROM fact_orders f WHERE {window_clause} GROUP BY f.category ORDER BY revenue DESC"
    )
    return {
        "start": start,
        "end": end,
        "fetch_start": fetch_start,
        "lookback_days": lookback_days,
        "window_days": window_days,
        "params": tuple(fetch_params),
        "window_params": tuple(window_params),
        "monthly": monthly,
        "daily": daily,
        "category": category,
    }
