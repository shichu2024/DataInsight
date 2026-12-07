"""Semantic schema catalog for table and column retrieval."""
from __future__ import annotations

import re
from dataclasses import dataclass, field

TABLE_META = {
    "fact_orders": {
        "label": "订单事实表",
        "description": "订单商品行粒度，覆盖下单、收入、成本、利润、退款与渠道。",
        "grain": "order item",
        "row_estimate": 171026,
        "synonyms": ["订单", "销售", "营收", "GMV", "交易", "退款", "利润"],
        "columns": {
            "order_id": ("订单号", ["订单", "单号", "订单量"], "TEXT"),
            "order_date": ("下单日期", ["日期", "天", "日"], "TEXT"),
            "order_month": ("下单月份", ["月份", "月", "月度"], "TEXT"),
            "year": ("年份", ["年", "年度"], "INTEGER"),
            "quarter": ("季度", ["季度", "Q"], "TEXT"),
            "customer_id": ("客户 ID", ["客户", "用户"], "TEXT"),
            "product_id": ("商品 ID", ["商品", "产品"], "TEXT"),
            "product_name": ("商品名称", ["商品", "产品", "爆品"], "TEXT"),
            "category": ("一级品类", ["品类", "分类", "类目"], "TEXT"),
            "region": ("大区", ["区域", "地区", "大区"], "TEXT"),
            "channel": ("销售渠道", ["渠道", "平台"], "TEXT"),
            "quantity": ("购买件数", ["件数", "销量", "数量"], "INTEGER"),
            "unit_price": ("商品原价", ["价格", "单价"], "REAL"),
            "discount": ("折扣率", ["折扣", "优惠"], "REAL"),
            "revenue": ("折后收入", ["GMV", "销售额", "营收", "收入"], "REAL"),
            "cost": ("商品成本", ["成本"], "REAL"),
            "profit": ("经营利润", ["利润", "毛利"], "REAL"),
            "status": ("订单状态", ["状态", "取消", "完成"], "TEXT"),
            "is_refund": ("退款标记", ["退款", "退货"], "INTEGER"),
            "customer_type": ("新老客", ["新客", "老客", "新老"], "TEXT"),
        },
    },
    "dim_product": {
        "label": "商品维表",
        "description": "商品主数据、品类归属、价格与成本。",
        "grain": "product",
        "row_estimate": 40,
        "synonyms": ["商品", "产品", "SKU", "品类"],
        "columns": {
            "product_id": ("商品 ID", ["商品"], "TEXT"),
            "product_name": ("商品名称", ["商品", "产品"], "TEXT"),
            "category": ("一级品类", ["品类", "类目"], "TEXT"),
            "sub_category": ("子品类", ["子类"], "TEXT"),
            "unit_price": ("标准售价", ["价格"], "REAL"),
            "unit_cost": ("标准成本", ["成本"], "REAL"),
            "launch_date": ("上市日期", ["上市", "日期"], "TEXT"),
        },
    },
    "dim_customer": {
        "label": "客户维表",
        "description": "客户画像、会员分层、注册区域与生命周期价值。",
        "grain": "customer",
        "row_estimate": 24000,
        "synonyms": ["客户", "用户", "会员", "人群"],
        "columns": {
            "customer_id": ("客户 ID", ["客户", "用户"], "TEXT"),
            "customer_name": ("客户名称", ["客户"], "TEXT"),
            "segment": ("客户分层", ["分层", "人群", "会员"], "TEXT"),
            "region": ("注册区域", ["区域"], "TEXT"),
            "signup_date": ("注册日期", ["注册", "日期"], "TEXT"),
            "lifetime_value": ("生命周期价值", ["LTV", "价值"], "REAL"),
        },
    },
    "dim_region": {
        "label": "区域维表",
        "description": "大区负责人、层级与仓配中心。",
        "grain": "region",
        "row_estimate": 7,
        "synonyms": ["区域", "大区", "仓配"],
        "columns": {
            "region": ("大区", ["区域", "地区"], "TEXT"),
            "manager": ("区域负责人", ["负责人"], "TEXT"),
            "tier": ("区域层级", ["层级"], "TEXT"),
            "warehouse": ("仓配中心", ["仓库", "仓"], "TEXT"),
        },
    },
    "marketing_spend": {
        "label": "营销投放表",
        "description": "月度分渠道投放费用、曝光、点击与归因 GMV。",
        "grain": "month × channel",
        "row_estimate": 140,
        "synonyms": ["营销", "投放", "ROI", "渠道", "费用"],
        "columns": {
            "month": ("月份", ["月份", "月"], "TEXT"),
            "channel": ("渠道", ["渠道"], "TEXT"),
            "spend": ("投放费用", ["费用", "预算", "花费"], "REAL"),
            "impressions": ("曝光量", ["曝光"], "INTEGER"),
            "clicks": ("点击量", ["点击"], "INTEGER"),
            "attributed_gmv": ("归因 GMV", ["归因", "GMV"], "REAL"),
        },
    },
}

COLUMN_LABELS = {
    "status": "订单状态",
    "is_refund": "退款标记",
    "revenue": "收入",
    "profit": "利润",
    "category": "品类",
    "region": "大区",
    "channel": "渠道",
    "order_month": "月份",
    "order_date": "日期",
    "product_name": "商品",
    "customer_type": "新老客",
}


@dataclass
class SchemaHit:
    table: str
    label: str
    description: str
    score: float
    columns: list[dict] = field(default_factory=list)


def _tokens(text: str) -> set[str]:
    text = text.lower()
    latin = re.findall(r"[a-z0-9_]{2,}", text)
    chinese = re.findall(r"[\u4e00-\u9fff]{2,}", text)
    grams: list[str] = []
    for chunk in chinese:
        grams.extend(chunk[i : i + 2] for i in range(max(1, len(chunk) - 1)))
        if len(chunk) <= 4:
            grams.append(chunk)
    return set(latin + grams)


def search_schema(query: str, limit: int = 4) -> list[SchemaHit]:
    q = _tokens(query)
    hits: list[SchemaHit] = []
    for table, meta in TABLE_META.items():
        table_text = " ".join(meta["synonyms"]) + " " + meta["description"] + " " + table
        table_score = sum(2.4 for token in q if token in table_text.lower())
        cols = []
        col_score = 0.0
        for name, (label, synonyms, dtype) in meta["columns"].items():
            haystack = (label + " " + " ".join(synonyms) + " " + name).lower()
            score = sum(1.0 for token in q if token in haystack)
            if score:
                col_score += score
                cols.append(
                    {
                        "name": name,
                        "label": label,
                        "type": dtype,
                        "score": round(score, 2),
                    }
                )
        if cols or table_score:
            hits.append(
                SchemaHit(
                    table=table,
                    label=meta["label"],
                    description=meta["description"],
                    score=round(table_score + col_score * 0.8, 2),
                    columns=sorted(cols, key=lambda c: -c["score"])[:10],
                )
            )
    hits.sort(key=lambda h: -h.score)
    if not hits:
        hits = [
            SchemaHit(
                table="fact_orders",
                label="订单事实表",
                description=TABLE_META["fact_orders"]["description"],
                score=0.5,
                columns=[
                    {"name": "order_month", "label": "月份", "type": "TEXT", "score": 1},
                    {"name": "revenue", "label": "收入", "type": "REAL", "score": 1},
                    {"name": "category", "label": "品类", "type": "TEXT", "score": 1},
                ],
            )
        ]
    return hits[:limit]


def dataset_profile() -> dict:
    return {
        "tables": [
            {
                "name": name,
                "label": meta["label"],
                "grain": meta["grain"],
                "rows": meta["row_estimate"],
                "description": meta["description"],
                "columns": len(meta["columns"]),
            }
            for name, meta in TABLE_META.items()
        ],
        "total_rows": sum(meta["row_estimate"] for meta in TABLE_META.values()),
        "updated_at": "2026-10-31 23:00",
    }

# NetOps demo datasets (seeded by server/netops_seed.py)
TABLE_META.update(
    {
        "device_kpi": {
            "label": "设备 KPI 明细",
            "description": "网络设备 5 分钟粒度 KPI（流量、利用率、时延、丢包），长表结构。",
            "grain": "device/metric/5min",
            "row_estimate": 8640,
            "synonyms": ["设备", "KPI", "流量", "时延", "丢包", "利用率", "巡检"],
            "columns": {
                "ts": ("时间", ["时间", "时刻"], "TEXT"),
                "device_id": ("设备 ID", ["设备", "网元"], "TEXT"),
                "device_name": ("设备名称", ["设备名称"], "TEXT"),
                "site": ("站点", ["站点", "机房"], "TEXT"),
                "region": ("区域", ["区域", "大区"], "TEXT"),
                "metric": ("指标名", ["指标", "KPI"], "TEXT"),
                "value": ("指标值", ["值", "数值"], "REAL"),
                "unit": ("单位", ["单位"], "TEXT"),
            },
        },
        "alarm_events": {
            "label": "告警事件",
            "description": "网络设备告警记录，含级别、类型、状态与时间。",
            "grain": "alarm",
            "row_estimate": 62,
            "synonyms": ["告警", "事件", "故障", "根因"],
            "columns": {
                "alarm_id": ("告警 ID", ["告警编号"], "TEXT"),
                "ts": ("告警时间", ["时间"], "TEXT"),
                "device_id": ("设备 ID", ["设备"], "TEXT"),
                "severity": ("级别", ["严重程度"], "TEXT"),
                "alarm_type": ("告警类型", ["类型"], "TEXT"),
                "status": ("状态", ["状态"], "TEXT"),
                "value": ("告警值", ["值"], "REAL"),
            },
        },
    }
)
