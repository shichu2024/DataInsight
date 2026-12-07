"""Generate a realistic, deterministic retail warehouse for the demo.

The dataset intentionally contains seasonality, growth, campaign spikes,
supply-chain dips and a refund wave so that the insight agent has something
genuine to discover.  It is large enough (180k+ rows) to exercise the dynamic
local-vs-Spark routing path.

Run:
    python scripts/seed_data.py
"""
from __future__ import annotations

import math
import os
import random
import sqlite3
import sys
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from config import WAREHOUSE_DB, ensure_dirs  # noqa: E402

SEED = 20261108

CATEGORIES = [
    ("数码电子", 0.15, 0.44, (899, 6999), 0.88),
    ("家用电器", 0.12, 0.48, (399, 4299), 0.94),
    ("服饰鞋包", 0.20, 0.56, (159, 1299), 1.02),
    ("美妆个护", 0.18, 0.62, (89, 899), 1.06),
    ("食品饮料", 0.15, 0.60, (39, 399), 1.00),
    ("户外运动", 0.08, 0.52, (129, 2999), 1.00),
    ("家居生活", 0.09, 0.58, (99, 1599), 0.98),
    ("母婴玩具", 0.03, 0.55, (59, 1899), 0.96),
]

PRODUCTS = {
    "数码电子": [
        ("星曜 Pro 智能手机", 4999, 0.20),
        ("声浪 Air 无线耳机", 899, 0.26),
        ("时刻 S3 智能手表", 1599, 0.24),
        ("轻羽 11 英寸平板", 2799, 0.22),
        ("Boom 便携音箱", 499, 0.28),
    ],
    "家用电器": [
        ("清风 X5 空气净化器", 1899, 0.30),
        ("净界 S8 扫地机器人", 3299, 0.32),
        ("晨光全自动咖啡机", 1599, 0.28),
        ("本味 IH 电饭煲", 699, 0.26),
        ("柔风高速吹风机", 599, 0.30),
    ],
    "服饰鞋包": [
        ("云感轻羽绒服", 899, 0.38),
        ("逐风缓震运动鞋", 599, 0.40),
        ("城市通勤托特包", 459, 0.42),
        ("暖绒针织衫", 299, 0.36),
        ("直筒水洗牛仔裤", 359, 0.38),
    ],
    "美妆个护": [
        ("光透修护精华液", 469, 0.50),
        ("云绒保湿面霜", 329, 0.48),
        ("暮色木质香水", 599, 0.46),
        ("氨基酸洗发水", 129, 0.42),
        ("水光面膜 10 片装", 159, 0.44),
    ],
    "食品饮料": [
        ("每日坚果礼盒", 169, 0.34),
        ("云南精品咖啡豆", 139, 0.38),
        ("零糖气泡水 12 瓶", 79, 0.32),
        ("有机纯牛奶 24 盒", 119, 0.30),
        ("追剧零食组合", 99, 0.36),
    ],
    "户外运动": [
        ("牧野 2 人露营帐篷", 1299, 0.36),
        ("山脊 45L 登山背包", 799, 0.38),
        ("疾风骑行头盔", 399, 0.34),
        ("静心天然橡胶瑜伽垫", 269, 0.42),
        ("雪线三合一冲锋衣", 1599, 0.34),
    ],
    "家居生活": [
        ("云眠纯棉四件套", 599, 0.40),
        ("白檀香薰蜡烛", 159, 0.46),
        ("原木五层收纳柜", 899, 0.36),
        ("暮光陶瓷餐具套装", 399, 0.42),
        ("阅读护眼台灯", 329, 0.38),
    ],
    "母婴玩具": [
        ("启智城市积木套装", 299, 0.42),
        ("轻旅婴儿推车", 1299, 0.34),
        ("小小科学家绘本", 129, 0.40),
        ("云朵毛绒玩具", 159, 0.44),
        ("营养辅食料理机", 699, 0.34),
    ],
}

REGIONS = [
    ("华东", 0.32, "张明", "核心", "上海仓"),
    ("华南", 0.20, "李婷", "核心", "广州仓"),
    ("华北", 0.18, "王然", "核心", "北京仓"),
    ("华中", 0.12, "周凯", "成长", "武汉仓"),
    ("西南", 0.10, "陈晓", "成长", "成都仓"),
    ("东北", 0.05, "赵磊", "培育", "沈阳仓"),
    ("西北", 0.03, "孙悦", "培育", "西安仓"),
]

CHANNELS = [
    ("天猫", 0.35),
    ("京东", 0.28),
    ("抖音", 0.22),
    ("小程序", 0.10),
    ("线下门店", 0.05),
]

SEGMENTS = [("新锐白领", 0.34), ("品质家庭", 0.28), ("Z 世代", 0.22), ("高价值会员", 0.11), ("银发人群", 0.05)]

MONTH_FACTOR = {
    1: 0.93, 2: 0.82, 3: 0.96, 4: 1.00, 5: 1.03, 6: 1.12,
    7: 0.97, 8: 1.03, 9: 1.02, 10: 1.06, 11: 1.27, 12: 1.15,
}
WEEKDAY_FACTOR = [0.95, 0.96, 1.00, 1.01, 1.06, 1.12, 1.07]  # Mon..Sun


def weighted(items, rng):
    r = rng.random()
    acc = 0.0
    for item in items:
        acc += item[-1] if isinstance(item, tuple) else item
        if r <= acc:
            return item
    return items[-1]


def date_factor(day: date, month_index: int) -> float:
    factor = MONTH_FACTOR[day.month] * WEEKDAY_FACTOR[day.weekday()]
    factor *= 1.0 + 0.0075 * month_index  # steady growth
    # campaign moments
    if (day.month == 11 and 8 <= day.day <= 13) or (day.month == 6 and 15 <= day.day <= 20):
        factor *= 1.48
    if day.month == 12 and 10 <= day.day <= 14:
        factor *= 1.24
    if day.month == 8 and 15 <= day.day <= 21 and day.year == 2026:
        factor *= 1.58
    if day.year == 2026 and day.month == 3 and 9 <= day.day <= 17:
        factor *= 0.56  # simulated supply-chain disruption
    if day.year == 2026 and day.month == 5 and 18 <= day.day <= 24:
        factor *= 0.93
    if day.year == 2026 and day.month == 7 and 5 <= day.day <= 9:
        factor *= 0.86
    return factor


def category_weights(progress: float):
    """Categories drift over time: outdoor and beauty grow, appliances soften."""
    weights = []
    for name, base, _, _, trend in CATEGORIES:
        if name == "户外运动":
            w = base * (1 + 0.75 * progress)
        elif name == "美妆个护":
            w = base * (1 + 0.28 * progress)
        elif name == "家用电器":
            w = base * (1 - 0.18 * progress)
        else:
            w = base * trend
        weights.append((name, w))
    total = sum(w for _, w in weights)
    return [(name, w / total) for name, w in weights]


def build(force: bool = False) -> dict:
    ensure_dirs()
    if WAREHOUSE_DB.exists() and not force:
        con = sqlite3.connect(WAREHOUSE_DB)
        try:
            count = con.execute("select count(*) from fact_orders").fetchone()[0]
            if count > 100_000:
                return {"skipped": True, "orders": count}
        except sqlite3.Error:
            pass
        finally:
            con.close()

    if WAREHOUSE_DB.exists():
        WAREHOUSE_DB.unlink()
    rng = random.Random(SEED)
    con = sqlite3.connect(WAREHOUSE_DB)
    con.executescript(
        """
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=OFF;
        CREATE TABLE dim_region (
            region TEXT PRIMARY KEY,
            manager TEXT,
            tier TEXT,
            warehouse TEXT
        );
        CREATE TABLE dim_product (
            product_id TEXT PRIMARY KEY,
            product_name TEXT,
            category TEXT,
            sub_category TEXT,
            unit_price REAL,
            unit_cost REAL,
            launch_date TEXT
        );
        CREATE TABLE dim_customer (
            customer_id TEXT PRIMARY KEY,
            customer_name TEXT,
            segment TEXT,
            region TEXT,
            signup_date TEXT,
            lifetime_value REAL
        );
        CREATE TABLE fact_orders (
            order_id TEXT PRIMARY KEY,
            order_date TEXT,
            order_month TEXT,
            year INTEGER,
            quarter TEXT,
            customer_id TEXT,
            product_id TEXT,
            product_name TEXT,
            category TEXT,
            region TEXT,
            channel TEXT,
            quantity INTEGER,
            unit_price REAL,
            discount REAL,
            revenue REAL,
            cost REAL,
            profit REAL,
            status TEXT,
            is_refund INTEGER,
            customer_type TEXT
        );
        CREATE TABLE marketing_spend (
            month TEXT,
            channel TEXT,
            spend REAL,
            impressions INTEGER,
            clicks INTEGER,
            attributed_gmv REAL
        );
        """
    )

    for region, _, manager, tier, warehouse in REGIONS:
        con.execute("INSERT INTO dim_region VALUES (?,?,?,?)", (region, manager, tier, warehouse))

    products = []
    for category, row in PRODUCTS.items():
        for idx, (name, price, cost_rate) in enumerate(row, start=1):
            product_id = f"P{list(PRODUCTS).index(category) + 1:02d}{idx:02d}"
            cost = round(price * cost_rate, 2)
            launch = date(2023, 1, 1) + timedelta(days=rng.randint(0, 900))
            products.append((product_id, name, category, name.split(" ")[-1], float(price), cost, launch.isoformat()))
    con.executemany("INSERT INTO dim_product VALUES (?,?,?,?,?,?,?)", products)

    region_names = [r[0] for r in REGIONS]
    customers = []
    for i in range(1, 24001):
        segment = weighted(SEGMENTS, rng)[0]
        region = weighted([(r[0], r[1]) for r in REGIONS], rng)[0]
        signup = date(2023, 1, 1) + timedelta(days=rng.randint(0, 1300))
        ltv = round(max(80, rng.lognormvariate(8.4, 0.75)), 2)
        customers.append((f"C{i:06d}", f"顾客{i:04d}", segment, region, signup.isoformat(), ltv))
    con.executemany("INSERT INTO dim_customer VALUES (?,?,?,?,?,?)", customers)

    product_by_category = {c: [p for p in products if p[2] == c] for c in PRODUCTS}
    start = date(2024, 11, 1)
    end = date(2026, 10, 31)
    days = (end - start).days + 1
    orders = []
    monthly_counts = Counter()
    day_index = 0
    for n in range(days):
        day = start + timedelta(days=n)
        month_index = (day.year - start.year) * 12 + (day.month - start.month)
        progress = n / max(1, days - 1)
        target = 6100 / 30.4 * date_factor(day, month_index)
        target *= rng.uniform(0.93, 1.07)
        count = max(80, int(target))
        weights = category_weights(progress)
        # A mild extra refund wave during May 2026.
        refund_base = 0.090 if (day.year == 2026 and day.month == 5) else 0.044
        for i in range(count):
            category = weighted(weights, rng)[0]
            product = rng.choice(product_by_category[category])
            customer = customers[rng.randrange(len(customers))]
            cust_signup = date.fromisoformat(customer[4])
            customer_type = "新客" if (day - cust_signup).days <= 120 else "老客"
            quantity = rng.choices([1, 2, 3, 4], weights=[0.63, 0.24, 0.09, 0.04])[0]
            discount = rng.choices([0, 0.05, 0.1, 0.15, 0.2, 0.3], weights=[0.28, 0.24, 0.22, 0.13, 0.09, 0.04])[0]
            if day.month == 11 and 8 <= day.day <= 13:
                discount = max(discount, rng.choice([0.1, 0.15, 0.2, 0.25]))
            revenue = round(product[4] * quantity * (1 - discount), 2)
            cost = round(product[5] * quantity, 2)
            profit = round(revenue - cost - 12 - 0.018 * revenue, 2)
            rand = rng.random()
            if rand < refund_base:
                status, refund = "refunded", 1
            elif rand < refund_base + 0.028:
                status, refund = "cancelled", 0
            elif rand < refund_base + 0.052:
                status, refund = "pending", 0
            else:
                status, refund = "completed", 0
            channel = weighted(CHANNELS, rng)[0]
            order_date = day.isoformat()
            order_id = f"SO{day:%Y%m%d}{i:05d}"
            orders.append(
                (
                    order_id, order_date, f"{day:%Y-%m}", day.year,
                    f"{day.year}Q{(day.month - 1) // 3 + 1}", customer[0], product[0],
                    product[1], category, customer[3], channel, quantity,
                    product[4], discount, revenue, cost, profit, status, refund, customer_type,
                )
            )
            monthly_counts[f"{day:%Y-%m}"] += 1
        day_index += 1
        if len(orders) >= 5000:
            con.executemany("INSERT INTO fact_orders VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", orders)
            orders.clear()
    if orders:
        con.executemany("INSERT INTO fact_orders VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", orders)

    # Marketing spend: plausible monthly plan with channel-level returns.
    spend_rows = []
    for month_index, month in enumerate(sorted(monthly_counts)):
        base = 620_000 + month_index * 12_000
        for channel, share in CHANNELS:
            spend = round(base * share * rng.uniform(0.86, 1.14), 2)
            impressions = int(spend / rng.uniform(18, 34))
            clicks = int(impressions * rng.uniform(0.018, 0.048))
            attr = round(spend * rng.uniform(3.1, 5.9), 2)
            spend_rows.append((month, channel, spend, impressions, clicks, attr))
    con.executemany("INSERT INTO marketing_spend VALUES (?,?,?,?,?,?)", spend_rows)

    con.executescript(
        """
        CREATE INDEX idx_orders_date ON fact_orders(order_date);
        CREATE INDEX idx_orders_month ON fact_orders(order_month);
        CREATE INDEX idx_orders_category ON fact_orders(category);
        CREATE INDEX idx_orders_region ON fact_orders(region);
        CREATE INDEX idx_orders_channel ON fact_orders(channel);
        CREATE INDEX idx_orders_customer ON fact_orders(customer_id);
        CREATE INDEX idx_orders_product ON fact_orders(product_id);
        ANALYZE;
        """
    )
    con.commit()
    count = con.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0]
    revenue = con.execute("SELECT ROUND(SUM(revenue),2) FROM fact_orders WHERE status != 'cancelled'").fetchone()[0]
    con.close()
    return {"skipped": False, "orders": count, "revenue": revenue}


if __name__ == "__main__":
    force = "--force" in sys.argv
    started = datetime.now()
    stats = build(force=force)
    print(f"warehouse ready: {stats} in {(datetime.now() - started).total_seconds():.1f}s")
    print(f"file: {WAREHOUSE_DB} ({WAREHOUSE_DB.stat().st_size / 1024 / 1024:.1f} MB)")
