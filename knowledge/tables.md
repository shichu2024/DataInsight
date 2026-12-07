---
title: 数据字典与表列说明
category: schema
tags: [fact_orders, dim_product, dim_customer, marketing_spend, 表, 字段, 列]
---
# 数据字典

## fact_orders（订单事实表）
订单商品行粒度，主键 `order_id`。

| 字段 | 类型 | 说明 |
|---|---|---|
| order_id | TEXT | 订单号，`SO` + 日期 + 序号 |
| order_date | TEXT | 下单日期 `YYYY-MM-DD` |
| order_month | TEXT | 下单月份 `YYYY-MM` |
| year / quarter | INTEGER / TEXT | 年、季度 |
| customer_id | TEXT | 客户 ID，关联 dim_customer |
| product_id / product_name | TEXT | 商品 ID 与名称 |
| category | TEXT | 一级品类，共 8 类 |
| region | TEXT | 大区：华东/华南/华北/华中/西南/东北/西北 |
| channel | TEXT | 渠道：天猫/京东/抖音/小程序/线下门店 |
| quantity | INTEGER | 购买件数 |
| unit_price / discount | REAL | 原价、折扣率（0-1） |
| revenue / cost / profit | REAL | 折后收入、商品成本、利润 |
| status | TEXT | completed / refunded / cancelled / pending |
| is_refund | INTEGER | 退款标记 0/1 |
| customer_type | TEXT | 新客 / 老客 |

## dim_product（商品维表）
`product_id, product_name, category, sub_category, unit_price, unit_cost, launch_date`。

## dim_customer（客户维表）
`customer_id, customer_name, segment, region, signup_date, lifetime_value`。
segment 取值：新锐白领、品质家庭、Z 世代、高价值会员、银发人群。

## dim_region（区域维表）
`region, manager, tier, warehouse`，区域负责人与仓配信息。

## marketing_spend（营销投放月度表）
`month, channel, spend, impressions, clicks, attributed_gmv`，用于渠道 ROI 分析。
