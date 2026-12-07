---
title: 核心指标口径
category: metric
tags: [GMV, 营收, 利润, 退款率, 客单价, AOV, 同比, 环比]
---
# 核心指标口径

## GMV / 销售额
`SUM(fact_orders.revenue)`，默认排除 `status = 'cancelled'` 的取消订单。退款订单仍计入 GMV，
退款影响单独通过 `refund_rate` 观察。对外汇报统一使用「万元」，保留 1 位小数。

## 营收
本 demo 中营收与 GMV 同口径，均为折后商品金额，不含运费。若后续接入财务口径，
应改为 `revenue - refund_amount`，并在报告脚注中说明。

## 毛利 / 利润
`SUM(profit)`，`profit = revenue - cost - 履约成本(12 元/单) - 支付手续费(1.8%)`。
利润率 = `profit / revenue`。不要用商品原价计算利润。

## 订单量
`COUNT(DISTINCT order_id)`。事实表为订单商品行，直接 `COUNT(*)` 会高估订单量。

## 客单价 AOV
`SUM(revenue) / COUNT(DISTINCT order_id)`，剔除取消订单。AOV 与品类结构强相关，
分析 AOV 变化时必须同时看品类占比。

## 退款率
`SUM(is_refund) / COUNT(*)`，分母排除取消订单。2026-05 存在一次异常退款波峰，
做同比时应在洞察中单独披露。

## 客户数
`COUNT(DISTINCT customer_id)`。新客定义为 `customer_type = '新客'`，即注册 120 天内下单。

## 同比 / 环比
同比：本期 vs 去年同期；环比：本期 vs 上一相邻周期。月度趋势优先使用环比，
年度复盘优先使用同比。增长率统一 `(本期 - 基期) / 基期 * 100%`。
