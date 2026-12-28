-- 汇总指标表（粒度：日期 × 二级渠道 × 订单类型 × 门店 × 小时，对应 PRD 4.2 ads_kpi_summary）
-- 依赖视图 v_order_metrics（sql/02_order_metrics.sql）
SELECT
    "日期", "小时", "二级渠道", "订单类型", "门店",
    COUNT(*) AS order_qty,
    ROUND(AVG(effective_fulfill_min), 2) AS effective_fulfill_avg,
    QUANTILE_CONT(effective_fulfill_min, 0.50) AS effective_fulfill_p50,
    QUANTILE_CONT(effective_fulfill_min, 0.90) AS effective_fulfill_p90,
    QUANTILE_CONT(effective_fulfill_min, 0.95) AS effective_fulfill_p95,
    ROUND(AVG(is_overtime), 4) AS overtime_rate,
    ROUND(AVG(is_pick_unmet), 4) AS pick_unmet_rate,
    ROUND(AVG(is_delivery_unmet), 4) AS delivery_unmet_rate,
    ROUND(AVG(is_pick_lt8), 4) AS pick_lt8_rate,
    ROUND(AVG(is_delivery_lt35), 4) AS delivery_lt35_rate,
    ROUND(AVG(overtime_min), 2) AS overtime_min_avg,
    ROUND(AVG(is_3km), 4) AS is_3km_ratio,
    MAX(hour_orders) AS busy_peak_orders,
    ROUND(AVG(busy_load_index), 3) AS busy_load_index_avg
FROM v_order_metrics
GROUP BY 1, 2, 3, 4, 5
