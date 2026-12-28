-- 跨表关联校验：L0 lake / L2 ads_order_feature / ads_kpi_summary
-- 占位符 {lake} / {feat} / {summary} 由 src/ops_maintenance.py 注入
-- 以 "-- >>> 名称" 分段，脚本逐段执行

-- >>> pk_reconcile
-- 主键勾稽：交集、lake 独有、feat 独有、孤儿行
SELECT
    (SELECT count(*) FROM (SELECT "渠道订单号" FROM {lake} INTERSECT SELECT "渠道订单号" FROM {feat})) AS pk_intersect,
    (SELECT count(*) FROM (SELECT "渠道订单号" FROM {lake} EXCEPT SELECT "渠道订单号" FROM {feat})) AS lake_only,
    (SELECT count(*) FROM (SELECT "渠道订单号" FROM {feat} EXCEPT SELECT "渠道订单号" FROM {lake})) AS feat_only_orphan

-- >>> row_value_consistency
-- 行级一致性：交集上共同字段完全一致的订单数 vs 不一致订单数
-- 行级一致性：共同字段完全一致（「是否3km订单」按 Q16 以距离重算，不与原始布尔标记比对）
WITH a AS (
    SELECT "渠道订单号", "日期", "一级渠道", "二级渠道", "订单类型", "门店",
           "配送距离", "拣货时长", "是否3km订单", "配送时长" AS "配送时长_源",
           "履约超时" AS "履约超时_源"
    FROM {lake}
),
b AS (
    SELECT "渠道订单号", "日期", "一级渠道", "二级渠道", "订单类型", "门店",
           "配送距离", pick_min AS "拣货时长", (is_3km = 1) AS "是否3km_重算",
           "源配送时长" AS "配送时长_源", "源履约超时" AS "履约超时_源"
    FROM {feat}
)
SELECT
    count(*) AS joined_rows,
    sum(CASE WHEN a."日期" IS NOT DISTINCT FROM b."日期"
              AND a."一级渠道" IS NOT DISTINCT FROM b."一级渠道"
              AND a."二级渠道" IS NOT DISTINCT FROM b."二级渠道"
              AND a."订单类型" IS NOT DISTINCT FROM b."订单类型"
              AND a."门店" IS NOT DISTINCT FROM b."门店"
              AND a."配送距离" IS NOT DISTINCT FROM b."配送距离"
              AND a."拣货时长" IS NOT DISTINCT FROM b."拣货时长"
              AND a."配送时长_源" IS NOT DISTINCT FROM b."配送时长_源"
              AND a."履约超时_源" IS NOT DISTINCT FROM b."履约超时_源"
             THEN 1 ELSE 0 END) AS exact_match,
    sum(CASE WHEN a."日期" IS NOT DISTINCT FROM b."日期"
              AND a."一级渠道" IS NOT DISTINCT FROM b."一级渠道"
              AND a."二级渠道" IS NOT DISTINCT FROM b."二级渠道"
              AND a."订单类型" IS NOT DISTINCT FROM b."订单类型"
              AND a."门店" IS NOT DISTINCT FROM b."门店"
              AND a."配送距离" IS NOT DISTINCT FROM b."配送距离"
              AND a."拣货时长" IS NOT DISTINCT FROM b."拣货时长"
              AND a."配送时长_源" IS NOT DISTINCT FROM b."配送时长_源"
              AND a."履约超时_源" IS NOT DISTINCT FROM b."履约超时_源"
             THEN 0 ELSE 1 END) AS mismatch,
    sum(CASE WHEN a."是否3km订单" IS DISTINCT FROM b."是否3km_重算" THEN 1 ELSE 0 END) AS is3km_recalc_diff
FROM a JOIN b USING ("渠道订单号")

-- >>> summary_reconcile
-- 汇总表勾稽：feat 按聚合键重算 vs ads_kpi_summary
WITH feat_agg AS (
    SELECT "日期", "小时", "二级渠道", "订单类型", "门店",
           count(*) AS order_qty,
           avg(is_overtime) AS overtime_rate
    FROM {feat}
    GROUP BY 1, 2, 3, 4, 5
),
s AS (
    SELECT "日期", "小时", "二级渠道", "订单类型", "门店", order_qty, overtime_rate
    FROM {summary}
)
SELECT
    (SELECT count(*) FROM feat_agg) AS feat_groups,
    (SELECT count(*) FROM s) AS summary_groups,
    (SELECT sum(order_qty) FROM feat_agg) AS feat_total_orders,
    (SELECT sum(order_qty) FROM s) AS summary_total_orders,
    (SELECT count(*) FROM (
        SELECT f."日期", f."小时", f."二级渠道", f."订单类型", f."门店"
        FROM feat_agg f FULL OUTER JOIN s USING ("日期","小时","二级渠道","订单类型","门店")
        WHERE f.order_qty IS NULL OR s.order_qty IS NULL
           OR f.order_qty <> s.order_qty
           OR abs(f.overtime_rate - s.overtime_rate) > 1e-4
    )) AS group_mismatch
