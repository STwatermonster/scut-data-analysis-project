-- 订单级指标宽表视图（口径见 docs/ingest_schema_decisions.xlsx「指标口径」sheet）
-- 占位符 {src} / {where} 由 src/02_metrics.py 注入，默认 data/lake/behavior/**/*.parquet
-- 分析集：美团闪购 + WMDJ极速达；时间链式兜底；履约超时=拣货+配送>40 分钟
-- 负配送时长（原始时间戳倒挂，Q11 保留原值）在指标层截断为 0，并保留 delivery_raw_min 供核查
CREATE OR REPLACE VIEW v_order_metrics AS
WITH base AS (
    SELECT
        "渠道订单号", "一级渠道", "二级渠道", "订单类型", "当前状态",
        "日期", "大区", "小区", "门店", "配送距离", "是否3km订单",
        "拣货时长", "履约时长", "配送时长" AS "源配送时长",
        "履约超时" AS "源履约超时", "拣货超时" AS "源拣货超时", "配送超时" AS "源配送超时",
        "预计送达开始时间", "预计送达结束时间", month,
        -- P2 时间链式兜底：下单→定案→抛单→接单→到店→取货→妥投，为空取前一项
        "下单时间" AS t_order,
        COALESCE("定案时间", "下单时间") AS t_dan,
        COALESCE("抛单时间", "定案时间", "下单时间") AS t_throw,
        COALESCE("接单时间", "抛单时间", "定案时间", "下单时间") AS t_accept,
        COALESCE("到店时间", "接单时间", "抛单时间", "定案时间", "下单时间") AS t_arrive,
        COALESCE("取货时间", "到店时间", "接单时间", "抛单时间", "定案时间", "下单时间") AS t_pick,
        COALESCE("妥投时间", "取货时间", "到店时间", "接单时间", "抛单时间", "定案时间", "下单时间") AS t_deliver
    FROM read_parquet('{src}', hive_partitioning=true)
    WHERE "二级渠道" IN ('美团闪购', 'WMDJ极速达') {where}
),
raw_calc AS (
    SELECT
        *,
        CAST(extract(hour FROM t_order) AS INTEGER) AS "小时",
        "拣货时长" AS pick_min,
        date_diff('minute', t_throw, t_deliver) AS delivery_raw_min
    FROM base
),
calc AS (
    SELECT
        *,
        CASE
            WHEN extract(hour FROM t_order) BETWEEN 11 AND 13 THEN '午高峰'
            WHEN extract(hour FROM t_order) BETWEEN 17 AND 19 THEN '晚高峰'
            ELSE '平峰'
        END AS "时段",
        -- P4 配送时长（负倒挂截断为 0，原值见 delivery_raw_min）
        GREATEST(0, delivery_raw_min) AS delivery_min,
        pick_min + GREATEST(0, delivery_raw_min) AS overall_min,
        -- M02 有效履约时长（分布观察，不作超时判据）
        CASE
            WHEN "订单类型" = '即时达' THEN GREATEST(0, date_diff('minute', t_order, t_deliver))
            ELSE GREATEST(0, date_diff('minute', "预计送达开始时间", t_deliver))
        END AS effective_fulfill_min,
        -- M12 超时分钟数
        GREATEST(0, pick_min + GREATEST(0, delivery_raw_min) - 40) AS overtime_min,
        -- M03 分段耗时
        date_diff('minute', t_order, t_dan) AS seg_order_dan,
        date_diff('minute', t_dan, t_throw) AS seg_dan_throw,
        date_diff('minute', t_throw, t_accept) AS seg_throw_accept,
        date_diff('minute', t_accept, t_arrive) AS seg_accept_arrive,
        date_diff('minute', t_arrive, t_pick) AS seg_arrive_pick,
        date_diff('minute', t_pick, t_deliver) AS seg_pick_deliver,
        -- P7 / M13 3km 与距离分箱
        CASE WHEN "配送距离" <= 3000 THEN 1 ELSE 0 END AS is_3km,
        CASE
            WHEN "配送距离" <= 1000 THEN '<=1000m'
            WHEN "配送距离" <= 3000 THEN '1000-3000m'
            ELSE '>3000m'
        END AS distance_bin,
        -- P5 / P6 总判据与归因达标线
        CASE WHEN pick_min + GREATEST(0, delivery_raw_min) > 40 THEN 1 ELSE 0 END AS is_overtime,
        CASE WHEN pick_min < 8 THEN 1 ELSE 0 END AS is_pick_lt8,
        CASE WHEN GREATEST(0, delivery_raw_min) < 35 THEN 1 ELSE 0 END AS is_delivery_lt35,
        CASE WHEN pick_min >= 8 THEN 1 ELSE 0 END AS is_pick_unmet,
        CASE WHEN GREATEST(0, delivery_raw_min) >= 35 THEN 1 ELSE 0 END AS is_delivery_unmet
    FROM raw_calc
),
hour_bucket AS (
    SELECT "门店", "日期", "小时", COUNT(*) AS hour_orders
    FROM calc GROUP BY 1, 2, 3
),
store_avg AS (
    SELECT "门店", AVG(hour_orders) AS avg_hour_orders_store
    FROM hour_bucket GROUP BY 1
)
SELECT
    c."渠道订单号", c."日期", c."小时", c."时段", c.month,
    c."大区", c."小区", c."门店", c."一级渠道", c."二级渠道", c."订单类型",
    c."配送距离", c.is_3km, c.distance_bin,
    c.pick_min, c.delivery_min, c.delivery_raw_min, c.overall_min, c.effective_fulfill_min, c.overtime_min,
    c.seg_order_dan, c.seg_dan_throw, c.seg_throw_accept,
    c.seg_accept_arrive, c.seg_arrive_pick, c.seg_pick_deliver,
    c.is_overtime, c.is_pick_lt8, c.is_delivery_lt35, c.is_pick_unmet, c.is_delivery_unmet,
    c."源配送时长", c."源履约超时", c."源拣货超时", c."源配送超时",
    hb.hour_orders, sa.avg_hour_orders_store,
    hb.hour_orders / NULLIF(sa.avg_hour_orders_store, 0) AS busy_load_index,
    c.t_order, c.t_dan, c.t_throw, c.t_accept, c.t_arrive, c.t_pick, c.t_deliver
FROM calc c
JOIN hour_bucket hb
  ON c."门店" IS NOT DISTINCT FROM hb."门店"
 AND c."日期" IS NOT DISTINCT FROM hb."日期"
 AND c."小时" = hb."小时"
JOIN store_avg sa ON c."门店" IS NOT DISTINCT FROM sa."门店"
