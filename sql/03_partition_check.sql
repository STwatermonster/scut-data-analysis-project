-- 分区表维护：逐分区行数、主键空值、日期范围与渠道覆盖
-- 占位符 {src} 由 src/ops_maintenance.py 注入（L0 lake 或 L2 features）
-- 依赖列：month（hive 分区列）、渠道订单号、日期、二级渠道
SELECT
    month AS partition_month,
    count(*) AS row_count,
    sum(CASE WHEN "渠道订单号" IS NULL THEN 1 ELSE 0 END) AS pk_null,
    count(*) - count(DISTINCT "渠道订单号") AS pk_duplicate,
    min("日期") AS min_date,
    max("日期") AS max_date,
    count(DISTINCT "二级渠道") AS channel_cnt,
    sum(CASE WHEN "配送距离" IS NULL THEN 1 ELSE 0 END) AS dist_null
FROM read_parquet('{src}', hive_partitioning=true)
GROUP BY month
ORDER BY month
