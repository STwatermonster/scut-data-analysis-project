-- Only affect the B analysis cohort. Preserve source values and both reasons.
-- A window spanning exactly 24 hours or starting exactly at order time is valid.
CREATE TEMP TABLE f06_excluded AS
WITH flagged AS (
  SELECT f."渠道订单号", f.month AS file_month, f.t_order, f."订单类型",
         l."预计送达开始时间" AS window_start, l."预计送达结束时间" AS window_end,
         l."预计送达结束时间" > l."预计送达开始时间" + INTERVAL 1 DAY AS over_day,
         l."预计送达开始时间" < f.t_order AS early_start
  FROM input_orders f JOIN lake l USING ("渠道订单号")
)
SELECT * FROM flagged WHERE over_day OR early_start;

CREATE TEMP VIEW orders AS
SELECT f.* FROM input_orders f ANTI JOIN f06_excluded USING ("渠道订单号");
