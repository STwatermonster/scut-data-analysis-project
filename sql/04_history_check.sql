-- SQL reference for F07 and F08. F07 uses order counts regardless of outcome.
-- F08 tracks changes to the sum of daily rates and the number of valid days.
-- This avoids expanding every order into seven joins in the independent audit.
WITH counts AS (
    SELECT "门店",order_day,"小时",count(*) AS n FROM b GROUP BY 1,2,3
), hourly AS (
    SELECT s."门店",s.order_day,h."小时",coalesce(c.n,0) AS n
    FROM (SELECT DISTINCT "门店",order_day FROM counts) s CROSS JOIN range(24) AS h("小时")
    LEFT JOIN counts c USING("门店",order_day,"小时")
), demand AS (
    SELECT "门店",order_day,"小时",count(*) OVER w AS observed_days,
           coalesce(avg(n) OVER w,0) AS avg_hour,coalesce(stddev_pop(n) OVER w,0) AS sd_hour
    FROM hourly WINDOW w AS (PARTITION BY "门店","小时" ORDER BY order_day
                 RANGE BETWEEN INTERVAL 7 DAY PRECEDING AND INTERVAL 1 DAY PRECEDING)
), events AS (
    SELECT "门店",order_day,
           greatest(known_at,order_day+INTERVAL 1 DAY-INTERVAL 1 MICROSECOND) AS tm,
           count(*) AS n,sum(is_pick_lt8) AS p,sum(is_delivery_lt35) AS d
    FROM b WHERE known_at IS NOT NULL AND known_at::date<=order_day+7 GROUP BY 1,2,3
), rates AS (
    SELECT "门店",order_day,tm,sum(p) OVER w/sum(n) OVER w AS pick,
           sum(d) OVER w/sum(n) OVER w AS delivery
    FROM events WINDOW w AS (PARTITION BY "门店",order_day ORDER BY tm)
), deltas AS (
    SELECT "门店",order_day,tm,pick-lag(pick,1,0) OVER w AS dp,
           delivery-lag(delivery,1,0) OVER w AS dd,(row_number() OVER w=1)::int AS dn
    FROM rates WINDOW w AS (PARTITION BY "门店",order_day ORDER BY tm)
), updates AS (
    SELECT "门店",order_day+i::int AS target,
           greatest(tm,(order_day+i::int)::timestamp-INTERVAL 1 MICROSECOND) AS available,
           sum(dp) AS dp,sum(dd) AS dd,sum(dn) AS dn
    FROM deltas CROSS JOIN range(1,8) offsets(i)
    WHERE tm::date<=order_day+i::int GROUP BY 1,2,3
), quality AS (
    SELECT "门店",target,available,sum(dn) OVER w AS completed_days,
           sum(dp) OVER w/sum(dn) OVER w AS avg_pick,
           sum(dd) OVER w/sum(dn) OVER w AS avg_delivery
    FROM updates WINDOW w AS (PARTITION BY "门店",target ORDER BY available)
), verified AS (
    SELECT b."门店",b.order_day,b."小时",b.seen_days,b.same_hour_7d,b.same_hour_sd_7d,
           b.settled_days IS DISTINCT FROM coalesce(q.completed_days,0)
               OR abs(b.pick_pass_7d-coalesce(q.avg_pick,.5))>1e-9
               OR abs(b.delivery_pass_7d-coalesce(q.avg_delivery,.5))>1e-9 AS differs
    FROM b ASOF LEFT JOIN quality q
      ON b."门店"=q."门店" AND b.order_day=q.target AND b.t_order>q.available
)
SELECT count(*) AS checked,countif(observed_days IS NULL) AS missing,
       countif(seen_days IS DISTINCT FROM observed_days
               OR abs(same_hour_7d-avg_hour)>1e-7
               OR abs(same_hour_sd_7d-sd_hour)>1e-6) AS f07_mismatch,
       countif(differs) AS f08_mismatch
FROM verified LEFT JOIN demand USING("门店",order_day,"小时")
