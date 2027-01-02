-- Expected slots are available only in L0. Keep observed outcomes separate from model inputs.
SELECT f."渠道订单号", f."门店", f."二级渠道", f."订单类型", f.month AS file_month,
       f.t_order, f.t_deliver, greatest(f.t_deliver, f.t_pick, f.t_arrive, f.t_dan,
            f.t_accept, f.t_throw) AS known_at,
       f."小时", f."时段", f.is_3km, f.distance_bin,
       date_diff('second', l."预计送达开始时间",l."预计送达结束时间") / 60.0 AS buffer_min,
       f.is_overtime, f.overtime_min, f.is_pick_lt8, f.is_delivery_lt35,
       f.pick_min, f.delivery_min, strftime(f.t_order, '%Y-%m') AS order_month
FROM orders f LEFT JOIN lake l ON f."渠道订单号"=l."渠道订单号"
