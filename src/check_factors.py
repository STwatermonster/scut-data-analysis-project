"""Independent full SQL audit of rolling windows, including simultaneous and cross-file orders."""
import json
from course import database, parquet, FACTORS, COURSE, ORDERS, LAKE_DIR, SQL, check, save_json, write_csv


def main():
    db = database()
    src = FACTORS / 'order_month=*/part.parquet'
    db.execute('CREATE VIEW factors AS SELECT * FROM ' + parquet(src))
    audit = db.execute("""
      WITH x AS (
        SELECT prior_30m, file_month, order_month, t_order, "门店",
          count(*) OVER (PARTITION BY "门店" ORDER BY t_order RANGE BETWEEN
            INTERVAL 30 MINUTE PRECEDING AND INTERVAL 1 MICROSECOND PRECEDING) AS expected,
          count(*) OVER (PARTITION BY "门店", t_order) AS peers
        FROM factors
      )
      SELECT count(*) AS rows_checked, countif(prior_30m IS DISTINCT FROM expected) AS mismatch,
             countif(peers > 1) AS tied_rows, countif(order_month<>file_month) AS cross_file_month
      FROM x""").fetchone()
    stats = dict(zip([c[0] for c in db.description], audit))
    check(stats['rows_checked'] > 0 and stats['mismatch']==0, 'F02 不符')
    # Daily close is a retrospective output only. Never read it into a predictor.
    out = COURSE/'01_factors'
    daily = db.execute("""
      SELECT order_day, "门店", count(*) AS orders, count(known_at) AS completed,
             countif(known_at::date>order_day) AS crossed_midnight,
             countif(t_deliver::date>order_day) AS delivered_later,
             countif(known_at::date>order_day+1) AS after_d1,
             countif(known_at::date>order_day+7) AS after_d7,
             sum(is_overtime) AS late, avg(is_overtime) AS overtime_rate,
             avg(is_pick_lt8) AS pick_pass, avg(is_delivery_lt35) AS delivery_pass
      FROM factors GROUP BY 1,2 ORDER BY 1,2""").df()
    check(daily.orders.sum()==daily.completed.sum()==stats['rows_checked'], '经营日汇总未配平')
    write_csv(daily, out/'daily_by_order_day.csv')
    for key in ['crossed_midnight','delivered_later','after_d1','after_d7']:
        stats[key] = int(daily[key].sum())
    # A previous-day outcome can first be used at midnight (if already
    # finished) or strictly after its own completion. Group all ties.
    db.execute("""
      CREATE TEMP TABLE changes AS
      SELECT "门店", order_day,
             greatest(known_at, order_day+INTERVAL 1 DAY-INTERVAL 1 MICROSECOND) AS tm,
             count(*) AS n, sum(is_overtime) AS late
      FROM factors WHERE known_at IS NOT NULL AND known_at::date<=order_day+1 GROUP BY 1,2,3""")
    result = db.execute("""
      WITH stores AS (
        SELECT "门店",order_day,tm,sum(late) OVER w / sum(n) OVER w AS rate
        FROM changes WINDOW w AS (PARTITION BY "门店", order_day ORDER BY tm)
      ), market AS (
        SELECT order_day,tm,sum(sum(late)) OVER w / sum(sum(n)) OVER w AS market_rate
        FROM changes GROUP BY 1,2 WINDOW w AS (PARTITION BY order_day ORDER BY tm)
      ), joined AS (
        SELECT f.store_risk_d1,f.cold_d1,f.order_day,f.t_order,s.rate
        FROM factors f ASOF LEFT JOIN stores s ON f."门店"=s."门店"
           AND f.order_day-1=s.order_day AND f.t_order>s.tm
      )
      SELECT countif(abs(j.store_risk_d1-coalesce(j.rate,m.market_rate,.5))>1e-9) AS d1_mismatch,
             countif((j.rate IS NULL)<>(j.cold_d1=1)) AS cold_mismatch,
             countif(j.rate IS NULL AND m.market_rate IS NOT NULL) AS market_used,
             countif(j.rate IS NULL AND m.market_rate IS NULL) AS prior_missing
      FROM joined j ASOF LEFT JOIN market m ON j.order_day-1=m.order_day AND j.t_order>m.tm
    """).fetchone()
    stats.update(zip([c[0] for c in db.description],result))
    check(result[0]==result[1]==0, 'F05 或冷启动不符')
    print('历史核对',stats,flush=True)
    baseline = json.loads((out/'checks.json').read_text(encoding='utf8'))
    # Independently count both exclusion causes and overlap on the unfiltered A rows.
    raw = db.execute(f"""
      WITH raw AS (
        SELECT epoch(l."预计送达结束时间"-l."预计送达开始时间")>86400 AS too_long,
               epoch(l."预计送达开始时间"-a.t_order)<0 AS too_early
        FROM {parquet(ORDERS/'month=*/*.parquet')} a
        LEFT JOIN {parquet(LAKE_DIR/'month=*/*.parquet')} l USING("渠道订单号")
      )
      SELECT count(*) AS input_rows, countif(too_long OR too_early) AS excluded,
             countif(too_long) AS over_day, countif(too_early) AS early_start,
             countif(too_long AND too_early) AS overlap FROM raw""").fetchone()
    stats['scope'] = dict(zip([c[0] for c in db.description],raw))
    check(stats['scope']==baseline['scope'] and raw[0]-raw[1]==stats['rows_checked'],
          'F06 原始量或剔除原因不符')
    result = db.execute(f"""
      SELECT count(*) AS joined_rows, count(distinct f."渠道订单号") AS unique_orders,
        countif(f.t_order IS DISTINCT FROM a.t_order OR f.order_day<>a.t_order::date
                OR f.known_at IS DISTINCT FROM greatest(a.t_deliver,a.t_pick,a.t_arrive,
                       a.t_dan,a.t_accept,a.t_throw)) AS clock_mismatch,
        countif(f."小时"<>hour(a.t_order) OR f.weekday<>isodow(a.t_order)
                OR f.peak<>(hour(a.t_order) IN (11,12,13,17,18,19))::int) AS f01_mismatch,
        countif(f."二级渠道"<>a."二级渠道" OR f."订单类型"<>a."订单类型"
                OR f."门店"<>a."门店") AS f03_mismatch,
        countif(f.is_3km<>(a."配送距离"<=3000)::int OR f.distance_bin<>
                CASE WHEN a."配送距离"<=1000 THEN '<=1000m'
                     WHEN a."配送距离"<=3000 THEN '1000-3000m' ELSE '>3000m' END) AS f04_mismatch,
        countif(a."配送距离"=0) AS zero_meters, countif(a."配送距离"=3000) AS at_3km,
        countif(f.buffer_min IS DISTINCT FROM
                epoch(l."预计送达结束时间"-l."预计送达开始时间")/60.0) AS f06_mismatch,
        countif(f.buffer_min<=0 OR f.buffer_min IS NULL) AS invalid_width,
        countif(f.buffer_min>1440) AS over_day, max(f.buffer_min) AS max_minutes,
        countif(l."预计送达开始时间"<f.t_order) AS early_start,
        countif(l."预计送达结束时间"<f.t_order) AS early_end,
        countif(f.seen_days=0) AS no_hour_history,
        countif(f.seen_days BETWEEN 1 AND 6) AS partial_hour_history,
        countif(f.settled_days=0) AS no_rate_history
      FROM factors f JOIN {parquet(ORDERS/'month=*/*.parquet')} a USING("渠道订单号")
        JOIN {parquet(LAKE_DIR/'month=*/*.parquet')} l USING("渠道订单号")
    """).fetchone()
    stats.update(zip([c[0] for c in db.description],result))
    check(stats['joined_rows']==stats['unique_orders']==stats['rows_checked']==baseline['rows'],
          '主键、来源关联或总量异常')
    check(stats['over_day']==stats['early_start']==0, 'F06 异常单仍存在')
    check(not any(v for k,v in stats.items() if k.endswith('mismatch')), '源表与特征不符')
    print(stats,flush=True)
    save_json(out/'independent_sql.json',stats)
    # Keep the seven-day audit runnable from the B01 branch alone.
    db.execute('CREATE TEMP VIEW b AS SELECT * FROM factors')
    result = db.execute((SQL/'04_history_check.sql').read_text(encoding='utf8')).fetchone()
    seven = dict(zip([c[0] for c in db.description], result))
    check(seven['checked']==stats['rows_checked'] and
          not any(seven[k] for k in ('missing','f07_mismatch','f08_mismatch')),
          '七日历史复算不符')
    save_json(out/'seven_day_audit.json',seven)
    print('七日历史复核',seven,flush=True)


if __name__ == '__main__':
    main()
