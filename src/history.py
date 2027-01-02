"""Order-time features. No row loops or forward fills across store identities."""
from datetime import timedelta
from course import STORE
import polars as pl

D = 'order_day'
H = '小时'
T = 't_order'
K = [STORE, D]
FLAGS = ['is_overtime', 'is_pick_lt8', 'is_delivery_lt35']


def _timeline(data, keys, flags):
    # We only query past order dates. Results known on the order date are
    # already available at every eligible query, so one bucket suffices.
    events = (data.filter(pl.col('known_at').is_not_null())
              .with_columns(pl.when(pl.col('known_at').dt.date() == pl.col(D))
                            .then(pl.col(D).cast(data.schema['known_at']))
                            .otherwise(pl.col('known_at')).alias('known_at'))
              .group_by(keys + ['known_at'])
              .agg(pl.len().alias('_n'), pl.col(flags).cast(pl.Int64).sum())
              .sort('known_at'))
    # Updates sharing an instant must become visible together.
    totals = events.with_columns(pl.col(['_n'] + flags).cum_sum().over(keys))
    return totals.select(*keys, 'known_at', pl.col(flags) / pl.col('_n'))


def _past_rates(data):
    """Inputs are sorted by prediction time. Only completions strictly before t count."""
    stores = _timeline(data, K, FLAGS)
    market = _timeline(data, [D], ['is_overtime'])
    queries = data.select(STORE, T, D)
    pick, delivery = [], []
    for i in range(1, 8):
        past = queries.with_columns(pl.col(D) - timedelta(days=i))
        # Both inputs are globally time-sorted, hence also sorted within each key.
        visible = past.join_asof(stores, left_on=T, right_on='known_at', by=K,
                                 allow_exact_matches=False, check_sortedness=False)
        if i == 1:
            risk = visible['is_overtime'].alias('store_risk_d1')
            fallback = past.join_asof(market, left_on=T, right_on='known_at', by=D,
                                      allow_exact_matches=False, check_sortedness=False)
            market_risk = fallback['is_overtime'].alias('_market')
        pick.append(visible['is_pick_lt8'].alias(f'_p{i}'))
        delivery.append(visible['is_delivery_lt35'].alias(f'_d{i}'))
    # Null days have no observed outcomes. Average valid daily rates equally.
    daily = pl.DataFrame([risk, market_risk, *pick, *delivery])
    return daily.select(
        pl.coalesce('store_risk_d1', '_market', pl.lit(.5)).alias('store_risk_d1'),
        pl.col('store_risk_d1').is_null().cast(pl.Int8).alias('cold_d1'),
        pl.mean_horizontal([s.name for s in pick]).fill_null(.5).alias('pick_pass_7d'),
        pl.mean_horizontal([s.name for s in delivery]).fill_null(.5).alias('delivery_pass_7d'),
        pl.sum_horizontal([pl.col(s.name).is_not_null().cast(pl.UInt32)
                           for s in pick]).alias('settled_days'))


def historical_features(frame):
    data = frame.with_columns(pl.col(T).dt.date().alias(D)).sort([STORE, T, '渠道订单号'])
    # The closed-left interval excludes every simultaneous order, not just this row.
    counts = data.rolling(index_column=T, group_by=STORE, period='30m', closed='left').agg(
        pl.len().alias('prior_30m'))
    # Parallel group execution does not guarantee row order. Identical instants
    # have the same left-closed count. Match by keys, never by row position.
    data = data.join(counts.unique(), on=[STORE,T], how='left', validate='m:1')
    data = data.with_columns(
                             pl.col(T).dt.weekday().alias('weekday'),
                             (pl.col('时段') != '平峰').cast(pl.Int8).alias('peak'))
    data = data.sort([T, STORE, '渠道订单号'])
    data = data.hstack(_past_rates(data))
    # A day with any store order contributes all 24 hours, including zero volumes.
    # A completely unobserved store-day is missing, not evidence of zero demand.
    hourly = data.group_by(K + [H]).len(name='qty')
    grid = hourly.select(K).unique().join(
        pl.DataFrame({H: list(range(24))}, schema={H: pl.Int32}), how='cross')
    hours = grid.join(hourly, on=K+[H], how='left').fill_null(0)
    week = pl.concat([hours.with_columns(pl.col(D) + timedelta(days=i))
                      for i in range(1, 8)]).group_by(K+[H]).agg(
        pl.col('qty').mean().alias('same_hour_7d'),
        pl.col('qty').std(ddof=0).alias('same_hour_sd_7d'),
        pl.len().alias('seen_days'))
    return (data.join(week, on=K+[H], how='left', validate='m:1')
            .with_columns(pl.col('seen_days','same_hour_7d','same_hour_sd_7d').fill_null(0)))
