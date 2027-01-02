import unittest
from datetime import datetime, timedelta
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from history import historical_features
import polars as pl


def fixture():
    base = datetime(2026, 2, 1)
    times = [base + timedelta(minutes=i) for i in (-31, -30, -1, 0, 0, 1, 5, 1440)]
    return pl.DataFrame({
        '门店':['A']*6+['B','A'], '渠道订单号':list(map(str,range(8))),
        't_order':times, '小时':[t.hour for t in times], '时段':['平峰']*8,
        'known_at':[t+timedelta(minutes=10) for t in times],
        'is_overtime':[0,1,1,1,0,0,1,0], 'is_pick_lt8':[1]*8, 'is_delivery_lt35':[0]*8,
    },schema_overrides={'小时':pl.Int32})


class HistoricalTest(unittest.TestCase):
    def test_boundary_simultaneous_and_censor(self):
        frame = historical_features(fixture()).sort('渠道订单号')
        self.assertEqual(frame['prior_30m'].to_list(), [0,1,2,2,2,3,0,0])
        # The third order is still in flight at midnight.
        self.assertEqual(frame['store_risk_d1'][3], .5)
        self.assertEqual(frame['same_hour_7d'][3], 0)
        self.assertEqual(frame['cold_d1'][6], 1)
        self.assertEqual(frame['same_hour_7d'][7], 1.5)
        self.assertAlmostEqual(frame['store_risk_d1'][7], 1/3)

    def test_future_labels_cannot_change_inputs(self):
        before = fixture()
        changed = before.with_columns(pl.when(pl.col('渠道订单号') >= '2').then(
            1-pl.col('is_overtime')).otherwise(pl.col('is_overtime')).alias('is_overtime'))
        def peek(x):
            return historical_features(x).filter(pl.col('渠道订单号')=='3').select(
                'prior_30m','store_risk_d1','same_hour_7d','pick_pass_7d','delivery_pass_7d')
        self.assertTrue(peek(before).equals(peek(changed)))

    def test_midnight_updates_and_market_are_strict(self):
        # Order 2 placed in January completes at 00:09 on February 1.
        original = fixture().with_columns(
            pl.when(pl.col('渠道订单号')=='2').then(0).otherwise(1).alias('is_pick_lt8'))
        moment = datetime(2026, 2, 1, 0, 9)
        def probe(key, store, seconds):
            t = moment + timedelta(seconds=seconds)
            return original.head(1).with_columns(
                pl.lit(key).alias('渠道订单号'), pl.lit(store).alias('门店'),
                pl.lit(t).alias('t_order'), pl.lit(t+timedelta(minutes=15)).alias('known_at'),
                pl.lit(0).alias('小时'))
        extra = [probe('e','A',0), probe('a','A',1), probe('b','B',1)]
        frame = historical_features(pl.concat([original, *extra]).reverse())
        def row(key):
            return frame.filter(pl.col('渠道订单号') == key).row(0, named=True)
        self.assertEqual(row('e')['store_risk_d1'], .5)
        self.assertEqual(row('e')['pick_pass_7d'], 1.)
        self.assertEqual(row('6')['store_risk_d1'], .5)
        for key in ('a', 'b'):
            self.assertAlmostEqual(row(key)['store_risk_d1'], 2/3)
        self.assertAlmostEqual(row('a')['pick_pass_7d'], 2/3)
        self.assertEqual(row('b')['cold_d1'], 1)
        self.assertEqual(row('b')['settled_days'], 0)
        self.assertEqual(row('b')['pick_pass_7d'], .5)

    def test_delayed_pair_window_equal_day_weights_and_missing(self):
        t = datetime(2026, 2, 2, 12)
        # Two orders finish simultaneously seven days after their order day.
        times = [t-timedelta(days=i) for i in [8,7,7,3,1,0,0]]
        outcomes = [t-timedelta(days=1), t, t, None, t-timedelta(hours=5), None, None]
        times[-1] += timedelta(seconds=1)
        data = fixture().head(7).with_columns(
            pl.lit('A').alias('门店'), pl.Series('t_order', times), pl.lit(12).alias('小时'),
            pl.Series('known_at', outcomes), pl.Series('is_pick_lt8',[1,0,0,1,1,0,0]),
            pl.Series('is_delivery_lt35',[1,1,1,1,0,0,0]))
        f = historical_features(data).sort('渠道订单号')
        self.assertEqual(f['settled_days'].tail(2).to_list(), [1, 2])
        self.assertEqual(f['pick_pass_7d'].tail(2).to_list(), [1., .5])
        self.assertEqual(f['delivery_pass_7d'].tail(2).to_list(), [0., .5])
        self.assertEqual(f['seen_days'][-1], 3)
        self.assertAlmostEqual(f['same_hour_7d'][-1], 4/3)
        self.assertAlmostEqual(f['same_hour_sd_7d'][-1], 2**.5/3)

    def test_no_result_available_yet(self):
        data = fixture().with_columns(pl.lit(None, dtype=pl.Datetime).alias('known_at'))
        f = historical_features(data)
        self.assertTrue((f['cold_d1'] == 1).all())
        self.assertTrue((f['settled_days'] == 0).all())
        for key in ('store_risk_d1', 'pick_pass_7d', 'delivery_pass_7d'):
            self.assertTrue((f[key] == .5).all())
