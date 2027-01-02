"""Build the B factor table from the untouched A outputs, partitioned by real order month."""
import argparse
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from course import (COURSE, FACTORS, TMP_DIR, SQL, PRIMARY_KEY, VERSION,
                    database, save_json, path_sql, write_csv, check)
from b_scope import analysis_inputs, scope_counts
from history import historical_features
import polars as pl
import psutil


def build(sample):
    start = time.perf_counter()
    root = TMP_DIR / 'b_sample' if sample else FACTORS
    manifest = TMP_DIR / 'b_sample.json' if sample else COURSE / '01_factors' / 'checks.json'
    glob = 'month=2025-01/*.parquet' if sample else 'month=*/*.parquet'
    db = database()
    analysis_inputs(db, glob)
    scope, rejected = scope_counts(db)
    n = scope['input_rows'] - scope['excluded']
    db.execute('create view source as ' + (SQL / '04_factor_input.sql').read_text(encoding='utf8'))
    print(f"A 层 {scope['input_rows']:,} 单，F06 排除 {len(rejected):,} 单，B 侧 {n:,} 单",flush=True)
    partitions = []
    peak = 0
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=TMP_DIR, prefix='factor_') as scratch:
        stage = Path(scratch) / 'ordered'
        db.execute(f"COPY source TO {path_sql(stage)} (FORMAT PARQUET, PARTITION_BY(order_month), COMPRESSION ZSTD)")
        db.close()
        files = sorted(stage.glob('order_month=*'))
        tail = None
        for path in files:
            month = path.name.split('=')[1]
            first = date.fromisoformat(month+'-01')
            cur = pl.read_parquet(path/'*.parquet', hive_partitioning=False)
            if tail is not None:
                cur = pl.concat([tail.filter(pl.col('t_order').dt.date() >= first-timedelta(days=7)),cur])
            following = (first.replace(day=28)+timedelta(days=4)).replace(day=1)
            tail = cur.filter(pl.col('t_order').dt.date() >= following-timedelta(days=7))
            result = historical_features(cur).filter(pl.col('order_day') >= first)
            check(result.null_count().sum_horizontal().item() == 0, f'{month} 存在空值')
            check(result[PRIMARY_KEY].n_unique() == result.height, '预约窗口关联重复')
            check(result['buffer_min'].is_between(0,1440).all(), '预计窗口超出 0 至 24 小时')
            check(((result['pick_min'] + result['delivery_min'] > 40).cast(pl.Int32)
                   == result['is_overtime']).all(), '标签与 Q13 不一致')
            check(result['seen_days'].max() <= 7 and result['settled_days'].max() <= 7, '时间窗错误')
            check((result['settled_days'] <= result['seen_days']).all(), '结果天数超过有单天数')
            check((result['known_at'] >= result['t_order']).all(), '结果先于下单时间')
            for col in ('store_risk_d1', 'pick_pass_7d', 'delivery_pass_7d'):
                check(result[col].is_between(0, 1).all(), f'{col} 超出概率范围')
            dst = Path(scratch)/'ready'/path.name
            dst.mkdir(parents=True)
            result.write_parquet(dst/'part.parquet', compression='zstd')
            peak = max(peak, psutil.Process().memory_info().peak_wset
                       if hasattr(psutil.Process().memory_info(), 'peak_wset')
                       else psutil.Process().memory_info().rss)
            partitions.append(dict(month=month, rows=result.height, late=int(result['is_overtime'].sum()),
                                   cold=int(result['cold_d1'].sum())))
            print(f'{month}  {result.height:>7,} 单  日历史缺失 {partitions[-1]["cold"]:,}', flush=True)
        check(sum(row['rows'] for row in partitions) == n, '总量不符')
        extra = {x.name for x in root.glob('order_month=*')} - {x.name for x in files}
        check(not extra, f'发现历史多余分区，需核对 {extra}')
        for folder in files:
            target = root/folder.name
            target.mkdir(exist_ok=True)
            (Path(scratch)/'ready'/folder.name/'part.parquet').replace(target/'part.parquet')
    # Keep row references only in ignored local output, outside review archives.
    write_csv(rejected, manifest.parent/('sample_f06_exclusions.local.csv' if sample else
                                         'f06_exclusions.local.csv'))
    info = dict(version=VERSION, rows=n, unique_keys=n, scope=scope, nulls=0, parts=partitions,
                peak_rss_mb=round(peak/2**20), seconds=round(time.perf_counter()-start, 2))
    save_json(manifest, info)
    print(f'F01–F08 构建及基础检查通过，{n:,} 条，耗时 {info["seconds"]} 秒', flush=True)


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument('--sample', action='store_true')
    mode.add_argument('--full', action='store_true')
    build(ap.parse_args().sample)
