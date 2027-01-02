"""Shared paths and small I/O helpers for the B stages. Run from repository root."""
import os
for name in ("POLARS_MAX_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "OMP_NUM_THREADS"):
    os.environ.setdefault(name, "4")

from pathlib import Path
import json
import duckdb
from schema import FEATURES_DIR, LAKE_DIR, OUT_DIR, ROOT, TMP_DIR, PRIMARY_KEY

COURSE = OUT_DIR / 'course'
ORDERS = FEATURES_DIR / 'ads_order_feature'
FACTORS = FEATURES_DIR / 'b_order_factors'
SQL = ROOT / 'sql'
VERSION = '2026-12-27/Q13-Q17 + B01/2027-01-02-asof-f06'
SEED = 20261229
STORE, CHANNEL, KIND = '门店', '二级渠道', '订单类型'


def database():
    db = duckdb.connect(config={'threads': 4, 'memory_limit': '5GB'})
    db.execute("SET preserve_insertion_order=false")
    db.execute("SET temp_directory='tmp/duck-spill'")
    return db


def path_sql(path):
    return "'" + Path(path).as_posix().replace("'", "''") + "'"


def parquet(path):
    return f"read_parquet({path_sql(path)}, hive_partitioning=true)"


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False,
                               default=str), encoding='utf-8')


def write_csv(frame, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(path, index=False, encoding='utf-8-sig', float_format='%.10g')


def check(condition, message):
    if not condition:
        raise ValueError(message)
