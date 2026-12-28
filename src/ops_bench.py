"""W3-A 性能压测：对全量扫描、分区裁剪、关联、聚合、窗口函数做基准。

对照 PRD「1GB 级数据单机分钟级完成」要求。
用法：python src/ops_bench.py [--out out/benchmark.csv]
"""
from __future__ import annotations

import argparse
import csv
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from schema import FEATURES_DIR, OUT_DIR  # noqa: E402

LAKE = "read_parquet('data/lake/behavior/**/*.parquet', hive_partitioning=true)"
FEAT = "read_parquet('data/features/ads_order_feature/**/*.parquet', hive_partitioning=true)"
SUM = "read_parquet('data/features/ads_kpi_summary.parquet')"
LAKE_1M = "read_parquet('data/lake/behavior/month=2025-01/*.parquet', hive_partitioning=true)"

CASES = [
    ("全量扫描", "L0 lake 全量 count", f"SELECT count(*) FROM {LAKE}"),
    ("分区裁剪", "L0 单月 count（分区裁剪）", f"SELECT count(*) FROM {LAKE_1M}"),
    ("分区裁剪", "L0 多月 where month IN", f"SELECT count(*) FROM {LAKE} WHERE month IN ('2025-01','2025-06','2026-01')"),
    ("分组聚合", "L0 全量按渠道×类型聚合", f"""
        SELECT "二级渠道", "订单类型", count(*) AS n, avg("配送距离") AS d
        FROM {LAKE} GROUP BY 1, 2
    """),
    ("分组聚合", "L2 宽表按门店×小时聚合（含超时率）", f"""
        SELECT "门店", "小时", count(*) AS n, avg(is_overtime) AS ot
        FROM {FEAT} GROUP BY 1, 2
    """),
    ("跨表关联", "L0↔L2 主键关联计数", f"""
        SELECT count(*) FROM (SELECT "渠道订单号" FROM {LAKE}) a
        JOIN (SELECT "渠道订单号" FROM {FEAT}) b USING ("渠道订单号")
    """),
    ("窗口函数", "L2 按门店×日期小时排名（模拟忙时窗口）", f"""
        SELECT "渠道订单号", row_number() OVER (PARTITION BY "门店", "日期", "小时" ORDER BY "渠道订单号") AS rn
        FROM {FEAT}
    """.replace("\n", " ")),
    ("汇总读取", "ads_kpi_summary 全量读取", f"SELECT sum(order_qty), avg(overtime_rate) FROM {SUM}"),
]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="W3-A 性能压测基准")
    parser.add_argument("--out", type=Path, default=OUT_DIR / "benchmark.csv")
    parser.add_argument("--warmup", action="store_true", help="先跑一次预热查询")
    args = parser.parse_args(argv)

    con = duckdb.connect()
    con.execute("SET threads TO 4")
    con.execute("SET memory_limit='6GB'")
    if args.warmup:
        con.execute(f"SELECT count(*) FROM {LAKE_1M}").fetchone()

    rows = []
    for category, name, sql in CASES:
        t0 = time.perf_counter()
        n = con.execute(sql).fetchall()
        sec = round(time.perf_counter() - t0, 3)
        row_count = len(n)
        rows.append([category, name, sec, row_count, datetime.now(timezone.utc).isoformat()])
        print(f"  [{category}] {name}: {sec}s (返回 {row_count} 行)", flush=True)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["类别", "用例", "耗时(秒)", "返回行数", "时间"])
        w.writerows(rows)
    print("基准结果:", args.out, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
