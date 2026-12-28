"""W3-A 分区表维护 + 跨表关联校验（性能压测见 src/ops_bench.py）。

产出：
    * out/partition_inventory.json   分区清单与元数据（行数、主键、日期范围、schema 一致性）
    * out/cross_table_check.json     跨表关联勾稽结果
用法：
    python src/ops_maintenance.py
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from schema import FEATURES_DIR, LAKE_DIR, OUT_DIR  # noqa: E402

SQL_DIR = ROOT / "sql"
LAKE_SRC = "data/lake/behavior/**/*.parquet"
FEAT_SRC = "data/features/ads_order_feature/**/*.parquet"
SUM_SRC = "data/features/ads_kpi_summary.parquet"


def read_sql(name: str, **params: str) -> str:
    text = (SQL_DIR / name).read_text(encoding="utf-8")
    for k, v in params.items():
        text = text.replace("{" + k + "}", v)
    return text


def split_sections(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    cur_name, buf = None, []
    for line in text.splitlines():
        if line.startswith("-- >>> "):
            if cur_name is not None:
                out[cur_name] = "\n".join(buf).strip()
            cur_name = line[len("-- >>> "):].strip()
            buf = []
        elif cur_name is not None:
            buf.append(line)
    if cur_name is not None:
        out[cur_name] = "\n".join(buf).strip()
    return out


def partition_check(con: duckdb.DuckDBPyConnection, root: Path, label: str, src: str) -> dict:
    parts = sorted(p.name for p in root.glob("month=*"))
    files_per_part = {p: len(list((root / p).glob("*.parquet"))) for p in parts}
    schemas = {tuple(pq.read_schema(next((root / p).glob("*.parquet"))).names) for p in parts}
    rows = con.execute(read_sql("03_partition_check.sql", src=src)).fetchall()
    cols = ["partition_month", "row_count", "pk_null", "pk_duplicate", "min_date", "max_date", "channel_cnt", "dist_null"]
    detail = [dict(zip(cols, r)) for r in rows]
    # 连续性：期望从首月到末月无缺口
    months = [p.replace("month=", "") for p in parts]
    def m_num(s: str) -> int:
        y, m = map(int, s.split("-"))
        return y * 12 + m
    expected = set(range(m_num(months[0]), m_num(months[-1]) + 1))
    gaps = sorted({m for m in expected - {m_num(x) for x in months}})
    return {
        "label": label,
        "partition_count": len(parts),
        "file_count": sum(files_per_part.values()),
        "files_per_partition": sorted(set(files_per_part.values())),
        "schema_variants": len(schemas),
        "schema_columns": len(next(iter(schemas))) if schemas else 0,
        "month_range": [months[0], months[-1]],
        "missing_months": [f"{m//12:04d}-{m%12:02d}" for m in gaps],
        "total_rows": sum(d["row_count"] for d in detail),
        "total_pk_null": sum(d["pk_null"] for d in detail),
        "total_pk_duplicate": sum(d["pk_duplicate"] for d in detail),
        "total_dist_null": sum(d["dist_null"] for d in detail),
        "partitions": detail,
    }


def main() -> int:
    con = duckdb.connect()
    con.execute("SET threads TO 4")
    con.execute("SET memory_limit='6GB'")

    print("1) 分区表维护校验...", flush=True)
    lake = partition_check(con, LAKE_DIR, "L0 lake", LAKE_SRC)
    feat = partition_check(con, FEATURES_DIR / "ads_order_feature", "L2 ads_order_feature", FEAT_SRC)
    assert lake["schema_variants"] == 1 and feat["schema_variants"] == 1, "分区 schema 不一致"
    assert lake["total_pk_null"] == 0 and lake["total_pk_duplicate"] == 0, "lake 主键异常"
    assert feat["total_pk_null"] == 0 and feat["total_pk_duplicate"] == 0, "feat 主键异常"
    assert not lake["missing_months"] and not feat["missing_months"], "月份分区不连续"
    print(f"   lake: {lake['partition_count']} 分区 {lake['total_rows']} 行, {lake['schema_columns']} 列, schema 一致", flush=True)
    print(f"   feat: {feat['partition_count']} 分区 {feat['total_rows']} 行, {feat['schema_columns']} 列, schema 一致", flush=True)

    inv = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "contract": "docs/ingest_schema_decisions.xlsx",
        "lake": lake,
        "features": feat,
        "note": "202612 尚未提供（见待验证事项 T6）；当前 2025-01..2026-11 连续无缺口。",
    }
    inv_path = OUT_DIR / "partition_inventory.json"
    inv_path.write_text(json.dumps(inv, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    print("2) 跨表关联勾稽...", flush=True)
    sections = split_sections(read_sql(
        "03_cross_table.sql",
        lake=f"read_parquet('{LAKE_SRC}', hive_partitioning=true)",
        feat=f"read_parquet('{FEAT_SRC}', hive_partitioning=true)",
        summary=f"read_parquet('{SUM_SRC}')",
    ))
    cross = {}
    for name, sql in sections.items():
        cols = [d[0] for d in con.execute(f"DESCRIBE {sql}").fetchall()]
        row = con.execute(sql).fetchone()
        cross[name] = dict(zip(cols, row))
        print(f"   {name}: {cross[name]}", flush=True)

    pk = cross["pk_reconcile"]
    rv = cross["row_value_consistency"]
    sr = cross["summary_reconcile"]
    assert pk["feat_only_orphan"] == 0, "L2 存在 L0 之外的孤儿主键"
    assert pk["pk_intersect"] == feat["total_rows"], "L0∩L2 与 L2 行数不符"
    assert rv["mismatch"] == 0, "行级字段存在不一致"
    assert sr["feat_groups"] == sr["summary_groups"], "汇总表分组数不符"
    assert sr["feat_total_orders"] == sr["summary_total_orders"], "汇总表订单量不符"
    assert sr["group_mismatch"] == 0, "汇总表分组指标存在偏差"

    cross["generated_at"] = datetime.now(timezone.utc).isoformat()
    cross["assertions"] = "ALL PASS"
    cross_path = OUT_DIR / "cross_table_check.json"
    cross_path.write_text(json.dumps(cross, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    print("W3-A 维护与跨表校验全部通过。输出：", inv_path, cross_path, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
