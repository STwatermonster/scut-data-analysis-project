"""指标层：按正式契约计算 M01–M16 指标与 ADS 宽表。

契约来源：docs/ingest_schema_decisions.xlsx「指标口径」sheet（框架沿用 PRD，口径以契约为准）
输入：data/lake/behavior/**/*.parquet（已清洗 L0）
可复用 SQL：sql/02_order_metrics.sql、sql/02_kpi_summary.sql
输出：
    * data/features/ads_order_feature.parquet  订单级特征宽表（PRD 4.1）
    * data/features/ads_kpi_summary.parquet    汇总指标表（PRD 4.2）
    * out/metrics_overview.csv                 M01–M16 全局指标一览
    * tmp/metrics_report.json                  运行与断言报告

用法：
    python src/02_metrics.py --sample            # 小样本验证（仅 2025-01），写 tmp/
    python src/02_metrics.py --full              # 全量，写 data/features/ 与 out/
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from schema import FEATURES_DIR, OUT_DIR, TMP_DIR  # noqa: E402

SQL_DIR = ROOT / "sql"
DEFAULT_SRC = "data/lake/behavior/**/*.parquet"
SAMPLE_MONTH = "2025-01"
OVERTIME_MINUTES = 40  # P5 履约超时总判据：拣货+配送 > 40
PICK_TARGET = 8        # P6 拣货归因达标线
DELIVERY_TARGET = 35   # P6 配送归因达标线


def read_sql(name: str, **params: str) -> str:
    text = (SQL_DIR / name).read_text(encoding="utf-8")
    for k, v in params.items():
        text = text.replace("{" + k + "}", v)
    return text


def build_view(con: duckdb.DuckDBPyConnection, src: str, where: str) -> None:
    con.execute(read_sql("02_order_metrics.sql", src=src, where=where))


def assert_order_level(con: duckdb.DuckDBPyConnection, sample: bool) -> dict:
    """订单级断言：主键唯一、渠道范围、无空距离、无负时长、标志自洽。"""
    chk = con.execute("""
        SELECT
            count(*) AS n,
            count(*) - count(DISTINCT "渠道订单号") AS dup_pk,
            sum(CASE WHEN "二级渠道" NOT IN ('美团闪购','WMDJ极速达') THEN 1 ELSE 0 END) AS bad_channel,
            sum(CASE WHEN "配送距离" IS NULL THEN 1 ELSE 0 END) AS null_dist,
            sum(CASE WHEN pick_min < 0 OR delivery_min < 0 THEN 1 ELSE 0 END) AS neg_duration,
            sum(CASE WHEN delivery_raw_min < 0 THEN 1 ELSE 0 END) AS raw_inverted,
            sum(CASE WHEN is_overtime = 1 AND overall_min <= 40 THEN 1 ELSE 0 END) AS bad_overtime,
            sum(CASE WHEN is_pick_lt8 + is_pick_unmet <> 1 THEN 1 ELSE 0 END) AS bad_pick_flag,
            sum(CASE WHEN is_delivery_lt35 + is_delivery_unmet <> 1 THEN 1 ELSE 0 END) AS bad_delivery_flag
        FROM v_order_metrics
    """).fetchone()
    keys = ("n", "dup_pk", "bad_channel", "null_dist", "neg_duration", "raw_inverted",
            "bad_overtime", "bad_pick_flag", "bad_delivery_flag")
    res = dict(zip(keys, chk))
    assert res["n"] > 0, "订单级结果为空"
    for k in ("dup_pk", "bad_channel", "null_dist", "neg_duration",
              "bad_overtime", "bad_pick_flag", "bad_delivery_flag"):
        assert res[k] == 0, f"订单级断言失败 {k}={res[k]}"
    # raw_inverted 为原始倒挂行数，Q11 保留原值、指标层截断归零，仅记录不判定失败
    if not sample:
        assert res["n"] == 8277020, f"分析集行数异常：{res['n']}（期望 8277020）"
    return res


def compute_overview(con: duckdb.DuckDBPyConnection) -> list[tuple[str, str, float]]:
    """M01–M16 全局指标一览（编号, 指标名, 值）。"""
    q = """
    WITH s AS (
        SELECT count(*) AS n,
            avg(effective_fulfill_min) AS eff_avg,
            quantile_cont(effective_fulfill_min, 0.5) AS eff_p50,
            quantile_cont(effective_fulfill_min, 0.9) AS eff_p90,
            quantile_cont(effective_fulfill_min, 0.95) AS eff_p95,
            avg(is_overtime) AS overtime_rate,
            avg(is_pick_unmet) AS pick_unmet_rate,
            avg(is_delivery_unmet) AS delivery_unmet_rate,
            avg(is_pick_lt8) AS pick_lt8_rate,
            avg(is_delivery_lt35) AS delivery_lt35_rate,
            avg(overtime_min) AS overtime_min_avg,
            avg("配送距离") AS dist_avg,
            quantile_cont("配送距离", 0.5) AS dist_p50,
            avg(is_3km) AS is_3km_ratio,
            avg(busy_load_index) AS busy_load_avg,
            max(hour_orders) AS busy_peak
        FROM v_order_metrics
    ),
    seg AS (
        SELECT avg(seg_order_dan) AS s1, avg(seg_dan_throw) AS s2,
               avg(seg_throw_accept) AS s3, avg(seg_accept_arrive) AS s4,
               avg(seg_arrive_pick) AS s5, avg(seg_pick_deliver) AS s6,
               avg(pick_min) AS pick_avg, avg(delivery_min) AS delivery_avg
        FROM v_order_metrics
    ),
    comb AS (
        SELECT sum(is_overtime) AS ot_orders FROM v_order_metrics
    )
    SELECT * FROM s, seg, comb
    """
    row = con.execute(q).fetchone()
    d = dict(zip([c[0] for c in con.description], row))
    return [
        ("M01", "订单总量", float(d["n"])),
        ("M02", "有效履约时长均值(分钟)", round(d["eff_avg"], 3)),
        ("M09/M10", "拣货<8达标率", round(d["pick_lt8_rate"], 4)),
        ("M10", "配送<35达标率", round(d["delivery_lt35_rate"], 4)),
        ("M11", "有效履约时长P50", round(d["eff_p50"], 2)),
        ("M11", "有效履约时长P90", round(d["eff_p90"], 2)),
        ("M11", "有效履约时长P95", round(d["eff_p95"], 2)),
        ("M06", "履约超时率(拣货+配送>40)", round(d["overtime_rate"], 4)),
        ("M07", "拣货未达标率(>=8,仅归因)", round(d["pick_unmet_rate"], 4)),
        ("M08", "配送未达标率(>=35,仅归因)", round(d["delivery_unmet_rate"], 4)),
        ("M12", "超时分钟均值", round(d["overtime_min_avg"], 3)),
        ("M13", "配送距离均值(米)", round(d["dist_avg"], 2)),
        ("M13", "配送距离P50(米)", round(d["dist_p50"], 2)),
        ("M13", "3km占比(<=3000米)", round(d["is_3km_ratio"], 4)),
        ("M14", "门店忙时负荷指数均值", round(d["busy_load_avg"], 3)),
        ("M14", "门店小时单量峰值", float(d["busy_peak"])),
        ("M03/M16", "平均分段耗时:下单→定案", round(d["s1"], 3)),
        ("M03/M16", "平均分段耗时:定案→抛单", round(d["s2"], 3)),
        ("M03/M16", "平均分段耗时:抛单→接单", round(d["s3"], 3)),
        ("M03/M16", "平均分段耗时:接单→到店", round(d["s4"], 3)),
        ("M03/M16", "平均分段耗时:到店→取货", round(d["s5"], 3)),
        ("M03/M16", "平均分段耗时:取货→妥投", round(d["s6"], 3)),
        ("M04", "拣货时长均值(分钟)", round(d["pick_avg"], 3)),
        ("M05", "配送时长均值(分钟)", round(d["delivery_avg"], 3)),
    ]


def assert_overview(rows: list[tuple[str, str, float]]) -> None:
    m = {(r[0], r[1]): r[2] for r in rows}
    pick_lt8 = m[("M09/M10", "拣货<8达标率")]
    pick_unmet = m[("M07", "拣货未达标率(>=8,仅归因)")]
    deliv_lt35 = m[("M10", "配送<35达标率")]
    deliv_unmet = m[("M08", "配送未达标率(>=35,仅归因)")]
    assert abs(pick_lt8 + pick_unmet - 1.0) < 1e-6, "拣货达标/未达标率不互补"
    assert abs(deliv_lt35 + deliv_unmet - 1.0) < 1e-6, "配送达标/未达标率不互补"
    assert 0 <= m[("M06", "履约超时率(拣货+配送>40)")] <= 1
    assert m[("M11", "有效履约时长P50")] <= m[("M11", "有效履约时长P90")] <= m[("M11", "有效履约时长P95")]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="按契约计算 M01–M16 指标与 ADS 宽表")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--sample", action="store_true", help="小样本验证（仅 2025-01），写 tmp/")
    mode.add_argument("--full", action="store_true", help="全量运行，写 data/features/ 与 out/")
    parser.add_argument("--src", type=str, default=DEFAULT_SRC, help="L0 parquet 源路径 glob")
    parser.add_argument("--report", type=Path, default=None, help="报告 JSON 路径")
    args = parser.parse_args(argv)

    sample = args.sample
    where = f"AND month = '{SAMPLE_MONTH}'" if sample else ""
    out_root = TMP_DIR / "metrics_sample" if sample else FEATURES_DIR
    out_root.mkdir(parents=True, exist_ok=True)
    overview_path = (TMP_DIR / "metrics_sample_overview.csv") if sample else (OUT_DIR / "metrics_overview.csv")
    overview_path.parent.mkdir(parents=True, exist_ok=True)
    report_path = args.report or (TMP_DIR / "metrics_sample_report.json" if sample else TMP_DIR / "metrics_report.json")

    con = duckdb.connect()
    con.execute("SET threads TO 4")
    con.execute("SET memory_limit='6GB'")
    t0 = time.perf_counter()
    print(f"[{'sample' if sample else 'full'}] 建订单级视图：{args.src} {where}", flush=True)
    build_view(con, args.src, where)

    chk = assert_order_level(con, sample)
    print(f"  订单级断言通过：{chk}", flush=True)

    overview = compute_overview(con)
    assert_overview(overview)
    print(f"  全局指标断言通过，M01–M16 共 {len(overview)} 项", flush=True)

    # 写订单级宽表与汇总表（仅全量写正式目录；sample 写 tmp 便于验证）
    summary_file = out_root / "ads_kpi_summary.parquet"
    if sample:
        feature_file = out_root / "ads_order_feature.parquet"
        con.execute(f"COPY (SELECT * FROM v_order_metrics) TO '{feature_file.as_posix()}' "
                    "(FORMAT PARQUET, COMPRESSION ZSTD)")
        feature_src = f"read_parquet('{feature_file.as_posix()}')"
    else:
        feature_file = out_root / "ads_order_feature"  # 分区根目录，DuckDB 按 month 建子目录
        con.execute(f"COPY (SELECT * FROM v_order_metrics) TO '{feature_file.as_posix()}' "
                    "(FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (month))")
        feature_src = f"read_parquet('{feature_file.as_posix()}/**/*.parquet', hive_partitioning=true)"
    # 汇总视图切到写出的宽表，确保与落盘数据一致
    con.execute("CREATE OR REPLACE VIEW v_order_metrics AS SELECT * FROM " + feature_src)
    summary_sql = read_sql("02_kpi_summary.sql")
    con.execute(f"COPY ({summary_sql}) TO '{summary_file.as_posix()}' "
                "(FORMAT PARQUET, COMPRESSION ZSTD)")

    # 写全局指标一览 CSV
    import csv
    with overview_path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["指标编号", "指标名称", "值"])
        w.writerows(overview)

    elapsed = round(time.perf_counter() - t0, 2)
    report = {
        "mode": "sample" if sample else "full",
        "src": args.src,
        "where": where,
        "contract": "docs/ingest_schema_decisions.xlsx#指标口径",
        "thresholds": {"overtime_minutes": OVERTIME_MINUTES, "pick_target": PICK_TARGET, "delivery_target": DELIVERY_TARGET},
        "order_level_check": chk,
        "overview": overview,
        "outputs": [str(feature_file), str(summary_file), str(overview_path)],
        "elapsed_sec": elapsed,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"  完成，耗时 {elapsed} 秒；报告：{report_path}", flush=True)
    for r in overview:
        print(f"    {r[0]:8s} {r[1]:28s} {r[2]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
