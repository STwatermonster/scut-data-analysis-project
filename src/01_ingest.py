"""正式数据接入：data/raw/*.xlsx -> Parquet 分区数据。

契约来源：src/schema.py（W1 已确认，见 docs/ingest_schema_decisions.xlsx）

要点：
    * 按**表头名对齐**字段，支持模板 A/B/C（列顺序不同、模板 C 多出大区/小区）。
    * 字段类型按 schema.FIELD_TYPES 固定，不再按文件各自推断。
    * 只接入「明细」sheet；抛单时间按 Excel 基准 1899-12-30 把序列号转为 datetime。
    * 主键 = 渠道订单号：空值告警并拒收该行；逐文件记录重复行数。
    * 按文件名月份分区 month=YYYY-MM，并记录数据日期跨月的行数。
    * 逐文件写入后统一执行三点清洗（apply_post_clean，Q15/规则 17-19）：
      美团闪购 + WMDJ 系空距离回填 0、按主键全局去重、剔除仍为空的距离缺失。
    * 默认试运行（tmp/lake_sample），--full 才写 data/lake/behavior；只读 data/raw。
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import shutil
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    import pandas as pd
except ImportError as exc:  # pragma: no cover - 环境问题给出中文提示
    raise SystemExit("缺少 pandas，请先安装依赖：python -m pip install -r requirements.txt") from exc

_SRC_DIR = Path(__file__).resolve().parent
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from probe_raw import (  # noqa: E402
    guess_header_row,
    human_size,
    is_blank,
    read_xlsx_structure,
    sniff_file,
)
from schema import (  # noqa: E402
    DEDUPLICATE,
    DISTANCE_FILL_ZERO_CHANNELS,
    DROP_NULL_DISTANCE,
    EXCEL_EPOCH,
    FIELD_ORDER,
    FIELD_TYPES,
    LAKE_DIR,
    PARTITION_KEY,
    PRIMARY_KEY,
    RAW_DIR,
    SHEET_WHITELIST,
    SOURCE_COLUMNS,
    TMP_DIR,
)

LOGGER = logging.getLogger("ingest")

DEFAULT_SAMPLE_ROWS = 1000
DEFAULT_HEADER_CANDIDATES = 5
SAMPLE_OUT_DIR = TMP_DIR / "lake_sample"
PARQUET_COMPRESSION = "zstd"
OPTIONAL_FIELDS = ("大区", "小区")       # 模板 A/B 无此列，补 NULL
BASE_FIELDS = tuple(f for f in FIELD_ORDER if f not in OPTIONAL_FIELDS)
MONTH_FIELDS = ("日期", "下单时间")

MONTH_RE = re.compile(r"(20\d{2})(0[1-9]|1[0-2])")
UNSAFE_PATH_RE = re.compile(r'[\\/:*?"<>|\s]+')


@dataclass
class RunContext:
    args: argparse.Namespace
    run_id: str
    run_ts: str
    out_dir: Path
    outputs: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# 日志与工具
# ---------------------------------------------------------------------------
def setup_logging(level: str, log_file: Path | None) -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%H:%M:%S",
        handlers=handlers,
        force=True,
    )


def sanitize(text: str) -> str:
    cleaned = UNSAFE_PATH_RE.sub("_", str(text)).strip("_")
    return cleaned[:60] if cleaned else "unnamed"


def month_from_filename(path: Path) -> str:
    match = MONTH_RE.search(path.stem)
    if not match:
        raise ValueError(f"文件名无法解析出 YYYYMM：{path.name}")
    return f"{match.group(1)}-{match.group(2)}"


def ensure_safe_out_dir(out_dir: Path, raw_dir: Path) -> None:
    out = out_dir.resolve()
    raw = raw_dir.resolve()
    if out == raw or raw in out.parents:
        raise ValueError(f"输出目录不能位于原始数据目录内：{out}")


# ---------------------------------------------------------------------------
# 文件选择
# ---------------------------------------------------------------------------
def resolve_files(raw_dir: Path, file_arg: str | None, full: bool, limit_files: int | None) -> list[Path]:
    if not raw_dir.is_dir():
        LOGGER.error("原始数据目录不存在：%s", raw_dir)
        return []
    all_files = sorted((p for p in raw_dir.rglob("*") if p.is_file()), key=lambda p: str(p))
    candidates = [p for p in all_files if p.suffix.lower() == ".xlsx"]
    LOGGER.info("扫描 %s：xlsx %d 个，其他文件 %d 个（跳过）",
                raw_dir, len(candidates), len(all_files) - len(candidates))

    if file_arg:
        direct = Path(file_arg)
        selected = [direct.resolve()] if direct.is_file() else [p for p in candidates if file_arg in p.name]
        if not selected:
            LOGGER.error("未找到名称包含 %r 的 xlsx 文件", file_arg)
            return []
    else:
        selected = candidates if full else candidates[:1]
    if limit_files is not None:
        selected = selected[:limit_files]
    LOGGER.info("本次待处理文件 %d 个：%s", len(selected), [p.name for p in selected])
    return selected


# ---------------------------------------------------------------------------
# 类型归一（按 schema.FIELD_TYPES 固定）
# ---------------------------------------------------------------------------
def to_string(series: pd.Series) -> pd.Series:
    text = series.astype("string").str.strip()
    return text.mask(text == "", pd.NA)


def to_int64(series: pd.Series, field: str) -> pd.Series:
    numeric = pd.to_numeric(series, errors="coerce")
    valid = numeric.dropna()
    if not valid.empty and not bool((valid % 1 == 0).all()):
        raise ValueError(f"字段 {field} 含非整数值，无法转 Int64")
    if int(numeric.notna().sum()) < int(series.notna().sum()):
        raise ValueError(f"字段 {field} 含无法解析为数值的内容")
    return numeric.astype("Int64")


def to_float64(series: pd.Series, field: str) -> pd.Series:
    numeric = pd.to_numeric(series, errors="coerce")
    if int(numeric.notna().sum()) < int(series.notna().sum()):
        raise ValueError(f"字段 {field} 含无法解析为数值的内容")
    return numeric.astype("Float64")


def to_datetime(series: pd.Series, field: str) -> pd.Series:
    def as_us(values: pd.Series) -> pd.Series:
        # 统一时间精度，避免不同分区出现 timestamp[ns] / timestamp[us] 混合
        return values.astype("datetime64[us]")

    if pd.api.types.is_datetime64_any_dtype(series):
        return as_us(series)

    # 数值列、或 object 列里实际全是数值（Excel 序列号）的情况
    try:
        numeric = pd.to_numeric(series, errors="coerce")
    except (TypeError, ValueError):
        numeric = None
    if numeric is not None and int(numeric.notna().sum()) == int(series.notna().sum()):
        if field != "抛单时间":
            raise ValueError(f"日期字段 {field} 出现数值类型")
        # 已由全列扫描确认：float 均为 Excel 日期序列号，范围 45658–45778
        converted = EXCEL_EPOCH + pd.to_timedelta(numeric.astype("float64"), unit="D")
        return as_us(converted.dt.round("1s"))

    text = to_string(series)
    converted = pd.to_datetime(text, errors="coerce")
    if int(converted.notna().sum()) < int(text.notna().sum()):
        raise ValueError(f"日期字段 {field} 含无法解析的时间文本")
    return as_us(converted)


def to_boolean(series: pd.Series, field: str, unmapped: dict[str, int]) -> pd.Series:
    text = to_string(series)
    valid = text.dropna()
    unexpected = valid[~valid.isin(["是", "否"])]
    if not unexpected.empty:
        # 契约 J 列：未判定不视为"否"，按 NULL 处理
        unmapped[field] = int(unexpected.size)
        LOGGER.warning("  字段 %s 有 %d 行非 是/否 取值，按 NULL 处理：%s",
                       field, unexpected.size, unexpected.value_counts().head(5).to_dict())
    return text.map({"是": True, "否": False}).astype("boolean")


def convert_series(series: pd.Series, field: str, unmapped: dict[str, int]) -> pd.Series:
    target = FIELD_TYPES[field]
    if target == "string":
        return to_string(series)
    if target == "Int64":
        return to_int64(series, field)
    if target == "Float64":
        return to_float64(series, field)
    if target == "datetime":
        return to_datetime(series, field)
    if target == "boolean":
        return to_boolean(series, field, unmapped)
    raise ValueError(f"未知目标类型：{target}")


# ---------------------------------------------------------------------------
# 表头对齐与模板识别
# ---------------------------------------------------------------------------
def normalize_header(values: list[Any]) -> list[str]:
    return ["" if value is None or is_blank(value) else str(value).strip() for value in values]


def identify_template(header: list[str]) -> str:
    if all(name in header for name in OPTIONAL_FIELDS):
        return "C"
    if tuple(header) == BASE_FIELDS:
        return "A"
    if set(header) == set(BASE_FIELDS):
        return "B"
    return "unknown"


def validate_header(header: list[str]) -> None:
    unknown = [name for name in header if name and name not in FIELD_ORDER]
    missing = [name for name in BASE_FIELDS if name not in header]
    duplicates = [name for name in set(header) if header.count(name) > 1]
    problems = []
    if unknown:
        problems.append(f"未知列：{unknown}")
    if missing:
        problems.append(f"缺少列：{missing}")
    if duplicates:
        problems.append(f"重复列：{duplicates}")
    if problems:
        raise ValueError("；".join(problems))


def out_of_month_count(series: pd.Series, expected_month: str) -> int:
    if not pd.api.types.is_datetime64_any_dtype(series):
        return 0
    months = series.dt.strftime("%Y-%m")
    return int((months.notna() & (months != expected_month)).sum())


# ---------------------------------------------------------------------------
# 分区与写入
# ---------------------------------------------------------------------------
def write_parquet(df: pd.DataFrame, out_dir: Path, month: str, stem: str, dry_run: bool) -> Path:
    part_dir = out_dir / f"month={month}"
    target = part_dir / f"{stem}.parquet"
    if dry_run:
        return target
    part_dir.mkdir(parents=True, exist_ok=True)
    tmp_target = part_dir / f"{stem}.parquet.tmp"
    df.to_parquet(tmp_target, engine="pyarrow", compression=PARQUET_COMPRESSION, index=False)
    os.replace(tmp_target, target)
    return target


# ---------------------------------------------------------------------------
# 逐文件写入后的三点清洗（Q15 / 规则 17-19，2026-12-27 确认）
#   1) 美团闪购 + WMDJ 系空距离回填 0
#   2) 按主键全局去重（跨文件，稳定保首）
#   3) 剔除回填后仍为空的距离缺失订单
# ---------------------------------------------------------------------------
def apply_post_clean(out_dir: Path) -> dict[str, int]:
    """对 out_dir 下全部 parquet 执行三点清洗并原地替换，返回统计。"""
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover
        raise SystemExit("缺少 duckdb，无法执行清洗后处理：python -m pip install -r requirements.txt") from exc

    src = f"read_parquet('{out_dir.as_posix()}/**/*.parquet', hive_partitioning=true)"
    channels = ", ".join(f"'{c}'" for c in DISTANCE_FILL_ZERO_CHANNELS)
    con = duckdb.connect()
    con.execute("SET threads TO 4")
    con.execute("SET memory_limit='6GB'")

    raw_cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()]
    cols = [c for c in raw_cols if c != PARTITION_KEY]
    select_clean = ", ".join(
        '"_dist_filled" AS "配送距离"' if c == "配送距离" else f'"{c}"'
        for c in cols
    )
    out_cols = ", ".join(f'"{c}"' for c in cols)

    orig_n = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    fill_n = con.execute(
        f"SELECT sum(CASE WHEN \"二级渠道\" IN ({channels}) AND \"配送距离\" IS NULL THEN 1 ELSE 0 END) "
        f"FROM {src}"
    ).fetchone()[0] or 0
    dup_n = con.execute(f"SELECT count(*) - count(DISTINCT \"{PRIMARY_KEY}\") FROM {src}").fetchone()[0]

    cte = f"""
    WITH filled AS (
        SELECT *, {PARTITION_KEY} AS _part_month,
            CASE WHEN "二级渠道" IN ({channels}) AND "配送距离" IS NULL
                 THEN 0.0 ELSE "配送距离" END AS "_dist_filled"
        FROM {src}
    ),
    ranked AS (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY "{PRIMARY_KEY}"
            ORDER BY _part_month, "_source_file", "_source_row"
        ) AS "_rn"
        FROM filled
    )
    SELECT {select_clean}, _part_month
    FROM ranked
    WHERE _rn = 1 {'AND "_dist_filled" IS NOT NULL' if DROP_NULL_DISTANCE else ''}
    """
    con.execute(f"CREATE OR REPLACE TEMP TABLE _cleaned AS {cte}")
    final_n = con.execute("SELECT count(*) FROM _cleaned").fetchone()[0]
    stage = out_dir.parent / f".{out_dir.name}__clean_stage"
    backup = out_dir.parent / f".{out_dir.name}__pre_clean"
    if stage.exists():
        shutil.rmtree(stage)
    stage.mkdir(parents=True)
    try:
        months = [r[0] for r in con.execute(
            "SELECT DISTINCT _part_month FROM _cleaned ORDER BY _part_month"
        ).fetchall()]
        for month in months:
            stem = f"副本{month.replace('-', '')}__明细.parquet"
            part_dir = stage / f"month={month}"
            part_dir.mkdir(parents=True, exist_ok=True)
            target = part_dir / stem
            con.execute(
                f"COPY (SELECT {out_cols} FROM _cleaned WHERE _part_month = '{month}') "
                f"TO '{target.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
        # 写出结果校验
        stage_src = f"read_parquet('{stage.as_posix()}/**/*.parquet', hive_partitioning=true)"
        check = con.execute(f"""
            SELECT count(*),
                   sum(CASE WHEN "配送距离" IS NULL THEN 1 ELSE 0 END),
                   count(*) - count(DISTINCT "{PRIMARY_KEY}")
            FROM {stage_src}
        """).fetchone()
        if check[0] != final_n or (DROP_NULL_DISTANCE and check[1] != 0) or (DEDUPLICATE and check[2] != 0):
            raise RuntimeError(f"清洗后校验失败：{check}")
        # 原子替换：先备份原目录，再把 stage 提升为 out_dir
        if backup.exists():
            shutil.rmtree(backup)
        os.rename(out_dir, backup)
        try:
            os.rename(stage, out_dir)
        except Exception:
            os.rename(backup, out_dir)
            raise
    finally:
        con.close()
        if stage.exists():
            shutil.rmtree(stage)

    LOGGER.info("  三点清洗完成：回填0 %d 行、主键重复 %d 行、清洗前 %d → 清洗后 %d 行（删除 %d 行）",
                fill_n, dup_n, orig_n, final_n, orig_n - final_n)
    return {
        "before": orig_n,
        "after": final_n,
        "removed": orig_n - final_n,
        "distance_filled_zero": fill_n,
        "duplicate_pk_rows_global": dup_n,
    }


# ---------------------------------------------------------------------------
# 单个 sheet 接入
# ---------------------------------------------------------------------------
def ingest_sheet(xls: pd.ExcelFile, sheet_name: str, path: Path, ctx: RunContext, month: str) -> dict[str, Any]:
    started = time.perf_counter()
    entry: dict[str, Any] = {
        "sheet": sheet_name,
        "status": "success",
        "template": None,
        "rows_read": 0,
        "rows_written": 0,
        "rows_dropped_empty": 0,
        "pk_rejected": 0,
        "duplicate_pk_rows": 0,
        "boolean_unmapped": {},
        "out_of_month": {name: 0 for name in MONTH_FIELDS},
        "columns": 0,
        "header_detected": False,
        "header_row": None,
        "header": [],
        "outputs": [],
        "elapsed_sec": 0.0,
        "error": None,
    }
    try:
        _ingest_sheet_impl(xls, sheet_name, path, ctx, month, entry)
    except Exception as exc:  # noqa: BLE001 - 单 sheet 失败不影响其他 sheet
        LOGGER.exception("  sheet %s 处理失败", sheet_name)
        entry["status"] = "failed"
        entry["error"] = f"{type(exc).__name__}: {exc}"
    entry["elapsed_sec"] = round(time.perf_counter() - started, 3)
    return entry


def _ingest_sheet_impl(
    xls: pd.ExcelFile, sheet_name: str, path: Path, ctx: RunContext, month: str, entry: dict[str, Any]
) -> None:
    args = ctx.args
    nrows = None if args.full else args.sample_rows
    raw = pd.read_excel(xls, sheet_name=sheet_name, header=None, nrows=nrows)
    entry["rows_read"] = int(len(raw))

    guess = guess_header_row(raw.head(args.header_candidates))
    entry["header_detected"] = bool(guess.has_header)
    entry["header_row"] = int(guess.index) if guess.has_header else None
    if not guess.has_header:
        raise ValueError("未识别到表头，无法按表头名对齐；请检查数据")
    if raw.empty:
        raise ValueError("文件没有可读取的表头行")

    header = normalize_header(raw.iloc[guess.index].tolist())
    entry["header"] = header
    entry["template"] = identify_template(header)
    validate_header(header)
    LOGGER.info("  表头行=%d，模板=%s，列数=%d", guess.index + 1, entry["template"], len(header))

    data = raw.iloc[guess.index + 1:].reset_index(drop=True)
    if data.empty:
        entry["status"] = "empty"
        LOGGER.warning("  sheet %s 没有数据行，跳过写入", sheet_name)
        return

    positions = {name: i for i, name in enumerate(header) if name}
    converted: dict[str, pd.Series] = {}
    for field in FIELD_ORDER:
        if field in positions and positions[field] < data.shape[1]:
            series = data.iloc[:, positions[field]]
        else:
            series = pd.Series([pd.NA] * len(data), dtype="string")
        converted[field] = convert_series(series, field, entry["boolean_unmapped"])

    frame = pd.DataFrame(converted, columns=list(FIELD_ORDER))
    entry["columns"] = int(frame.shape[1])

    keep_mask = frame.notna().any(axis=1)
    entry["rows_dropped_empty"] = int((~keep_mask).sum())
    frame = frame.loc[keep_mask].reset_index(drop=True)
    source_rows = data.index.to_numpy()[keep_mask.to_numpy()] + 2  # Excel 行号从 1 开始
    if entry["rows_dropped_empty"]:
        LOGGER.info("  丢弃全空行 %d 行", entry["rows_dropped_empty"])

    pk_null = frame[PRIMARY_KEY].isna()
    entry["pk_rejected"] = int(pk_null.sum())
    if entry["pk_rejected"]:
        LOGGER.warning("  主键 %s 空值 %d 行，按契约拒收", PRIMARY_KEY, entry["pk_rejected"])
        frame = frame.loc[~pk_null].reset_index(drop=True)
        source_rows = source_rows[~pk_null.to_numpy()]

    if frame.empty:
        entry["status"] = "empty"
        LOGGER.warning("  sheet %s 清洗后无有效数据行", sheet_name)
        return

    entry["duplicate_pk_rows"] = int(frame.duplicated(subset=[PRIMARY_KEY], keep="first").sum())
    if entry["duplicate_pk_rows"]:
        LOGGER.info("  主键重复行 %d 行（按契约不去重，仅记录）", entry["duplicate_pk_rows"])

    for name in MONTH_FIELDS:
        entry["out_of_month"][name] = out_of_month_count(frame[name], month)
        if entry["out_of_month"][name]:
            LOGGER.info("  %s 跨月行 %d 行（仍按文件名月份 %s 分区）",
                        name, entry["out_of_month"][name], month)

    frame[SOURCE_COLUMNS[0]] = pd.Series([path.name] * len(frame), dtype="string")
    frame[SOURCE_COLUMNS[1]] = pd.Series([sheet_name] * len(frame), dtype="string")
    frame[SOURCE_COLUMNS[2]] = pd.array(source_rows, dtype="Int64")
    frame[SOURCE_COLUMNS[3]] = pd.Series([ctx.run_ts] * len(frame), dtype="string")

    stem = f"{sanitize(path.stem)}__{sanitize(sheet_name)}"
    target = write_parquet(frame, ctx.out_dir, month, stem, args.dry_run)
    entry["outputs"].append(str(target))
    entry["rows_written"] = int(len(frame))
    ctx.outputs.append(str(target))
    LOGGER.info("  %s %s（%d 行）", "将写入" if args.dry_run else "已写入",
                target.relative_to(ctx.out_dir.parent) if target.is_relative_to(ctx.out_dir.parent) else target,
                len(frame))


# ---------------------------------------------------------------------------
# 单个文件
# ---------------------------------------------------------------------------
def ingest_file(path: Path, ctx: RunContext) -> dict[str, Any]:
    started = time.perf_counter()
    entry: dict[str, Any] = {
        "file": path.name,
        "path": str(path),
        "size": human_size(path.stat().st_size),
        "status": "success",
        "month": None,
        "rows_read": 0,
        "rows_written": 0,
        "elapsed_sec": 0.0,
        "error": None,
        "sheets": [],
    }
    LOGGER.info("=" * 78)
    LOGGER.info("处理文件：%s（%s）", path.name, entry["size"])

    try:
        sniff = sniff_file(path)
        if "xlsx" not in sniff["kind"]:
            raise ValueError(f"格式未确认，跳过：{sniff['kind']}")
        entry["month"] = month_from_filename(path)

        structure = read_xlsx_structure(path, skip_merges=True)
        states = {s["name"]: s["state"] for s in structure}
        xls = pd.ExcelFile(path, engine="openpyxl")
        with xls:
            available = list(xls.sheet_names)
            sheets = [name for name in available if name in SHEET_WHITELIST]
            skipped = [name for name in available if name not in SHEET_WHITELIST]
            if skipped:
                LOGGER.info("  按契约跳过非白名单 sheet：%s", skipped)
            if not sheets:
                raise ValueError(f"没有白名单内的 sheet（期望 {list(SHEET_WHITELIST)}，实际 {available}）")
            LOGGER.info("  待接入 sheet：%s", sheets)

            for sheet_name in sheets:
                if states.get(sheet_name, "visible") != "visible":
                    LOGGER.warning("  sheet %s 是隐藏状态，仍按白名单接入", sheet_name)
                sheet_entry = ingest_sheet(xls, sheet_name, path, ctx, entry["month"])
                entry["sheets"].append(sheet_entry)
                entry["rows_read"] += int(sheet_entry.get("rows_read", 0))
                entry["rows_written"] += int(sheet_entry.get("rows_written", 0))

        statuses = {s["status"] for s in entry["sheets"]}
        if "failed" in statuses:
            entry["status"] = "failed"
            entry["error"] = "部分 sheet 失败：" + "; ".join(
                f"{s['sheet']}: {s['error']}" for s in entry["sheets"] if s["status"] == "failed"
            )
        elif not entry["sheets"]:
            entry["status"] = "empty"
    except Exception as exc:  # noqa: BLE001
        LOGGER.exception("文件处理失败：%s", path.name)
        entry["status"] = "failed"
        entry["error"] = f"{type(exc).__name__}: {exc}"

    entry["elapsed_sec"] = round(time.perf_counter() - started, 3)
    LOGGER.info("文件 %s：%s，读取 %d 行，写入 %d 行，耗时 %.1f 秒",
                path.name, entry["status"], entry["rows_read"], entry["rows_written"], entry["elapsed_sec"])
    return entry


# ---------------------------------------------------------------------------
# 报告
# ---------------------------------------------------------------------------
def write_report(
    ctx: RunContext,
    files: list[dict[str, Any]],
    started_at: datetime,
    elapsed: float,
    post_clean: dict[str, int] | None = None,
) -> Path:
    success = [f["file"] for f in files if f["status"] == "success"]
    failed = [{"file": f["file"], "error": f["error"]} for f in files if f["status"] == "failed"]
    report = {
        "run": {
            "run_id": ctx.run_id,
            "mode": "full" if ctx.args.full else "trial",
            "started_at": started_at.isoformat(),
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "elapsed_sec": round(elapsed, 3),
            "raw_dir": str(ctx.args.raw_dir),
            "out_dir": str(ctx.out_dir),
            "sample_rows": None if ctx.args.full else ctx.args.sample_rows,
            "dry_run": bool(ctx.args.dry_run),
            "contract": "src/schema.py",
            "partition_by": "file-month",
        },
        "summary": {
            "files_total": len(files),
            "files_success": len(success),
            "files_failed": len(failed),
            "rows_read": sum(f["rows_read"] for f in files),
            "rows_written": sum(f["rows_written"] for f in files),
            "pk_rejected": sum(s.get("pk_rejected", 0) for f in files for s in f["sheets"]),
            "duplicate_pk_rows": sum(s.get("duplicate_pk_rows", 0) for f in files for s in f["sheets"]),
            "boolean_unmapped": {
                field: sum(s.get("boolean_unmapped", {}).get(field, 0) for f in files for s in f["sheets"])
                for field, target in FIELD_TYPES.items() if target == "boolean"
            },
            "out_of_month": {
                name: sum(s.get("out_of_month", {}).get(name, 0) for f in files for s in f["sheets"])
                for name in MONTH_FIELDS
            },
            "templates": {
                t: sum(1 for f in files for s in f["sheets"] if s.get("template") == t)
                for t in ("A", "B", "C")
            },
            "outputs": len(ctx.outputs),
        },
        "post_clean": post_clean,
        "success_files": success,
        "failed_files": failed,
        "files": files,
    }
    ctx.args.report.parent.mkdir(parents=True, exist_ok=True)
    ctx.args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return ctx.args.report


# ---------------------------------------------------------------------------
# CLI / main
# ---------------------------------------------------------------------------
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="按正式契约把 data/raw 下的 xlsx 接入为 Parquet 分区数据")
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR, help="原始数据目录，默认 data/raw")
    parser.add_argument("--out-dir", type=Path, default=None,
                        help="输出根目录；默认全量写 data/lake/behavior，试运行写 tmp/lake_sample")
    parser.add_argument("--file", type=str, default=None, help="只处理名称包含该字符串的文件")
    parser.add_argument("--full", action="store_true", help="全量开关：处理全部文件、全部行")
    parser.add_argument("--sample-rows", type=int, default=DEFAULT_SAMPLE_ROWS,
                        help=f"试运行时每个 sheet 读取的行数，默认 {DEFAULT_SAMPLE_ROWS}")
    parser.add_argument("--limit-files", type=int, default=None, help="最多处理前 N 个文件")
    parser.add_argument("--header-candidates", type=int, default=DEFAULT_HEADER_CANDIDATES,
                        help="参与表头判断的前几行数量")
    parser.add_argument("--dry-run", action="store_true", help="只读取与校验，不写盘")
    parser.add_argument("--post-clean-only", action="store_true",
                        help="跳过逐文件接入，仅对 --out-dir（默认 data/lake/behavior）执行三点清洗")
    parser.add_argument("--report", type=Path, default=None, help="运行报告 JSON 路径，默认写 tmp/")
    parser.add_argument("--log-level", type=str, default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--log-file", type=Path, default=None, help="可选：日志追加写入该文件")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    setup_logging(args.log_level, args.log_file)

    started_at = datetime.now(timezone.utc)
    run_id = started_at.strftime("%Y%m%d_%H%M%S")
    if args.report is None:
        args.report = TMP_DIR / f"ingest_report_{run_id}.json"

    out_dir = args.out_dir or (LAKE_DIR if args.full or args.post_clean_only else SAMPLE_OUT_DIR)
    LOGGER.info("只读接入（契约：src/schema.py；字段 %d 个）", len(FIELD_ORDER))
    LOGGER.info("%s：输出目录 %s%s",
                "仅清洗模式" if args.post_clean_only else ("全量模式" if args.full else "试运行模式"),
                out_dir, "（dry-run，不写盘）" if args.dry_run else "")

    try:
        ensure_safe_out_dir(out_dir, args.raw_dir)
    except ValueError:
        LOGGER.exception("输出目录校验失败")
        return 2

    post_clean_stats: dict[str, int] | None = None
    if args.post_clean_only:
        if args.dry_run:
            LOGGER.error("仅清洗模式不支持 --dry-run")
            return 2
        if not out_dir.is_dir():
            LOGGER.error("输出目录不存在：%s", out_dir)
            return 1
        started = time.perf_counter()
        post_clean_stats = apply_post_clean(out_dir)
        elapsed = time.perf_counter() - started
        ctx = RunContext(args=args, run_id=run_id, run_ts=started_at.isoformat(), out_dir=out_dir)
        report_path = write_report(ctx, [], started_at, elapsed, post_clean_stats)
        LOGGER.info("仅清洗完成，报告：%s", report_path)
        return 0

    files = resolve_files(args.raw_dir, args.file, args.full, args.limit_files)
    if not files:
        LOGGER.error("没有可处理的文件")
        return 1

    ctx = RunContext(args=args, run_id=run_id, run_ts=started_at.isoformat(), out_dir=out_dir)
    started = time.perf_counter()
    results: list[dict[str, Any]] = []
    try:
        for path in files:
            results.append(ingest_file(path, ctx))
    except KeyboardInterrupt:
        LOGGER.warning("用户中断，已停止；已处理结果仍会写入报告")
    # 全量接入且无失败时执行三点清洗（逐文件写入 → 全局清洗 → 原子替换）
    failed_files = [f["file"] for f in results if f["status"] == "failed"]
    if args.full and not args.dry_run and not failed_files and (DEDUPLICATE or DROP_NULL_DISTANCE):
        post_clean_stats = apply_post_clean(out_dir)
    elapsed = time.perf_counter() - started

    report_path = write_report(ctx, results, started_at, elapsed, post_clean_stats)
    success = [f["file"] for f in results if f["status"] == "success"]
    failed = [f for f in results if f["status"] == "failed"]
    LOGGER.info("=" * 78)
    LOGGER.info("接入完成：成功 %d 个，失败 %d 个，读取 %d 行，写入 %d 行，耗时 %.1f 秒",
                len(success), len(failed),
                sum(f["rows_read"] for f in results), sum(f["rows_written"] for f in results), elapsed)
    for item in success:
        LOGGER.info("成功：%s", item)
    for item in failed:
        LOGGER.error("失败：%s → %s", item["file"], item["error"])
    LOGGER.info("运行报告：%s", report_path)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
