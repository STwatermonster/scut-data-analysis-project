"""Shared schema contract for the ingest pipeline (W1, confirmed 2026-12-22)."""

from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
LAKE_DIR = ROOT / "data" / "lake" / "behavior"
FEATURES_DIR = ROOT / "data" / "features"
OUT_DIR = ROOT / "out"
TMP_DIR = ROOT / "tmp"

# ---------------------------------------------------------------------------
# 数据接入契约（W1 已确认；来源：docs/ingest_schema_decisions.xlsx）
#
# 已确认的口径：
#   * 字段名直接用中文表头；按表头名对齐（模板 A/B/C 列顺序不同）。
#   * 主键 = 渠道订单号；订单号保留为普通属性，不参与去重/关联。
#   * 主键为空则告警并拒收该行。
#   * 大区 / 小区并入统一 schema，模板 A/B 文件补 NULL。
#   * 只接入「明细」sheet，其余 sheet（如 Sheet1）一律不接入。
#   * 分区按文件名月份：month=YYYY-MM。
#   * 仅空串 / 纯空白视为缺失，无其他业务空值 token；度量列不补 0。
#   * 抛单时间按 Excel 基准 1899-12-30 把 float 序列号转为 datetime。
#   * 2026-12-27 确认的三点清洗（Q15 / 规则 17-19）：
#       1) 美团闪购 + WMDJ 系空距离回填 0（自提、收发地重合）；
#       2) 按主键 渠道订单号 全局去重（跨文件，按 month/_source_file/_source_row 稳定保首）；
#       3) 剔除回填后仍为空的距离缺失订单。
#     三点在逐文件接入后统一执行（见 01_ingest.py 的 apply_post_clean）。
# ---------------------------------------------------------------------------
CONTRACT_SOURCE = ROOT / "docs" / "ingest_schema_decisions.xlsx"

SHEET_WHITELIST: tuple[str, ...] = ("明细",)
PRIMARY_KEY = "渠道订单号"
PARTITION_BY = "file-month"
PARTITION_KEY = "month"
DEDUPLICATE = True  # 2026-12-27：按主键全局去重（后处理阶段执行）
NULL_TOKENS: tuple[str, ...] = ()  # 仅空串 / 纯空白按缺失处理
EXCEL_EPOCH = datetime(1899, 12, 30)  # 抛单时间 float 序列号基准

# 空距离回填 0 的渠道（美团闪购 + WMDJ 系：收发地重合/到店自提，Q15 / 规则 18）
DISTANCE_FILL_ZERO_CHANNELS: tuple[str, ...] = (
    "美团闪购", "WMDJ极速达", "WMDJ准时达", "WMDJ全城配",
)
# 回填后仍为空的距离缺失订单是否剔除（规则 17/18）
DROP_NULL_DISTANCE = True

# 统一字段顺序：25 个基础字段 + 大区 / 小区（模板 C 独有）
FIELD_ORDER: tuple[str, ...] = (
    "渠道订单号", "一级渠道", "二级渠道", "订单类型", "当前状态",
    "履约超时", "拣货超时", "配送超时",
    "履约时长", "拣货时长", "配送时长", "配送距离",
    "订单号", "日期", "大区", "小区", "门店", "是否3km订单",
    "预计送达开始时间", "预计送达结束时间",
    "下单时间", "定案时间", "抛单时间", "接单时间", "到店时间", "取货时间", "妥投时间",
)

# 按列名固定的目标类型（不再按文件各自推断）
FIELD_TYPES: dict[str, str] = {
    "渠道订单号": "string", "一级渠道": "string", "二级渠道": "string",
    "订单类型": "string", "当前状态": "string",
    "履约超时": "boolean", "拣货超时": "boolean", "配送超时": "boolean",
    "履约时长": "Int64", "拣货时长": "Int64", "配送时长": "Int64",
    "配送距离": "Float64",
    "订单号": "string", "大区": "string", "小区": "string", "门店": "string",
    "是否3km订单": "boolean",
    "日期": "datetime", "预计送达开始时间": "datetime", "预计送达结束时间": "datetime",
    "下单时间": "datetime", "定案时间": "datetime", "抛单时间": "datetime",
    "接单时间": "datetime", "到店时间": "datetime", "取货时间": "datetime",
    "妥投时间": "datetime",
}

# 角色：主键 / 时间 / 度量 / 维度（供指标与建模阶段使用）
FIELD_ROLES: dict[str, str] = {
    "渠道订单号": "主键", "订单号": "维度",
    "履约时长": "度量", "拣货时长": "度量", "配送时长": "度量", "配送距离": "度量",
    "日期": "时间", "预计送达开始时间": "时间", "预计送达结束时间": "时间",
    "下单时间": "时间", "定案时间": "时间", "抛单时间": "时间",
    "接单时间": "时间", "到店时间": "时间", "取货时间": "时间", "妥投时间": "时间",
}

# 溯源列（接入元数据，不属于业务字段）
SOURCE_COLUMNS: tuple[str, ...] = (
    "_source_file", "_source_sheet", "_source_row", "_ingested_at",
)
