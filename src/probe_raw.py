"""只读探查 data/raw 下的原始 xlsx 文件。

用途：在编写正式 ingest 之前，确认文件格式、编码、分隔符、sheet 结构、表头行、
合并单元格、列名与类型、缺失情况。本脚本只以只读方式打开原始数据，
不会向 data/raw 写入或修改任何文件。

运行示例（Windows PowerShell，项目根目录）：
    python src/probe_raw.py
    python src/probe_raw.py --file 202501 --stats-rows 2000
    python src/probe_raw.py --sheet Sheet1 --full
"""

from __future__ import annotations

import argparse
import csv
import logging
import re
import sys
import time
import zipfile
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, time as dt_time
from pathlib import Path
from typing import Any

try:
    import pandas as pd
except ImportError as exc:  # pragma: no cover - 环境问题直接给出中文提示
    raise SystemExit("缺少 pandas，请先安装依赖：python -m pip install -r requirements.txt") from exc


LOGGER = logging.getLogger("probe_raw")

# ---------------------------------------------------------------------------
# 路径与常量配置
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
LOG_DIR = PROJECT_ROOT / "tmp"

XLSX_SUFFIXES = {".xlsx"}          # 本阶段只处理 xlsx
TEXT_ENCODINGS = ("utf-8-sig", "utf-8", "gb18030", "utf-16", "latin-1")
CANDIDATE_DELIMITERS = (",", "\t", ";", "|")
HEAD_BYTES = 64 * 1024             # 读取文件头用于格式判断
XML_TAIL_BYTES = 8 * 1024 * 1024   # 扫描合并单元格时保留的 XML 尾部窗口
MAX_LOGGED_MERGES = 20             # 合并单元格最多打印的区间数量
MAX_MERGE_REFS = 5000              # 参与表头合并判断的区间上限
MAX_VALUE_WIDTH = 40               # 示例值最大打印宽度

ZIP_MAGIC = b"PK\x03\x04"
OLE_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
DIM_RE = re.compile(rb'<dimension\b[^>]*ref="([^"]+)"')
MERGE_RE = re.compile(rb'<mergeCell\b[^>]*ref="([^"]+)"')
RANGE_RE = re.compile(r"^([A-Za-z]+)(\d+):([A-Za-z]+)(\d+)$")
NUMERIC_TEXT_RE = re.compile(r"^[+-]?\d+(\.\d+)?$")
DATE_TEXT_RE = re.compile(r"^\d{4}[-/]\d{1,2}[-/]\d{1,2}")


# ---------------------------------------------------------------------------
# 日志
# ---------------------------------------------------------------------------
def setup_logging(level: str, log_file: Path | None) -> None:
    """配置中文日志：控制台必选，可选追加写入 tmp/ 下的日志文件。"""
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


def human_size(num_bytes: int) -> str:
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.2f} {unit}"
        size /= 1024
    return f"{size:.2f} GB"


def short_repr(value: Any, width: int = MAX_VALUE_WIDTH) -> str:
    text = repr(value)
    return text if len(text) <= width else text[: width - 3] + "..."


def is_blank(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and pd.isna(value):
        return True
    if isinstance(value, str) and value.strip() == "":
        return True
    return bool(pd.isna(value)) if not isinstance(value, (list, tuple, dict)) else False


# ---------------------------------------------------------------------------
# 1. 扫描 data/raw
# ---------------------------------------------------------------------------
def scan_raw_dir(raw_dir: Path) -> tuple[list[Path], list[Path]]:
    """扫描原始目录，返回 (xlsx 文件列表, 其他文件列表)，均按名称排序。"""
    LOGGER.info("扫描原始数据目录：%s", raw_dir)
    if not raw_dir.exists():
        LOGGER.error("原始数据目录不存在：%s", raw_dir)
        return [], []
    if not raw_dir.is_dir():
        LOGGER.error("路径不是目录：%s", raw_dir)
        return [], []

    try:
        all_files = sorted((p for p in raw_dir.rglob("*") if p.is_file()), key=lambda p: str(p))
    except OSError:
        LOGGER.exception("扫描目录失败：%s", raw_dir)
        return [], []

    xlsx_files: list[Path] = []
    other_files: list[Path] = []
    for path in all_files:
        try:
            size = path.stat().st_size
        except OSError:
            LOGGER.warning("无法读取文件大小，跳过：%s", path)
            continue
        rel = path.relative_to(raw_dir)
        if path.suffix.lower() in XLSX_SUFFIXES:
            xlsx_files.append(path)
            LOGGER.info("发现 xlsx：%s（%s）", rel, human_size(size))
        else:
            other_files.append(path)
            LOGGER.info("非 xlsx，跳过：%s（%s）", rel, human_size(size))

    LOGGER.info("扫描完成：xlsx %d 个，其他文件 %d 个", len(xlsx_files), len(other_files))
    return xlsx_files, other_files


def resolve_target(xlsx_files: list[Path], file_arg: str | None) -> Path | None:
    """确定本次探查的文件：默认取排序后的第一个 xlsx。"""
    if not file_arg:
        return xlsx_files[0]
    candidate = Path(file_arg)
    if candidate.is_file():
        return candidate.resolve()
    matches = [p for p in xlsx_files if file_arg in p.name]
    if len(matches) == 1:
        return matches[0]
    if not matches:
        LOGGER.error("未找到名称包含 %r 的 xlsx 文件", file_arg)
    else:
        LOGGER.error("名称包含 %r 的文件有多个，请更精确：%s", file_arg, [p.name for p in matches])
    return None


# ---------------------------------------------------------------------------
# 2. 文件格式 / 编码 / 分隔符 / 表头 判断
# ---------------------------------------------------------------------------
def sniff_file(path: Path) -> dict[str, Any]:
    """只读文件头，判断格式、编码、分隔符、是否有表头与列数。"""
    info: dict[str, Any] = {
        "kind": "未知",
        "encoding": "不适用",
        "delimiter": "不适用",
        "has_header": "待确认",
        "ncols": "待确认",
        "note": "",
    }
    try:
        with path.open("rb") as fh:
            head = fh.read(HEAD_BYTES)
    except OSError:
        LOGGER.exception("读取文件头失败：%s", path)
        info["kind"] = "读取失败"
        return info

    if head.startswith(ZIP_MAGIC):
        try:
            with zipfile.ZipFile(path) as zf:
                names = set(zf.namelist())
            if "xl/workbook.xml" in names:
                info["kind"] = "xlsx（ZIP/OOXML 工作簿）"
                info["note"] = "二进制容器，编码与分隔符不适用；内部 XML 为 UTF-8"
            else:
                info["kind"] = "ZIP 压缩包（非 xlsx）"
        except zipfile.BadZipFile:
            info["kind"] = "扩展名为 xlsx，但 ZIP 结构损坏"
        return info

    if head.startswith(OLE_MAGIC):
        info["kind"] = "OLE2 复合文档（可能是旧版 .xls 或加密的 xlsx）"
        info["note"] = "本阶段不处理"
        return info

    text = None
    for encoding in TEXT_ENCODINGS:
        try:
            text = head.decode(encoding)
            info["encoding"] = encoding
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        info["kind"] = "二进制文件（无法按文本解码）"
        return info

    info["kind"] = "文本文件（可能是 CSV/TSV）"
    lines = [line for line in text.splitlines() if line.strip()][:20]
    if not lines:
        info["note"] = "文件头没有可见内容"
        return info

    delimiter = None
    try:
        delimiter = csv.Sniffer().sniff("\n".join(lines), delimiters="".join(CANDIDATE_DELIMITERS)).delimiter
    except csv.Error:
        counts = {d: sum(line.count(d) for line in lines) for d in CANDIDATE_DELIMITERS}
        best = max(counts, key=counts.get)
        delimiter = best if counts[best] > 0 else None
    info["delimiter"] = repr(delimiter) if delimiter else "未识别"

    if delimiter:
        rows = list(csv.reader(lines, delimiter=delimiter))
        if rows:
            info["ncols"] = len(rows[0])
            if len(rows) >= 2:
                first_is_text = all(not NUMERIC_TEXT_RE.match(cell.strip() or "x") for cell in rows[0])
                info["has_header"] = "疑似有表头" if first_is_text else "疑似无表头（首行即数据）"
    return info


# ---------------------------------------------------------------------------
# 3. xlsx 结构：sheet 列表、dimension、合并单元格
# ---------------------------------------------------------------------------
def _parse_rels(xml: str) -> dict[str, str]:
    rels: dict[str, str] = {}
    for tag in re.findall(r"<Relationship\b[^>]*/?>", xml):
        rid = re.search(r'Id="([^"]+)"', tag)
        target = re.search(r'Target="([^"]+)"', tag)
        if rid and target:
            rels[rid.group(1)] = target.group(1)
    return rels


def _normalize_member(target: str) -> str:
    target = target.replace("\\", "/").lstrip("/")
    return target if target.startswith("xl/") else f"xl/{target}"


def _col_index(letters: str) -> int:
    index = 0
    for char in letters.upper():
        index = index * 26 + (ord(char) - 64)
    return index


def parse_dimension(dimension: str | None) -> tuple[int, int, int, int] | None:
    """把 'A1:BC1234' 解析为 (最小列, 最小行, 最大列, 最大行)，均为 1 起始。"""
    if not dimension:
        return None
    match = RANGE_RE.match(dimension.strip())
    if match:
        return (
            _col_index(match.group(1)),
            int(match.group(2)),
            _col_index(match.group(3)),
            int(match.group(4)),
        )
    single = re.match(r"^([A-Za-z]+)(\d+)$", dimension.strip())
    if single:
        col = _col_index(single.group(1))
        row = int(single.group(2))
        return (col, row, col, row)
    return None


def merge_covers_row(ref: str, row_1based: int) -> bool:
    match = RANGE_RE.match(ref)
    if not match:
        return False
    return int(match.group(2)) <= row_1based <= int(match.group(4))


def scan_sheet_xml(zf: zipfile.ZipFile, member: str) -> dict[str, Any]:
    """流式读取 sheet XML：头部取 dimension，尾部取 mergeCells。"""
    result: dict[str, Any] = {
        "dimension": None,
        "merge_count": 0,
        "merges": [],
        "merge_refs": [],
        "merge_complete": False,
        "xml_size": zf.getinfo(member).file_size,
    }
    with zf.open(member) as fh:
        head = fh.read(HEAD_BYTES)
        # 小文件时 head 可能已读完整个流，因此尾部缓冲要从 head 起步
        tail = head[-XML_TAIL_BYTES:]
        while True:
            chunk = fh.read(1 << 20)
            if not chunk:
                break
            tail = (tail + chunk)[-XML_TAIL_BYTES:]

    dim = DIM_RE.search(head)
    if dim:
        result["dimension"] = dim.group(1).decode("ascii", "replace")
    refs = [ref.decode("ascii", "replace") for ref in MERGE_RE.findall(tail)]
    result["merge_count"] = len(refs)
    result["merges"] = refs[:MAX_LOGGED_MERGES]
    result["merge_refs"] = refs[:MAX_MERGE_REFS]
    # mergeCells 位于 sheetData 之后；尾部窗口含 </sheetData> 说明合并信息完整
    result["merge_complete"] = b"</sheetData>" in tail
    return result


def read_xlsx_structure(path: Path, skip_merges: bool) -> list[dict[str, Any]]:
    """读取工作簿结构：sheet 名称、可见性、dimension、合并单元格。"""
    sheets: list[dict[str, Any]] = []
    with zipfile.ZipFile(path) as zf:
        names = set(zf.namelist())
        workbook_xml = zf.read("xl/workbook.xml").decode("utf-8", "replace")
        rels = _parse_rels(zf.read("xl/_rels/workbook.xml.rels").decode("utf-8", "replace"))

        shared_size = zf.getinfo("xl/sharedStrings.xml").file_size if "xl/sharedStrings.xml" in names else 0
        LOGGER.info("工作簿成员 %d 个；共享字符串表未压缩大小：%s", len(names), human_size(shared_size))
        if shared_size > 512 * 1024 * 1024:
            LOGGER.warning("共享字符串表较大，pandas/openpyxl 读取时内存占用会偏高")

        for tag in re.findall(r"<sheet\b[^>]*/?>", workbook_xml):
            name_m = re.search(r'name="([^"]*)"', tag)
            rid_m = re.search(r'r:id="([^"]+)"', tag)
            state_m = re.search(r'state="([^"]+)"', tag)
            if not (name_m and rid_m):
                continue
            target = rels.get(rid_m.group(1))
            if not target:
                LOGGER.warning("sheet %s 找不到对应的 XML 成员", name_m.group(1))
                continue
            member = _normalize_member(target)
            meta: dict[str, Any] = {
                "name": name_m.group(1),
                "state": state_m.group(1) if state_m else "visible",
                "member": member,
                "dimension": None,
                "merge_count": 0,
                "merges": [],
                "merge_refs": [],
                "merge_complete": False,
                "xml_size": zf.getinfo(member).file_size if member in names else 0,
            }
            if not skip_merges and member in names:
                started = time.perf_counter()
                try:
                    meta.update(scan_sheet_xml(zf, member))
                except (OSError, zipfile.BadZipFile, KeyError):
                    LOGGER.exception("解析 sheet XML 失败：%s", member)
                LOGGER.info("sheet XML 扫描耗时 %.1f 秒", time.perf_counter() - started)
            sheets.append(meta)
    return sheets


# ---------------------------------------------------------------------------
# 4. 表头行判断与列类型推断
# ---------------------------------------------------------------------------
@dataclass
class HeaderGuess:
    has_header: bool = True
    index: int = 0                  # 0 起始的表头行位置
    confidence: str = "低"
    notes: list[str] = field(default_factory=list)


def guess_header_row(raw_head: pd.DataFrame) -> HeaderGuess:
    """根据前几行的取值特征猜测表头所在行。"""
    guess = HeaderGuess()
    if raw_head.empty:
        guess.has_header = False
        guess.confidence = "低"
        guess.notes.append("前几行没有任何内容")
        return guess

    stats: list[tuple[int, int, float]] = []
    for i in range(len(raw_head)):
        values = [v for v in raw_head.iloc[i].tolist() if not is_blank(v)]
        n_values = len(values)
        n_text = sum(1 for v in values if isinstance(v, str))
        stats.append((i, n_values, (n_text / n_values) if n_values else 0.0))

    max_non_null = max((s[1] for s in stats), default=0)
    chosen: int | None = None
    for i, n_values, text_ratio in stats:
        if n_values == 0:
            continue
        if n_values >= max(1, 0.6 * max_non_null) and text_ratio >= 0.8:
            chosen = i
            break

    if chosen is None:
        guess.has_header = False
        guess.index = 0
        guess.confidence = "低"
        guess.notes.append("未发现以文本为主的行，疑似首行即为数据（无表头）")
        return guess

    guess.index = chosen
    guess.has_header = True
    if chosen > 0:
        guess.notes.append(f"第 1~{chosen} 行疑似标题/说明行，表头在第 {chosen + 1} 行（1 起始）")
        guess.confidence = "中"
    else:
        guess.confidence = "中"

    next_stats = next((s for s in stats if s[0] == chosen + 1), None)
    if next_stats and next_stats[1] >= 0.6 * stats[chosen][1] and next_stats[2] >= 0.8:
        guess.notes.append(f"第 {chosen + 2} 行同样以文本为主，可能存在多级表头或注释行")
    elif chosen == 0 and next_stats and next_stats[1] >= 0.6 * stats[chosen][1]:
        guess.confidence = "高"
    return guess


def infer_semantic_type(series: pd.Series) -> str:
    """基于样本值的 Python 类型推断语义类型，便于后续确定 ingest 口径。"""
    values = [v for v in series.tolist() if not is_blank(v)]
    if not values:
        return "全空"

    kinds: set[str] = set()
    for value in values:
        if isinstance(value, bool):
            kinds.add("布尔")
        elif isinstance(value, int):
            kinds.add("整数")
        elif isinstance(value, float):
            kinds.add("浮点")
        elif isinstance(value, datetime):
            kinds.add("日期时间")
        elif isinstance(value, date):
            kinds.add("日期")
        elif isinstance(value, dt_time):
            kinds.add("时间")
        elif isinstance(value, str):
            kinds.add("字符串")
        else:
            kinds.add(type(value).__name__)

    if kinds == {"字符串"}:
        texts = [v.strip() for v in values if isinstance(v, str)]
        if texts and all(NUMERIC_TEXT_RE.match(t) for t in texts):
            return "字符串（纯数字样式）"
        if texts and all(DATE_TEXT_RE.match(t) for t in texts):
            return "字符串（日期样式）"
    if len(kinds) == 1:
        return kinds.pop()
    return "混合(" + "/".join(sorted(kinds)) + ")"


def describe_columns(df: pd.DataFrame, header_values: list[Any]) -> list[str]:
    """生成列级明细：列名、dtype、推断类型、缺失数量、示例值与异常标记。"""
    lines: list[str] = []
    sample_size = len(df)
    counter = Counter(str(v) for v in header_values if not is_blank(v))
    duplicated = {name for name, count in counter.items() if count > 1}

    for position, column in enumerate(df.columns, start=1):
        series = df[column]
        missing = int(series.isna().sum())
        empty_text = int(sum(1 for v in series.tolist() if isinstance(v, str) and v.strip() == ""))
        padded = int(sum(1 for v in series.tolist() if isinstance(v, str) and v != v.strip()))
        examples = [v for v in series.tolist() if not is_blank(v)]
        example = short_repr(examples[0]) if examples else "无"

        flags: list[str] = []
        if str(column).startswith("Unnamed:"):
            flags.append("表头为空")
        if str(column) in duplicated:
            flags.append("列名重复")
        if sample_size and missing == sample_size:
            flags.append("样本内全空列")
        if empty_text:
            flags.append(f"空字符串 {empty_text}")
        if padded:
            flags.append(f"含前后空格 {padded}")

        flag_text = f" | 标记: {'、'.join(flags)}" if flags else ""
        lines.append(
            f"[{position:>3}] 列名={short_repr(column)} | dtype={series.dtype} | "
            f"推断类型={infer_semantic_type(series)} | 缺失={missing}/{sample_size} | "
            f"示例={example}{flag_text}"
        )
    return lines


# ---------------------------------------------------------------------------
# 5. 单个 sheet 探查
# ---------------------------------------------------------------------------
def probe_sheet(xls: pd.ExcelFile, meta: dict[str, Any], args: argparse.Namespace) -> None:
    name = meta["name"]
    LOGGER.info("-" * 78)
    LOGGER.info("开始探查 sheet：%s（状态：%s）", name, meta["state"])
    LOGGER.info("sheet XML 未压缩大小：%s", human_size(meta["xml_size"]))

    dimension = parse_dimension(meta["dimension"])
    if dimension:
        min_col, min_row, max_col, max_row = dimension
        LOGGER.info(
            "声明的 dimension：%s → 约 %d 列 x %d 行（最小行列 %s%d，最大行列 %s%d；可能不准确）",
            meta["dimension"], max_col - min_col + 1, max_row - min_row + 1,
            _col_letters(min_col), min_row, _col_letters(max_col), max_row,
        )
    else:
        LOGGER.info("未取得 dimension，行列规模以实际读取结果为准")

    # 合并单元格
    if args.skip_merges:
        LOGGER.info("已按参数跳过合并单元格检查")
    else:
        LOGGER.info("合并单元格数量：%d（%s）", meta["merge_count"],
                    "扫描完整" if meta["merge_complete"] else "尾部窗口不足，结果可能不完整")
        if meta["merges"]:
            LOGGER.info("合并区间示例：%s", ", ".join(meta["merges"]))

    started = time.perf_counter()
    raw_head = pd.read_excel(xls, sheet_name=name, header=None, nrows=args.header_candidates)
    guess = guess_header_row(raw_head)
    LOGGER.info("表头判断：%s，表头行索引（0 起始）=%d，置信度=%s",
                "有表头" if guess.has_header else "无表头", guess.index, guess.confidence)
    for note in guess.notes:
        LOGGER.info("表头提示：%s", note)
    LOGGER.info("前 %d 行原始内容（未指定表头）：\n%s",
                len(raw_head), raw_head.to_string(max_colwidth=MAX_VALUE_WIDTH))

    header_row = guess.index if guess.has_header else None
    header_values = raw_head.iloc[guess.index].tolist() if guess.has_header and not raw_head.empty else []

    if args.full:
        LOGGER.warning("已启用 --full：将读取整个 sheet，耗时与内存占用较高")
        sample = pd.read_excel(xls, sheet_name=name, header=header_row)
        scope = "全量"
    else:
        nrows = max(args.stats_rows, args.rows)
        sample = pd.read_excel(xls, sheet_name=name, header=header_row, nrows=nrows)
        scope = f"前 {len(sample)} 行样本"
    LOGGER.info("读取完成，耗时 %.1f 秒，统计口径：%s", time.perf_counter() - started, scope)

    if guess.has_header and meta["merge_refs"]:
        header_row_1based = guess.index + 1
        hit = [ref for ref in meta["merge_refs"] if merge_covers_row(ref, header_row_1based)]
        if hit:
            LOGGER.warning("表头行（第 %d 行）落在合并单元格内：%s",
                           header_row_1based, ", ".join(hit[:MAX_LOGGED_MERGES]))
        if meta["merge_count"] > len(meta["merge_refs"]):
            LOGGER.info("合并区间较多，仅用前 %d 个判断表头是否被合并", len(meta["merge_refs"]))

    LOGGER.info("列数：%d", sample.shape[1])
    if dimension:
        declared_cols = dimension[2] - dimension[0] + 1
        if sample.shape[1] < declared_cols:
            LOGGER.info("dimension 声明 %d 列，实际读入 %d 列：行尾全空列会被 pandas 丢弃",
                        declared_cols, sample.shape[1])
    LOGGER.info("列名：%s", [short_repr(c) for c in sample.columns])
    for line in describe_columns(sample, header_values):
        LOGGER.info("%s", line)

    total_missing = int(sample.isna().sum().sum())
    LOGGER.info("缺失值合计（%s）：%d", scope, total_missing)
    preview = sample.head(args.rows)
    LOGGER.info("前 %d 行预览：\n%s", len(preview), preview.to_string(max_colwidth=MAX_VALUE_WIDTH))


def _col_letters(index: int) -> str:
    letters = ""
    while index > 0:
        index, remainder = divmod(index - 1, 26)
        letters = chr(65 + remainder) + letters
    return letters


# ---------------------------------------------------------------------------
# 6. xlsx 文件探查入口
# ---------------------------------------------------------------------------
def probe_xlsx(path: Path, args: argparse.Namespace) -> None:
    LOGGER.info("=" * 78)
    LOGGER.info("探查文件：%s（%s）", path.name, human_size(path.stat().st_size))

    sniff = sniff_file(path)
    LOGGER.info("格式判断：%s", sniff["kind"])
    LOGGER.info("编码：%s", sniff["encoding"])
    LOGGER.info("分隔符：%s", sniff["delimiter"])
    LOGGER.info("是否有表头：%s", sniff["has_header"])
    LOGGER.info("列数：%s", sniff["ncols"])
    if sniff["note"]:
        LOGGER.info("备注：%s", sniff["note"])
    if "xlsx" not in sniff["kind"]:
        LOGGER.warning("该文件不是 xlsx，本阶段不处理")
        return

    try:
        sheets = read_xlsx_structure(path, args.skip_merges)
    except (OSError, zipfile.BadZipFile, KeyError):
        LOGGER.exception("读取工作簿结构失败：%s", path)
        return

    LOGGER.info("sheet 数量：%d；sheet 名：%s", len(sheets), [s["name"] for s in sheets])

    try:
        xls = pd.ExcelFile(path, engine="openpyxl")
    except Exception:  # noqa: BLE001 - 引擎缺失、文件损坏等都记录后继续
        LOGGER.exception("pandas 无法打开工作簿：%s", path)
        return

    with xls:
        LOGGER.info("pandas 读取到的 sheet：%s", xls.sheet_names)
        selected = [s for s in sheets if args.sheet is None or s["name"] == args.sheet]
        if args.sheet and not selected:
            LOGGER.error("指定的 sheet 不存在：%s", args.sheet)
            return
        for meta in selected:
            try:
                probe_sheet(xls, meta, args)
            except Exception:  # noqa: BLE001 - 单个 sheet 失败不影响其他 sheet
                LOGGER.exception("探查 sheet 失败：%s", meta["name"])


# ---------------------------------------------------------------------------
# 7. 命令行与 main 入口
# ---------------------------------------------------------------------------
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="只读探查 data/raw 下的原始 xlsx 文件")
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR, help="原始数据目录，默认 data/raw")
    parser.add_argument("--file", type=str, default=None, help="只探查名称包含该字符串的 xlsx，默认取第一个")
    parser.add_argument("--sheet", type=str, default=None, help="只探查指定 sheet 名，默认全部 sheet")
    parser.add_argument("--rows", type=int, default=5, help="预览行数，默认 5")
    parser.add_argument("--stats-rows", type=int, default=1000, help="类型与缺失统计的样本行数，默认 1000")
    parser.add_argument("--header-candidates", type=int, default=5, help="参与表头判断的前几行数量，默认 5")
    parser.add_argument("--full", action="store_true", help="读取整个 sheet 做精确统计（耗时耗内存）")
    parser.add_argument("--skip-merges", action="store_true", help="跳过合并单元格扫描（可明显加快）")
    parser.add_argument("--log-level", type=str, default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--log-file", type=Path, default=None, help="可选：把日志追加写入该文件（如 tmp/probe_raw.log）")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    setup_logging(args.log_level, args.log_file)

    LOGGER.info("只读探查脚本启动（不会修改 data/raw 中的任何文件）")
    LOGGER.info("Python %s | pandas %s", sys.version.split()[0], pd.__version__)
    try:
        import openpyxl

        LOGGER.info("openpyxl %s", openpyxl.__version__)
    except ImportError:
        LOGGER.error("缺少 openpyxl，pandas 无法读取 xlsx：python -m pip install openpyxl")
        return 2

    raw_dir = args.raw_dir.expanduser()
    try:
        raw_dir = raw_dir.resolve()
    except OSError:
        LOGGER.exception("解析原始数据目录失败：%s", raw_dir)
        return 2
    LOGGER.info("原始数据目录：%s", raw_dir)

    xlsx_files, _ = scan_raw_dir(raw_dir)
    if not xlsx_files:
        LOGGER.error("没有可探查的 xlsx 文件")
        return 1

    target = resolve_target(xlsx_files, args.file)
    if target is None:
        return 1

    try:
        probe_xlsx(target, args)
    except KeyboardInterrupt:
        LOGGER.warning("用户中断，已停止探查")
        return 130
    except Exception:  # noqa: BLE001 - 顶层兜底，保证日志完整
        LOGGER.exception("探查过程中出现未预期错误")
        return 2

    LOGGER.info("探查结束：本次仅读取 %s，未写入任何原始数据", target.name)
    return 0


if __name__ == "__main__":
    sys.exit(main())
