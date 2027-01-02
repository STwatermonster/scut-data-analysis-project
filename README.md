# 即时零售订单履约超时风险预测与运力优化

两人协作的数据分析课程项目（沃尔玛物流数据方向）。以真实订单明细为基础，完成数据接入清洗、指标体系、特征工程、履约超时风险建模与运力优化分析。需求与范围见 `docs/即时零售订单履约超时风险预测与运力优化分析PRD文档.docx`。

## 环境初始化（Windows PowerShell）

统一 Python 3.12，各自创建本地虚拟环境：

```powershell
python --version
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
.\.venv\Scripts\python.exe src/check_env.py
```

- `requirements-lock.txt`：已验证的 Windows / Python 3.12 依赖锁定清单；其他平台或重新解析依赖用 `requirements.txt`。
- 核心计算依赖 DuckDB；`polars==1.44.2`（W2-B 因子阶段需要）见 `requirements-optional.txt`，按需安装。

## 目录

| 路径 | 目的 |
|---|---|
| `data/raw/` | 原始 Excel（24 个，约 2.64 GB），只读，禁止提交 Git |
| `data/lake/behavior/` | L0 清洗后订单明细 Parquet，32 列、23 个月分区（约 611 MB） |
| `data/features/ads_order_feature/` | L2 订单级特征宽表，45 列、23 个月分区（约 466 MB） |
| `data/features/ads_kpi_summary.parquet` | 汇总指标表，22 列（约 15 MB） |
| `sql/` | 固化指标与校验 SQL |
| `src/schema.py` | 两人共享的数据契约入口（主键 `渠道订单号`） |
| `src/check_env.py` | 环境与 DuckDB / Parquet 读写冒烟测试 |
| `out/` | 基准核对文件与图表、报告生成物 |
| `docs/ingest_schema_decisions.xlsx` | 接入与指标口径契约 |
| `tmp/` | 临时脚本、日志、备份与验证产物，不入 Git |

清洗前后的自动备份目录 `data/lake/.behavior__pre_clean`、`tmp/lake_backup_pre_clean` 仅用于原子替换与回滚，非正式交付物，无需传给协作者。

## 数据口径契约

- `docs/ingest_schema_decisions.xlsx` 的「指标口径」sheet **优先于** PRD 原始公式；两者冲突时以契约为准。
- 关键定稿：**「拣货时长 + 配送时长 > 40 分钟」才判履约超时，单一环节超阈值不算**；R02 按 Q11 决议不启用。
- `src/schema.py` 为共享契约入口，主键为 `渠道订单号`，分区键为 `month`。

## 分工与开发进度

- 开发 A（当前负责人）：数据接入与三点清洗、指标层、分区维护、跨表校验与性能压测。
- 开发 B：因子工程、特征、建模、策略回测与报告。

**已完成**（A）：

| 模块 | 文件 | 说明 |
|---|---|---|
| 接入与清洗 | `src/01_ingest.py`、`src/probe_raw.py` | 全量接入、回填 0、主键去重、删除空距离、原子替换与回滚备份 |
| 指标层 | `src/02_metrics.py` | M01–M14、M17 共 15 项全局指标；订单级特征宽表（PRD 4.1）与汇总指标表（PRD 4.2） |
| 分区维护/校验 | `src/ops_maintenance.py` | 分区盘点、跨表勾稽、分区维护 |
| 性能压测 | `src/ops_bench.py` | 全表扫描与汇总读取基准，输出 `out/benchmark.csv` |
| 固化 SQL | `sql/02_order_metrics.sql`、`02_kpi_summary.sql`、`03_cross_table.sql`、`03_partition_check.sql` | 订单指标、汇总、跨表与分区检查 |

基准核对文件已生成在 `out/`：`metrics_overview.csv`、`partition_inventory.json`、`cross_table_check.json`、`benchmark.csv`。

**B01 已验收**　F01–F08 下单特征、历史结果可用时点与全量校验。F04 采用队友交付的配送距离，F06 仅在 B 侧排除两笔窗口异常。A 层 8,277,020 单保持原样，B 侧 8,277,018 单。见 [特征定义](docs/B01_features.md) 和 [协作疑问记录](docs/B01_questions.md)。

建模、后续分析与报告单独交付。

## 运行方式

每阶段先用 `--sample` 验证口径，再全量运行：

```powershell
# 数据接入与清洗（全量）
.\.venv\Scripts\python.exe src/01_ingest.py --full

# 指标层：小样本验证 / 全量
.\.venv\Scripts\python.exe src/02_metrics.py --sample
.\.venv\Scripts\python.exe src/02_metrics.py --full

# 分区维护、跨表校验与性能压测
.\.venv\Scripts\python.exe src/ops_maintenance.py
.\.venv\Scripts\python.exe src/ops_bench.py
```

### B01 单独运行

使用已交接的 data/lake/behavior 和 data/features/ads_order_feature 两套分区，在仓库根目录运行。无需重做清洗。

~~~powershell
.\.venv\Scripts\python.exe src/check_env.py
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe src/03_factors.py --sample
.\.venv\Scripts\python.exe src/03_factors.py --full
.\.venv\Scripts\python.exe src/check_factors.py
~~~

## 交付与版本管理约定

- 真实数据、生成数据、环境文件及临时产物一律不得进入 Git；禁止直接修改 `data/raw/` 原始数据。
- 代码、SQL 与文档由 A 侧 feature/ingest-pipeline 和 B01 的 feature/b01-accepted 分支分别维护；数据产物通过共享盘/网盘传递。
- 协作者最小数据集合：`data/lake/behavior/`、`data/features/ads_order_feature/`、`data/features/ads_kpi_summary.parquet` 及 `out/` 基准核对文件；需自行重跑接入时再附 `data/raw/` 与 `docs/ingest_schema_decisions.xlsx`。备份目录与 `tmp/` 无需拷贝。
