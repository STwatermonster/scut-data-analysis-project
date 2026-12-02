# 数据分析课程项目

本仓库是两人协作的大作业工程底座。选题与真实数据集尚未确定；先统一环境、目录、验证方法和数据接口约定。

## 环境初始化（Windows PowerShell）

建议两人统一 Python 3.12，分别创建本地虚拟环境。

```powershell
python --version
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
.\.venv\Scripts\python.exe src/check_env.py
```

`requirements-lock.txt` 为已验证的 Windows / Python 3.12 环境锁定清单。其他平台或需要重新解析依赖时，使用 `requirements.txt`。选定题目后，再按需安装 `requirements-optional.txt` 中的可选包。

启动 Notebook：

```powershell
.\.venv\Scripts\python.exe -m jupyter lab
```

## 目录

| 路径 | 目的 |
|---|---|
| `data/raw/` | 原始数据，只读，禁止提交 Git |
| `data/lake/behavior/` | L0 Parquet 分区数据 |
| `data/features/` | L2 特征宽表 |
| `sql/` | 固化指标 SQL |
| `src/schema.py` | 两人共享的数据契约入口 |
| `src/check_env.py` | 环境与 DuckDB / Polars / Parquet 读写冒烟测试 |
| `out/` | 图表与报告生成物 |
| `tmp/` | 临时文件、数据库落盘目录 |

## 分工与协作

- A：数据接入、分区、SQL 指标及性能；B：字段与指标口径、因子、特征、建模及评估。
- W1：共同确认真实数据的列名、类型、空值、时间粒度、分区与文件命名，形成正式 schema 契约；两人都认可后再进入全量处理。
- W2–W4：在共同接口上并行开发、合并、验证及交付。
- 真实数据、个人信息、环境文件、生成数据及临时产物不得进入 Git。禁止直接修改原始数据。
- 406 GB 等估算只供容量规划，待取得数据后再确定大小、分片数量及磁盘预算。

## 开发约定

计划在题目确定后增加 `01_ingest.py`、`02_metrics.py`、`03_factors.py`、`04_model.py`、`05_report.py`。每阶段先用小样本验证字段口径与正确性，再全量运行。尚未确定的数据字段不得作为真实契约写死。
