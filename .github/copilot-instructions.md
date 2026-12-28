# Project instructions

* Use the repository root as the working directory. The supported shared environment is Windows + Python 3.12; use `.venv\Scripts\python.exe` instead of a global Python interpreter when the environment exists.
* Initialize dependencies with `requirements-lock.txt`. Use `requirements.txt` only when dependencies must be re-resolved. Install packages from `requirements-optional.txt` only after the topic or model requires them.
* Treat `src/schema.py` as the shared data contract entry point. Do not invent or hard-code dataset-specific columns, types, keys, partitions, or naming before they are confirmed jointly and documented in `src/schema.py`.
* Keep the pipeline stages aligned with the numbered files:
  - `src/01_ingest.py`: read raw files, validate input, and write partitioned L0 data.
  - `src/02_metrics.py`: compute metrics, preferably with DuckDB SQL; keep reusable SQL in `sql/`.
  - `src/03_factors.py`: build features from the shared schema.
  - `src/04_model.py`: select and evaluate models.
  - `src/05_report.py`: generate reports and charts.
* Prefer the existing stack: Polars for DataFrame processing, DuckDB for SQL/aggregation, PyArrow for Parquet interoperability, and scikit-learn for modeling. Use pandas where a library or existing workflow requires it.
* Put raw data under `data/raw/`, partitioned L0 Parquet under `data/lake/behavior/`, L2 feature tables under `data/features/`, reusable SQL under `sql/`, and reports or charts under `out/`. Use `tmp/` only for temporary databases or scratch files.
* Never modify source raw files. Treat `data/raw/` and all generated data as local artifacts: do not add them to Git. In particular, keep Parquet, DuckDB, ZIP, credentials, virtual-environment, cache, and notebook-checkpoint files out of commits.
* Develop and validate with a small, representative sample before running full datasets. Add explicit assertions or clear progress/error output for schema, row-count, key, null, and partition checks.
* Preserve traceability: record metric and factor definitions, use stable names and partition conventions, and keep notebook exploration separate from reusable implementation in `src/`.
* Keep notebook outputs and diffs small. Do not commit notebook cache files or large embedded outputs; prefer scripts for repeatable behavior and keep notebooks for exploration and presentation.
* When changing Python code or adding dependencies, run the smallest relevant validation first:
  - environment smoke test: `.venv\Scripts\python.exe src/check_env.py`
  - launch notebooks: `.venv\Scripts\python.exe -m jupyter lab`
* There is currently no automated test suite or implemented stage script. Do not claim a build or test passes unless a command was run. Use synthetic data or a small sample for checks, and leave `src/check_env.py` useful as the baseline environment smoke test.
* Keep changes surgical and preserve existing behavior. Before editing, inspect the README and relevant schema or stage file; after editing, summarize which files changed and report the exact validation commands and results.
