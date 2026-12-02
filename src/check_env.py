"""Verify package imports and a small synthetic Parquet round trip."""

from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
import sys

import duckdb
import polars as pl
import pyarrow.parquet as pq

PACKAGES = (
    "duckdb", "polars", "pandas", "pyarrow", "scikit-learn",
    "matplotlib", "seaborn", "tqdm", "psutil", "jupyterlab",
)


def main() -> None:
    if sys.version_info < (3, 11):
        raise RuntimeError("Python 3.11 or newer is required")
    print(f"Python: {sys.version.split()[0]}")
    for package in PACKAGES:
        print(f"{package}: {version(package)}")

    # Synthetic fixture only: this is not the eventual dataset schema.
    with TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / "smoke.parquet"
        pl.DataFrame({"sample_id": [1, 2, 3], "value": [10, 20, 30]}).write_parquet(path)
        assert pq.read_table(path).num_rows == 3
        with duckdb.connect() as conn:
            result = conn.execute("SELECT count(*), sum(value) FROM read_parquet(?)", [str(path)]).fetchone()
        assert result == (3, 60), result

    print("PASS: Polars -> Parquet -> PyArrow / DuckDB")


if __name__ == "__main__":
    main()
