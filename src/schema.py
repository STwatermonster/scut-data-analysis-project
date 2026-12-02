"""Shared schema contract, to be finalized jointly when the dataset is selected."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
LAKE_DIR = ROOT / "data" / "lake" / "behavior"
FEATURES_DIR = ROOT / "data" / "features"
OUT_DIR = ROOT / "out"
TMP_DIR = ROOT / "tmp"

# Dataset-specific columns, types, keys, partitions and naming remain undecided.
