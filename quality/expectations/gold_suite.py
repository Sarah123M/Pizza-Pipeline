"""
Data-quality gate.

Runs inside the DAG between Gold and publish. If any check fails it raises, which
fails the Airflow task so `publish` never executes — bad data never reaches Data
Science. Written as plain, testable checks here; in production these map onto a Great
Expectations suite executed on the Gold Delta table.
"""
from __future__ import annotations

import pandas as pd


class DataQualityError(Exception):
    """Raised when Gold fails a quality expectation."""


def run_quality_checks(gold: pd.DataFrame, cfg: dict) -> None:
    q = cfg.get("quality", {})

    # 1. non-empty
    if len(gold) < q.get("min_rows_gold", 1):
        raise DataQualityError(f"Gold has {len(gold)} rows, below minimum")

    # 2. required columns present
    required = {"store_id", "date", "txn_count", "total_revenue", "pizza_units", "has_event"}
    missing = required - set(gold.columns)
    if missing:
        raise DataQualityError(f"Gold missing columns: {missing}")

    # 3. null-rate ceiling on key measures
    max_null = q.get("max_null_rate", 0.02)
    for col in ["store_id", "date", "txn_count", "total_revenue"]:
        null_rate = gold[col].isna().mean()
        if null_rate > max_null:
            raise DataQualityError(f"{col} null rate {null_rate:.3f} exceeds {max_null}")

    # 4. value ranges
    if (gold["total_revenue"] < q.get("amount_min", 0)).any():
        raise DataQualityError("Negative revenue found in Gold")
    if not gold["has_event"].isin([0, 1]).all():
        raise DataQualityError("has_event must be 0 or 1")
