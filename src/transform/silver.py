"""
Silver transform: clean, deduplicate, and make GDPR-safe.

Ingestion is now handled entirely by ADF Copy Activities, so the only ingestion-
adjacent *code* left is the transform — and this is where the privacy story lives.
Because Data Science needs aggregates (not identities), we apply data minimisation
here: direct identifiers are dropped, and the few fields needed for deduplication are
hashed (pseudonymised).

Expressed in pandas for readability and testability; the production job runs the same
logic in PySpark on Databricks, invoked by the Airflow DAG after Bronze is populated.
"""
from __future__ import annotations

import hashlib
import logging

import pandas as pd

log = logging.getLogger(__name__)


def _hash_series(s: pd.Series, salt: str) -> pd.Series:
    return s.astype(str).map(lambda v: hashlib.sha256((salt + v).encode()).hexdigest())


def apply_pii_policy(df: pd.DataFrame, pii_cfg: dict, salt: str) -> pd.DataFrame:
    """Drop direct identifiers; hash pseudonymisable ones. Returns a PII-safe frame."""
    out = df.copy()
    drop_cols = [c for c in pii_cfg.get("drop", []) if c in out.columns]
    out = out.drop(columns=drop_cols)
    for col in pii_cfg.get("hash", []):
        if col in out.columns:
            out[col] = _hash_series(out[col], salt)
    log.info("PII policy applied: dropped=%s hashed=%s",
             drop_cols, [c for c in pii_cfg.get("hash", []) if c in df.columns])
    return out


def build_silver(raw: pd.DataFrame, pii_cfg: dict, salt: str) -> pd.DataFrame:
    """Validate -> dedupe -> de-identify. Idempotent for a given day's input."""
    df = raw.copy()

    required = {"transaction_id", "store_id", "transaction_ts", "item_category", "amount"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Silver validation failed, missing columns: {missing}")

    df = df[df["amount"] >= 0]
    df["transaction_ts"] = pd.to_datetime(df["transaction_ts"], errors="coerce")
    df = df.dropna(subset=["transaction_ts"])
    df = df.drop_duplicates(subset=["transaction_id"], keep="last")
    df = apply_pii_policy(df, pii_cfg, salt)
    return df.reset_index(drop=True)
