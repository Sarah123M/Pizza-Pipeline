"""
Gold transform: the combined, analytics-ready table the Data Science team consumes.

  1. Aggregate sales to store x day (the grain DS models on).
  2. Join event features on date + region (the assumed join key).

Output is partitioned by date and clustered by store in the warehouse.
"""
from __future__ import annotations

import pandas as pd


def aggregate_sales(silver_sales: pd.DataFrame) -> pd.DataFrame:
    """Sales -> one row per store per day, with pizza-relevant measures."""
    s = silver_sales.copy()
    s["date"] = pd.to_datetime(s["transaction_ts"]).dt.date
    s["pizza_units"] = s["item_category"].str.lower().eq("pizza").astype(int)
    return (
        s.groupby(["store_id", "date"])
        .agg(
            txn_count=("transaction_id", "nunique"),
            total_revenue=("amount", "sum"),
            pizza_units=("pizza_units", "sum"),
        )
        .reset_index()
    )


def build_gold(sales_agg: pd.DataFrame, events: pd.DataFrame, store_region: pd.DataFrame) -> pd.DataFrame:
    """Combine store-day sales with same-day events in the store's region."""
    df = sales_agg.merge(store_region, on="store_id", how="left")

    ev = events.copy()
    ev["event_date"] = pd.to_datetime(ev["event_date"]).dt.date
    ev_feat = (
        ev.groupby(["event_date", "region"])
        .agg(
            event_count=("event_name", "count"),
            total_expected_attendance=("expected_attendance", "sum"),
            has_event=("event_name", lambda x: 1),
        )
        .reset_index()
        .rename(columns={"event_date": "date"})
    )

    gold = df.merge(ev_feat, on=["date", "region"], how="left")
    gold["event_count"] = gold["event_count"].fillna(0).astype(int)
    gold["has_event"] = gold["has_event"].fillna(0).astype(int)
    gold["total_expected_attendance"] = gold["total_expected_attendance"].fillna(0)
    return gold
