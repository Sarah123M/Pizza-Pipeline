"""Gold join produces correct event features; the quality gate blocks bad data."""
import pandas as pd
import pytest

from src.transform.gold import aggregate_sales, build_gold
from quality.expectations.gold_suite import run_quality_checks, DataQualityError

CFG = {"quality": {"max_null_rate": 0.02, "min_rows_gold": 1, "amount_min": 0}}


def _sales():
    return pd.DataFrame({
        "transaction_id": [1, 2, 3],
        "store_id": [42, 42, 7],
        "transaction_ts": pd.to_datetime(["2026-06-01T18:00", "2026-06-01T19:00", "2026-06-01T12:00"]),
        "item_category": ["pizza", "pizza", "drink"],
        "amount": [8.5, 8.5, 2.0],
    })


def _gold():
    agg = aggregate_sales(_sales())
    store_region = pd.DataFrame({"store_id": [42, 7], "region": ["London", "Leeds"]})
    events = pd.DataFrame({
        "event_date": ["2026-06-01"], "region": ["London"],
        "event_name": ["Cup Final"], "sport": ["football"], "expected_attendance": [80000],
    })
    return build_gold(agg, events, store_region)


def test_gold_join_adds_event_features_with_zero_fill():
    gold = _gold()
    london = gold[gold["store_id"] == 42].iloc[0]
    leeds = gold[gold["store_id"] == 7].iloc[0]
    assert london["has_event"] == 1 and london["pizza_units"] == 2
    assert leeds["has_event"] == 0            # no event -> zero, not null


def test_quality_gate_passes_on_good_gold():
    run_quality_checks(_gold(), CFG)          # should not raise


def test_quality_gate_fails_on_negative_revenue():
    bad = _gold()
    bad.loc[0, "total_revenue"] = -5
    with pytest.raises(DataQualityError):
        run_quality_checks(bad, CFG)
