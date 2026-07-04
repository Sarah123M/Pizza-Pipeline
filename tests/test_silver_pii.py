"""Silver GDPR handling: direct identifiers gone, pseudonymisable ones hashed, dedup works."""
import pandas as pd

from src.transform.silver import apply_pii_policy, build_silver

PII_CFG = {"drop": ["customer_name", "email", "card_number"], "hash": ["customer_id"]}
SALT = "test-salt"


def _raw():
    return pd.DataFrame({
        "transaction_id": [1, 1, 2],
        "store_id": [42, 42, 7],
        "transaction_ts": ["2026-06-01T18:00", "2026-06-01T18:00", "2026-06-01T19:30"],
        "item_category": ["pizza", "pizza", "drink"],
        "amount": [8.50, 8.50, 2.00],
        "customer_name": ["Alice", "Alice", "Bob"],
        "email": ["a@x.com", "a@x.com", "b@x.com"],
        "card_number": ["4111111111111111"] * 3,
        "customer_id": ["cust-1", "cust-1", "cust-2"],
    })


def test_direct_identifiers_are_dropped():
    out = apply_pii_policy(_raw(), PII_CFG, SALT)
    for col in PII_CFG["drop"]:
        assert col not in out.columns


def test_customer_id_is_hashed_not_plaintext():
    out = apply_pii_policy(_raw(), PII_CFG, SALT)
    assert "cust-1" not in set(out["customer_id"])
    assert out["customer_id"].iloc[0] == out["customer_id"].iloc[1]


def test_build_silver_dedupes_and_deidentifies():
    out = build_silver(_raw(), PII_CFG, SALT)
    assert len(out) == 2
    assert "email" not in out.columns
    assert (out["amount"] >= 0).all()
