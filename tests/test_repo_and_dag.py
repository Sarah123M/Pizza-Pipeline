"""Repo integrity: the ADF JSON artifacts are valid and consistently wired, and the
DAG imports cleanly with the expected tasks. The DAG portion skips where Airflow / the
Azure provider aren't installed (e.g. a laptop); the ADF-JSON checks always run."""
import json
import pathlib

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
ADF = ROOT / "adf"


# ---- ADF artifact checks (no Airflow needed) --------------------------------
def _load(p):
    with open(p) as f:
        return json.load(f)


def test_all_adf_artifacts_are_valid_json():
    files = list(ADF.rglob("*.json"))
    assert files, "no ADF artifacts found"
    for f in files:
        _load(f)  # raises if malformed


def test_events_pipeline_uses_rest_source_with_pagination():
    pl = _load(ADF / "pipeline" / "pl_ingest_events.json")
    src = pl["properties"]["activities"][0]["typeProperties"]["source"]
    assert src["type"] == "RestSource"
    assert "paginationRules" in src           # pagination handled by ADF, not code


def test_sales_pipeline_globs_all_csvs():
    pl = _load(ADF / "pipeline" / "pl_ingest_sales.json")
    store = pl["properties"]["activities"][0]["typeProperties"]["source"]["storeSettings"]
    assert store["wildcardFileName"] == "*.csv"   # never assume one file


def test_api_key_comes_from_key_vault():
    ls = _load(ADF / "linkedService" / "SportsApi_Rest.json")
    auth = ls["properties"]["typeProperties"]["authHeaders"]["Authorization"]
    assert auth["type"] == "AzureKeyVaultSecret"  # no secret in the artifact


# ---- DAG checks (skip without Airflow) --------------------------------------
def test_dag_imports_and_wires_correctly():
    pytest.importorskip("airflow")
    pytest.importorskip("airflow.providers.microsoft.azure")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(ROOT / "dags"), include_examples=False)
    assert bag.import_errors == {}, bag.import_errors
    dag = bag.get_dag("pizza_demand_pipeline")
    expected = {"wait_for_files", "ingest_events", "ingest_sales",
                "build_silver", "build_gold", "data_quality", "publish"}
    assert expected.issubset({t.task_id for t in dag.tasks})
    dag.test_cycle()
    assert {t.task_id for t in dag.leaves} == {"publish"}
