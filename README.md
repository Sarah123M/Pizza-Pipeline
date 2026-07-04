# Pizza Perfect — Sports-Driven Pizza Demand Pipeline (ADF ingestion)

> Combines a global **sports-events API** with daily **sales files** into one combined,
> columnar **Gold** table for the Data Science team to forecast pizza demand.
>
> **Ingestion is fully Azure Data Factory** — a Copy Activity per source, no bespoke
> ingestion code. Airflow orchestrates; Databricks transforms.

**Stack:** Azure Data Factory · ADLS Gen2 · Delta Lake / Parquet · Databricks · Airflow
**Principle:** *ADF moves data · Airflow orchestrates logic · code only where there's real bespoke logic (transforms, PII, the join).*

---

## Architecture at a glance

```
 SOURCES                 INGEST — Azure Data Factory        LAKEHOUSE (ADLS)        SERVE
 ┌──────────┐   REST     ┌───────────────────────┐   ┌──────────────────────┐  ┌──────────┐
 │ Sports   │──────────▶ │ pl_ingest_events      │──▶│ BRONZE → SILVER → GOLD│─▶│ Synapse  │
 │ Events API│  Copy Act │  (RestSource + pages) │   │ raw     clean   join  │  │ SQL      │
 └──────────┘            └───────────────────────┘   │   ▲ Databricks (PySpark│  └────┬─────┘
 ┌──────────┐   CSV      ┌───────────────────────┐   │     + Delta) transform│       ▼
 │ Sales CSV│──────────▶ │ pl_ingest_sales       │──▶│                       │  ┌──────────┐
 │ (many)   │  Copy Act  │  (wildcard *.csv)     │   └──────────────────────┘  │ Data Sci │
 └──────────┘            └───────────────────────┘                             └──────────┘

 ORCHESTRATION: Airflow (ADF-managed) triggers the ADF pipelines, then runs the
 transforms, a fail-fast data-quality gate, and publish.
 CROSS-CUTTING: Key Vault · Purview + RBAC · Azure Monitor · CI/CD.
```

Both sources are ingested by **ADF Copy Activity**:
- **Events** — a `RestSource` with ADF **pagination rules** (follows the `next_cursor`)
  and **Key Vault** auth. No code.
- **Sales** — a `DelimitedTextSource` with a **wildcard** (`*.csv`) that globs *every*
  file for the date, so row count and file count are decoupled (scales 100k → 1M+).

### The one trade-off (worth knowing)
ADF gives a request interval + retry policy, but **not** adaptive backoff / `Retry-After`
handling. If the API proves aggressively rate-limited, the escape hatch is to wrap *that
one call* in an Azure Function with proper backoff and let ADF/Airflow orchestrate it —
managed-first, code only where the constraint demands it.

---

## Repository layout

```
pizza-perfect-pipeline/
├── README.md
├── requirements.txt
├── config/
│   └── pipeline_config.yaml          # zones, PII policy, quality thresholds
├── adf/                              # Azure Data Factory artifacts (deployable JSON)
│   ├── linkedService/
│   │   ├── KeyVault.json             # secret store
│   │   ├── AdlsGen2.json             # lakehouse (managed-identity auth)
│   │   └── SportsApi_Rest.json       # REST linked service, Key Vault auth header
│   ├── dataset/
│   │   ├── SportsApi_Events.json     # REST resource (paginated)
│   │   ├── Bronze_Events_Json.json   # JSON sink in Bronze
│   │   ├── Sales_Csv.json            # delimited-text source
│   │   └── Bronze_Sales_Csv.json     # delimited-text sink in Bronze
│   ├── pipeline/
│   │   ├── pl_ingest_events.json     # Copy: REST → Bronze (pagination + retry)
│   │   └── pl_ingest_sales.json      # Copy: wildcard *.csv → Bronze (globs all)
│   └── trigger/
│       └── tr_sales_blob_created.json# blob-created event (→ Function → Airflow)
├── dags/
│   └── pizza_demand_dag.py           # triggers ADF pipelines, then transforms
├── src/
│   ├── transform/
│   │   ├── silver.py                 # validate · dedupe · DROP/HASH PII
│   │   └── gold.py                   # aggregate store×day + join events
│   └── common/
│       └── config.py                 # load pipeline_config.yaml
├── quality/
│   └── expectations/
│       └── gold_suite.py             # fail-fast data-quality gate
├── tests/
│   ├── test_silver_pii.py            # PII is dropped / hashed
│   ├── test_gold_and_quality.py      # join correctness + quality gate
│   └── test_repo_and_dag.py          # ADF JSON is valid & wired; DAG integrity
└── .github/workflows/ci.yml          # lint + tests on every commit
```

Note the shape of the repo tells the story: **`/adf` replaced the old ingestion code.**
The only Python left is the transform logic, the quality gate, and the orchestration
glue — exactly the parts with real bespoke logic.

---

## How a day runs

1. Sales CSVs land in `raw/sales/dt=…` (5–8 AM). A blob-created event (Event Grid →
   Function) triggers the Airflow DAG.
2. `ingest_events` and `ingest_sales` **trigger the two ADF pipelines** (in parallel) →
   Bronze, raw and immutable.
3. `build_silver` (Databricks) validates, deduplicates, and **drops/hashes PII**.
4. `build_gold` aggregates sales to store×day and **joins events on date + region**.
5. `data_quality` runs the Gold suite; if it fails, the run stops — `publish` never runs.
6. `publish` exposes Gold to Synapse / Fabric for Data Science.

Everything is **idempotent** (deterministic paths, overwrite writes), so retries,
late files, and backfills are safe.

---

## Running the checks locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install pandas pyarrow PyYAML pytest
pytest -q          # validates ADF JSON + runs transform/quality tests
```

The DAG-integrity test runs in CI (where Airflow + the Azure provider are installed)
and skips cleanly on a laptop.

## Deploying the ADF artifacts

The `/adf` JSON files are standard Data Factory artifacts. Deploy them via the ADF Git
integration, `az datafactory` CLI, or an ARM/Bicep wrapper in CI. Linked-service secrets
resolve from Key Vault at runtime, so nothing sensitive lives in the repo.

---

## Future enhancements
- **Data contracts** on the upstream export to catch schema drift before ingestion.
- **Feature store** so DS reuses event features across models.
- **Streaming** ingest if intra-day stocking decisions become valuable.
- **Cost dashboards + budget alerts** to keep the tight ship tight.
