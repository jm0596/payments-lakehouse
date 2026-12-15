# Payments Lakehouse

An end-to-end Databricks project built around one story: a payment gateway outage.
On 12 Nov 2026 the main gateway (`atlas_pay`) fails about 60% of payments for five hours.
The project lets you trace that outage from raw files to a dashboard showing what it cost
and which enterprise customers it hit.

| Layer | What it is |
|---|---|
| Source data | Synthetic orders, payments, customers and products written as JSON/CSV files to a Unity Catalog volume ([src/data_gen](src/data_gen/generate.py)) |
| Bronze | Auto Loader streaming tables, one per source |
| Silver | Cleaned, de-duplicated tables with data-quality expectations; customer history as SCD Type 2 |
| Gold | Order fact, daily sales, hourly gateway health, per-customer outage impact |
| Semantic | Governed metric view `payment_metrics` ([src/semantic](src/semantic/payment_metrics.metric_view.sql)) |
| Dashboard | AI/BI dashboard *Payments Performance* ([src/dashboards](src/dashboards/payment_outage.lvdash.json)) |

Everything is deployed as one [Declarative Automation Bundle](https://docs.databricks.com/dev-tools/bundles/)
(`databricks.yml` + `resources/`), runs on serverless compute, and has `dev` and `prod` targets.

## Prerequisites

- A Databricks workspace with Unity Catalog and serverless compute
- A serverless SQL warehouse (default name: `Serverless Starter Warehouse`)
- Permission to create a catalog, or an existing catalog you can create schemas in
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install) v1.0 or later
- [uv](https://docs.astral.sh/uv/) and Python 3.12 (for the data generator)

## Setup

1. **Log in** with the CLI. This stores the workspace URL and credentials in your local
   `~/.databrickscfg`, never in this repo:

   ```bash
   databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile DEFAULT
   ```

   Use another profile name if you like, and pass it as `--profile <name>` in every command below.

2. **Create the catalog** (skip if you will use an existing one). Run this in the SQL editor:

   ```sql
   CREATE CATALOG IF NOT EXISTS payments;
   ```

3. **Create the Python environment** for the generator:

   ```bash
   uv venv --python 3.12
   uv pip install -r pyproject.toml
   ```

## Run it

```bash
# 1. Generate 60 days of source data (creates the base schema and the raw_data volume)
.venv/bin/python src/data_gen/generate.py --mode history --profile DEFAULT
#    On Windows: .venv\Scripts\python.exe src\data_gen\generate.py --mode history --profile DEFAULT

# 2. Deploy the bundle (schemas, pipeline, jobs, dashboard) to dev
databricks bundle validate --strict --profile DEFAULT
databricks bundle deploy -t dev --profile DEFAULT

# 3. Load bronze -> silver -> gold
databricks bundle run payments_lakehouse_refresh -t dev --profile DEFAULT

# 4. Create the metric view
databricks bundle run payments_lakehouse_semantic_layer -t dev --profile DEFAULT
```

Then open **Dashboards → Payments Performance (dev)** in the workspace.

To simulate a new day arriving, add it and re-run the refresh job. Only the new files are ingested:

```bash
.venv/bin/python src/data_gen/generate.py --mode add-day --date 2026-11-30 --profile DEFAULT
databricks bundle run payments_lakehouse_refresh -t dev --profile DEFAULT
```

## Configuration

Nothing workspace-specific is stored in the repo. At deploy time the bundle takes:

| Variable | Default | Override |
|---|---|---|
| `catalog` | `payments` (`payments_prod` in prod) | `--var catalog=my_catalog` |
| `base_schema` | `payments_lake` | `--var base_schema=my_schema` |
| `warehouse_name` | `Serverless Starter Warehouse` (its ID is looked up by name) | `--var "warehouse_name=My Warehouse"` |
| `alert_email` | the user running the deploy | `--var alert_email=team@example.com` |

If you change the catalog or schema, pass the same values to the generator
(`--catalog`, `--schema`).

To keep overrides out of the command line, put them in
`.databricks/bundle/<target>/variable-overrides.json` (ignored by git):

```json
{ "catalog": "my_catalog", "alert_email": "team@example.com" }
```

**Prod:** create the `payments_prod` catalog and generate data into it
(`--catalog payments_prod`) before the first `databricks bundle deploy -t prod`.

## Notes

- Jobs run on demand only (no schedules) and email `alert_email` on failure.
- Data quality is enforced by pipeline expectations on the bronze → silver load.
  An update fails if more than 2% of orders are lost between bronze and silver.
- The dashboard is published with each viewer's own permissions. Viewers need
  `SELECT` on the gold schema and access to the warehouse.
- All data is synthetic (generated with Faker); no real people or payments.
- [PROJECT.md](PROJECT.md) is the original brief; [docs/data_profile.md](docs/data_profile.md)
  profiles the generated data.
