# NYC Taxi — batch data engineering pipeline

Data Engineering capstone, Skillbox, 2026. A portfolio extraction of an end-to-end batch pipeline for historical NYC taxi trips (2009–2016). The goal is to turn heterogeneous Parquet files into validated analytical tables and business metrics.

## Architecture

Object storage → PySpark schema normalization and quality checks → silver dataset and quarantine → Kimball fact/dimension model → ClickHouse analytical marts. Airflow orchestrates the original cloud workflow, including temporary cluster lifecycle and cleanup. SQL covers table definitions, validation and analytics.

## What the repository demonstrates

- Python: configuration, transforms, profiling, validation and jobs.
- PySpark: batch transformations, schema normalization and data quality rules.
- Airflow: orchestration examples and preflight checks.
- SQL and ClickHouse: DDL, validation, analytical and business queries.
- Data quality: explicit quality thresholds, accepted/rejected records and quarantine.

## Verification

The December 2026 local review recorded 30 passing unit tests and generation/readback of a 16-row synthetic Parquet fixture. This validates the local components, not the full cloud system.

The original August 13, 2026 course run is documented in the project's historical final-run report and curator submission notes: 800 source files; 1,382,375,998 rows read; 1,328,107,315 accepted; 54,268,683 rejected (3.93%, below the 10% threshold); 10/10 Airflow tasks successful; nine non-empty marts. These are historical reported results, not a new independent full-cloud benchmark. The screenshots referenced by the evidence matrix are not included in this extract.

## Run the local checks

Python 3.11+:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
python scripts/build_fixture.py
python -m pytest -q tests/unit
```

The synthetic fixture requires no real taxi dataset or cloud credentials. The example DAGs are not meant to be deployed as-is: running them in a configured cloud environment can create billable resources.

## Scope

This is an educational portfolio project, not a production service. Real datasets, credentials, infrastructure state, private archives and course materials are intentionally excluded. The repository contains the author’s own code for portfolio review; it does not redistribute third-party data or teaching materials.
