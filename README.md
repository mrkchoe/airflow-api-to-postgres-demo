# airflow-api-to-postgres-demo

A containerized data pipeline that extracts JSON from a public API, transforms it to tabular form, loads it into Postgres, and validates the result. Built with Apache Airflow for orchestration and runnable via Docker Compose.

---

## Pipeline Overview

The DAG implements an **ETL flow with validation**:

| Step | Task | Description |
|------|------|-------------|
| **Extract** | `extract` | GET `https://jsonplaceholder.typicode.com/posts`; persist response as `/opt/airflow/data/raw_posts.json`. |
| **Transform** | `transform` | Read JSON; write CSV to `/opt/airflow/data/posts.csv` with columns `id`, `userId`, `title`. |
| **Load** | `load` | Create table `api_posts(id, user_id, title)` if not exists; upsert rows from CSV (idempotent reruns). |
| **Validate** | `check` | `SELECT COUNT(*) FROM api_posts`; fail the DAG if count is 0. |

**Data engineering concepts in use:**

- **Orchestration** — Airflow schedules and runs the workflow; tasks are defined as a single DAG.
- **DAG design** — One DAG, four tasks in a linear chain: `extract → transform → load → check`.
- **Task dependencies** — Enforced via `extract_task >> transform_task >> load_task >> check_task`.
- **Idempotent loads** — Load uses upsert (Postgres `ON CONFLICT`), so re-runs do not duplicate data.
- **Reproducibility** — Same code and schedule produce the same result; inputs and outputs are on mounted volumes.
- **Containerized infrastructure** — Airflow and Postgres run in containers; DAG and data paths are fixed under `/opt/airflow`.

---

## Design Decisions

**Why Airflow** — Provides a single place to define schedules, retries, and task order. The DAG is explicit and auditable; the UI supports ad-hoc runs and inspection of runs and logs.

**Why Docker Compose** — One file brings up Postgres and Airflow (scheduler + webserver) with the right env and mounts. No local Python or Airflow install required; same setup on any host.

**Why Postgres** — Acts as Airflow’s metadata store and as the pipeline’s target database. One Postgres service keeps the demo simple; in production you would typically separate Airflow metadata from application data.

---

## Setup and Run

**Prerequisites:** Docker and Docker Compose.

From the repo root:

```bash
docker compose up -d
```

Wait 1–2 minutes for Airflow to initialize. Open the UI at **http://localhost:8080** (login: `admin` / `admin`).

Enable the DAG **simple_api_to_postgres**, then trigger it from the UI (Trigger DAG).

---

## Verify

After a successful run, confirm rows in Postgres:

```bash
docker compose exec postgres psql -U airflow -d airflow -c "SELECT COUNT(*) FROM api_posts;"
```

Expected: 100 rows (API returns 100 posts). Sample rows:

```bash
docker compose exec postgres psql -U airflow -d airflow -c "SELECT id, user_id, title FROM api_posts LIMIT 5;"
```

---

## Production Extensions

Not implemented here; realistic next steps for a production pipeline:

- **Incremental loads** — Use bookmarks or high-water marks (e.g. `max(id)`) to fetch only new or changed records instead of full refresh.
- **Retries and failure handling** — The DAG uses `retries=1` and `retry_delay`; extend with alerting (e.g. Slack/email on failure) and clearer failure semantics.
- **Logging and monitoring** — Send task logs to a central store; add metrics (e.g. rows loaded, duration) and dashboards.
- **Data quality checks** — Beyond row count: null checks, schema checks, or integration with Great Expectations / dbt tests.
- **Environment separation** — Separate dev/staging/prod Airflow instances and databases; use Airflow Variables or secrets for config.
- **Cloud deployment** — Run Airflow on managed services (e.g. AWS MWAA, GCP Composer) and point the DAG at cloud-hosted Postgres or a warehouse (Snowflake, BigQuery, etc.).

---

## Repo Layout

```
docker-compose.yml    # Postgres + Airflow (init, webserver, scheduler)
requirements.txt     # Python deps (e.g. requests; also set in compose)
README.md            # This file
dags/
  simple_api_to_postgres.py   # Single DAG: extract, transform, load, check
```

Data is written under `./data` (mounted as `/opt/airflow/data` in the Airflow containers).
