# What this file does: Explains the pipeline and how to run and verify it.

## airflow-api-to-postgres-demo

A minimal Apache Airflow demo: one DAG that pulls JSON from an API, converts it to CSV, loads it into Postgres, and checks the row count.

## What this pipeline does

1. **Extract** — Downloads JSON from a public API (JSONPlaceholder posts).
2. **Transform** — Converts it to a small CSV with columns: id, userId, title.
3. **Load** — Inserts (or upserts) the rows into a Postgres table `api_posts`.
4. **Check** — Verifies that the table has at least one row (fails the DAG if not).

## How to run

From the project root (this repo):

```bash
docker compose up -d
```

Wait a minute or two for Airflow to start. Then open the Airflow UI:

**http://localhost:8080**

- Username: `admin`  
- Password: `admin`

Find the DAG **simple_api_to_postgres**, turn it **On**, and click **Trigger DAG** (play button) to run it once.

## How to verify

After the DAG has run successfully, check that rows landed in Postgres:

```bash
docker compose exec postgres psql -U airflow -d airflow -c "SELECT COUNT(*) FROM api_posts;"
```

You should see a count of 100 (the API returns 100 posts). To see a few rows:

```bash
docker compose exec postgres psql -U airflow -d airflow -c "SELECT id, user_id, title FROM api_posts LIMIT 5;"
```
