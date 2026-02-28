# What this file does: Defines one Airflow DAG that fetches JSON from an API, turns it into CSV, loads it into Postgres, then checks the row count.

import csv
import json
from pathlib import Path

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta

# Paths used by all tasks. Data lives in a folder that docker-compose mounts.
DATA_DIR = Path("/opt/airflow/data")
RAW_JSON_PATH = DATA_DIR / "raw_posts.json"
CSV_PATH = DATA_DIR / "posts.csv"

# Default args: run daily, allow one retry after 2 minutes if a task fails.
DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def extract(**context):
    """Task 1: GET the posts API and save the JSON to a file."""
    url = "https://jsonplaceholder.typicode.com/posts"
    response = requests.get(url)
    response.raise_for_status()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with open(RAW_JSON_PATH, "w") as f:
        json.dump(response.json(), f, indent=2)


def transform(**context):
    """Task 2: Read the JSON file and write a small CSV with id, userId, title."""
    with open(RAW_JSON_PATH) as f:
        posts = json.load(f)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with open(CSV_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["id", "userId", "title"])
        writer.writeheader()
        for p in posts:
            writer.writerow({"id": p["id"], "userId": p["userId"], "title": p["title"]})


def load(**context):
    """Task 3: Create the table if needed, then UPSERT rows from the CSV into Postgres."""
    hook = PostgresHook(postgres_conn_id="postgres_default")
    conn = hook.get_conn()
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS api_posts (
            id INT PRIMARY KEY,
            user_id INT,
            title TEXT
        )
    """)
    conn.commit()
    cur.close()
    conn.close()

    rows = []
    with open(CSV_PATH) as f:
        reader = csv.DictReader(f)
        for row in reader:
            # CSV has userId; table has user_id
            rows.append((int(row["id"]), int(row["userId"]), row["title"]))

    hook.insert_rows(
        table="api_posts",
        rows=rows,
        target_fields=["id", "user_id", "title"],
        replace=True,
        replace_index="id",
    )


def check(**context):
    """Task 4: Fail if there are no rows in api_posts."""
    hook = PostgresHook(postgres_conn_id="postgres_default")
    conn = hook.get_conn()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM api_posts")
    count = cur.fetchone()[0]
    cur.close()
    conn.close()
    if count <= 0:
        raise ValueError(f"api_posts has {count} rows; expected at least 1.")


with DAG(
    dag_id="simple_api_to_postgres",
    default_args=DEFAULT_ARGS,
    schedule_interval="@daily",
    catchup=False,
    start_date=datetime(2025, 1, 1),
    tags=["demo", "etl"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )
    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )
    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
    )
    check_task = PythonOperator(
        task_id="check",
        python_callable=check,
    )

    extract_task >> transform_task >> load_task >> check_task
