"""Airflow DAG that orchestrates the medallion pipeline."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

os.environ.setdefault("PYTHONFAULTHANDLER", "1")
os.environ.setdefault("no_proxy", "*")
os.environ.setdefault("OBJC_DISABLE_INITIALIZE_FORK_SAFETY", "YES")

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

# pylint: disable=import-error,wrong-import-position


BASE_DIR = Path(__file__).resolve().parents[1]
if str(BASE_DIR) not in sys.path:
    sys.path.append(str(BASE_DIR))

from include.transformations import (
    clean_daily_transactions,
)  # pylint: disable=wrong-import-position

RAW_DIR = BASE_DIR / "data/raw"
CLEAN_DIR = BASE_DIR / "data/clean"
QUALITY_DIR = BASE_DIR / "data/quality"
DBT_DIR = BASE_DIR / "dbt"
PROFILES_DIR = BASE_DIR / "profiles"
WAREHOUSE_PATH = BASE_DIR / "warehouse/medallion.duckdb"

default_args = {
    "owner": "airflow",
    "depends_on_past": True,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 48,  # reintenta durante 48 ciclos (24 horas)
    "retry_delay": timedelta(minutes=30),  # cada 30 min
}


def _build_env(ds_nodash: str) -> dict[str, str]:
    """Build environment variables needed by dbt commands."""
    env = os.environ.copy()
    env.update(
        {
            "DBT_PROFILES_DIR": str(PROFILES_DIR),
            "CLEAN_DIR": str(CLEAN_DIR),
            "DS_NODASH": ds_nodash,
            "DUCKDB_PATH": str(WAREHOUSE_PATH),
            # Ayuda a obtener tracebacks completos y evitar problemas de proxy en macOS
            "PYTHONFAULTHANDLER": "1",
            "no_proxy": "*",
            "OBJC_DISABLE_INITIALIZE_FORK_SAFETY": "YES",
        }
    )
    return env


def _run_dbt_command(command: str, ds_nodash: str) -> subprocess.CompletedProcess:
    """Execute a dbt command and return the completed process."""
    env = _build_env(ds_nodash)
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "dbt.cli.main",
            command,
            "--project-dir",
            str(DBT_DIR),
            "--threads",
            "1",
        ],
        cwd=DBT_DIR,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _parse_execution_date(execution_date: object) -> date:
    """Coerce Airflow-rendered execution_date into a date object."""
    if isinstance(execution_date, datetime):
        return execution_date.date()
    if isinstance(execution_date, date):
        return execution_date
    return datetime.fromisoformat(str(execution_date)).date()


def clean_bronze_layer(execution_date: object) -> Path:
    """Bronze stage: clean the raw CSV for the given execution date."""
    parsed_date = _parse_execution_date(execution_date)
    return clean_daily_transactions(
        execution_date=parsed_date,
        raw_dir=RAW_DIR,
        clean_dir=CLEAN_DIR,
    ).as_posix()


def silver_stage(ds_nodash: str):
    """Silver stage: run dbt models."""
    result = _run_dbt_command("run", ds_nodash)
    if result.returncode != 0:
        raise AirflowException(f"dbt run failed: {result.stderr}")


def gold_stage(ds_nodash: str):
    """Gold stage: run dbt tests and persist results."""
    result = _run_dbt_command("test", ds_nodash)

    output_path = QUALITY_DIR / f"dq_results_{ds_nodash}.json"
    output_path.write_text(
        json.dumps(
            {
                "ds_nodash": ds_nodash,
                "status": "passed" if result.returncode == 0 else "failed",
                "stdout": result.stdout,
                "stderr": result.stderr,
            },
            indent=2,
        )
    )

    if result.returncode != 0:
        raise AirflowException(f"dbt test failed: {result.stderr}")


def build_dag() -> DAG:
    """Construct the medallion pipeline DAG with bronze/silver/gold tasks."""
    with DAG(
        description="Bronze/Silver/Gold medallion demo with pandas, dbt, and DuckDB",
        dag_id="medallion_pipeline",
        default_args=default_args,
        schedule="0 6 * * *",
        start_date=pendulum.datetime(2025, 12, 1, tz="UTC"),
        catchup=True,
        max_active_runs=1,
    ) as medallion_dag:

        # -------------------------
        # Bronze Task
        # -------------------------
        bronze_clean = PythonOperator(
            task_id="bronze_clean",
            python_callable=clean_bronze_layer,
            op_kwargs={"execution_date": "{{ ds }}"},
            retries=48,  # si falta el archivo → reintenta 24 horas
            retry_delay=timedelta(minutes=30),
        )

        # -------------------------
        # Silver Task
        # -------------------------
        silver_dbt_run = PythonOperator(
            task_id="silver_dbt_run",
            python_callable=silver_stage,
            op_kwargs={"ds_nodash": "{{ ds_nodash }}"},
        )

        # -------------------------
        # Gold Task
        # -------------------------
        gold_dbt_tests = PythonOperator(
            task_id="gold_dbt_tests",
            python_callable=gold_stage,
            op_kwargs={"ds_nodash": "{{ ds_nodash }}"},
        )

        # Orden del pipeline
        bronze_clean >> silver_dbt_run >> gold_dbt_tests

    return medallion_dag


dag = build_dag()
