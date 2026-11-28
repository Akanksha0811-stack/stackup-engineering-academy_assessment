"""
Presight - Task 3.3: Airflow DAG that orchestrates the BATCH ETL pipeline.
Author: Akanksha Shreya

Follows tasks/03_big_data/INSTRUCTIONS.md section 3.3:

  3.3a  dag_id=presight_etl_pipeline | daily 06:00 Asia/Dubai (UTC+4) | catchup=False |
        max_active_runs=1 | retries=2, retry_delay=5 min | tags presight/etl/assessment
  3.3b  tasks: extract_projects, extract_employees, extract_transactions (push row counts),
        validate_data_quality (DQ gate), transform_and_enrich, load_to_output,
        generate_pipeline_report
  3.3c  start -> [3 extracts in parallel] -> validate_data_quality -> transform_and_enrich
        -> load_to_output -> generate_pipeline_report -> end
  3.3d  validate_data_quality reloads all three datasets, runs run_data_quality_checks() on
        each and RAISES ValueError (DataQualityGateError) when a blocking check fails - e.g.
        completeness < 80% on a key column. Default trigger rules mean nothing downstream runs.
  3.3e  generate_pipeline_report pulls the XComs and writes
        outputs/pipeline_report_<execution_date>.txt

An earlier version of this file orchestrated the event-stream data with a check that could not
fail and no schedule. This version orchestrates the batch ETL from Task 2.2, reusing the exact
functions in 01_foundations/etl_pipeline.py and the config-driven DQ framework in
04_infrastructure/ - there is no second copy of the logic to drift.

Deployment (nothing in starter_files/ is touched): docker-compose.override.yml mounts
  03_big_data      -> /opt/airflow/dags      (this file)
  01_foundations   -> /opt/airflow/etl_lib   (etl_pipeline.py)
  04_infrastructure-> /opt/airflow/dq_lib    (dq_framework.py + dq_config.yaml)
and datasets/ and outputs/ are already mounted by docker-compose.yml.

    docker compose up -d
    docker exec presight-airflow-scheduler airflow dags trigger presight_etl_pipeline
    open http://localhost:8081  (admin / admin)

Written for Python 3.8 / Airflow 2.7 (the version in docker-compose.yml).
"""
import logging
import os
import sys
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

# datasets/ and outputs/ are bind-mounted by docker-compose.yml. etl_pipeline reads these at import.
os.environ.setdefault("DATA_DIR", "/opt/airflow/datasets")
os.environ.setdefault("OUTPUT_DIR", "/opt/airflow/outputs")

for _lib in (os.environ.get("ETL_LIB_DIR", "/opt/airflow/etl_lib"),
             os.environ.get("DQ_FRAMEWORK_DIR", "/opt/airflow/dq_lib")):
    if os.path.isdir(_lib) and _lib not in sys.path:
        sys.path.insert(0, _lib)

import etl_pipeline as etl  # noqa: E402  (the Task 2.2 pipeline: one implementation, two entry points)

DATA_DIR = etl.DATA_DIR
OUTPUT_DIR = etl.OUTPUT_DIR
DUBAI = pendulum.timezone("Asia/Dubai")


# ------------------------------------------------------------------ helpers
def _load_raw():
    """Reload the source datasets (tasks do not share Python objects, only small XCom values).

    The three extract_* tasks are the ones the brief specifies; the salary-history change log is
    loaded here as well because the DQ gate covers all four datasets.
    """
    return {
        "projects": etl.load_projects(os.path.join(DATA_DIR, "projects.csv")),
        "employees": etl.load_employees(os.path.join(DATA_DIR, "employees.csv")),
        "transactions": etl.load_transactions(os.path.join(DATA_DIR, "transactions.json")),
        "employees_salary_history": etl.load_salary_history(os.path.join(DATA_DIR, "employees_salary_history.csv")),
    }


def _build_clean(raw):
    projects = etl.transform_projects(raw["projects"])
    employees = etl.clean_employees(raw["employees"])
    transactions = etl.enrich_transactions(raw["transactions"], projects, employees)
    history = etl.clean_salary_history(raw["employees_salary_history"])
    return {"projects": projects, "employees": employees, "transactions": transactions,
            "employees_salary_history": history}


def _run_gate(tables, stage):
    """Run run_data_quality_checks() on every dataset, write the reports, then enforce the gate."""
    results = {name: etl.run_data_quality_checks(df, name, tables=tables, stage=stage) for name, df in tables.items()}
    etl.dq.write_reports(results, OUTPUT_DIR)
    etl.dq.enforce_gate(results)  # raises DataQualityGateError(ValueError) on any blocking failure
    return results


def _summarise(results):
    return {name: {"checks_run": r["checks_run"], "checks_passed": r["checks_passed"],
                   "checks_failed": r["checks_failed"], "blocking_failures": r["blocking_failures"]}
            for name, r in results.items()}


def alert_on_failure(context):
    """Failure alert (3.3d): a structured ERROR log line. docker-compose.yml configures no SMTP,
    so an e-mail alert would silently do nothing; this callback is where a mail/Slack call goes."""
    ti = context["task_instance"]
    logger.error("ALERT: task '%s' of DAG '%s' FAILED (run_id=%s, try %s) - %s",
                 ti.task_id, ti.dag_id, context["run_id"], ti.try_number, context.get("exception"))


# ------------------------------------------------------------------ tasks
def extract_projects(**context):
    df = etl.load_projects(os.path.join(DATA_DIR, "projects.csv"))
    context["ti"].xcom_push(key="projects_raw_count", value=len(df))
    logger.info("Extracted %d project rows", len(df))


def extract_employees(**context):
    df = etl.load_employees(os.path.join(DATA_DIR, "employees.csv"))
    context["ti"].xcom_push(key="employees_raw_count", value=len(df))
    logger.info("Extracted %d employee rows", len(df))


def extract_transactions(**context):
    df = etl.load_transactions(os.path.join(DATA_DIR, "transactions.json"))
    context["ti"].xcom_push(key="transactions_raw_count", value=len(df))
    logger.info("Extracted %d transaction rows", len(df))


def validate_data_quality(**context):
    """DQ GATE. Raises ValueError (DataQualityGateError) -> task fails -> downstream tasks do not run."""
    raw = _load_raw()
    context["ti"].xcom_push(key="history_raw_count", value=len(raw["employees_salary_history"]))
    results = _run_gate(raw, stage="raw")
    summary = _summarise(results)
    context["ti"].xcom_push(key="dq_raw_summary", value=summary)
    logger.info("DQ gate passed: %s", summary)


def transform_and_enrich(**context):
    clean = _build_clean(_load_raw())
    results = _run_gate(clean, stage="clean")  # what cleaning should have fixed must now pass
    counts = {name: len(df) for name, df in clean.items()}
    context["ti"].xcom_push(key="clean_counts", value=counts)
    context["ti"].xcom_push(key="dq_clean_summary", value=_summarise(results))
    logger.info("Transformed and enriched: %s", counts)


def load_to_output(**context):
    raw = _load_raw()
    clean = _build_clean(raw)
    files = etl.write_outputs(clean["projects"], clean["employees"], clean["transactions"],
                              raw_counts={k: len(v) for k, v in raw.items()},
                              salary_history=clean["employees_salary_history"])
    context["ti"].xcom_push(key="files_written", value=files)
    for path in files:
        logger.info("Wrote %s", path)


def generate_pipeline_report(**context):
    ti = context["ti"]
    pull = lambda key, task: ti.xcom_pull(key=key, task_ids=task)  # noqa: E731
    raw_counts = {n: pull("%s_raw_count" % n, "extract_%s" % n) for n in ("projects", "employees", "transactions")}
    raw_counts["employees_salary_history"] = pull("history_raw_count", "validate_data_quality")
    clean_counts = pull("clean_counts", "transform_and_enrich") or {}
    dq_raw = pull("dq_raw_summary", "validate_data_quality") or {}
    dq_clean = pull("dq_clean_summary", "transform_and_enrich") or {}
    files = pull("files_written", "load_to_output") or []

    run_stamp = context["logical_date"].strftime("%Y%m%dT%H%M%S")
    path = os.path.join(OUTPUT_DIR, "pipeline_report_%s.txt" % run_stamp)
    lines = ["Presight ETL pipeline report", "run_id: %s" % context["run_id"],
             "execution_date: %s" % context["logical_date"].isoformat(), "", "Row counts (raw -> clean)"]
    for name in ("projects", "employees", "transactions", "employees_salary_history"):
        lines.append("  %-25s %s -> %s" % (name, raw_counts.get(name), clean_counts.get(name)))
    for title, summary in (("Data quality - raw stage", dq_raw), ("Data quality - clean stage", dq_clean)):
        lines += ["", title]
        for name, s in summary.items():
            lines.append("  %-25s checks=%d passed=%d failed=%d blocking=%s" % (
                name, s["checks_run"], s["checks_passed"], s["checks_failed"], s["blocking_failures"] or "none"))
    lines += ["", "Files written"] + ["  %s" % f for f in files]
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    logger.info("Pipeline report written to %s", path)


# ------------------------------------------------------------------ DAG (3.3a / 3.3c)
default_args = {
    "owner": "akanksha",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="presight_etl_pipeline",
    description="Daily batch ETL (projects, employees, transactions) with a data-quality gate",
    default_args=default_args,
    schedule="0 6 * * *",                                   # every day at 06:00 ...
    start_date=pendulum.datetime(2025, 1, 1, tz=DUBAI),    # ... in Asia/Dubai (UTC+4)
    catchup=False,
    max_active_runs=1,
    tags=["presight", "etl", "assessment"],
) as dag:

    start = EmptyOperator(task_id="start")
    t_projects = PythonOperator(task_id="extract_projects", python_callable=extract_projects)
    t_employees = PythonOperator(task_id="extract_employees", python_callable=extract_employees)
    t_transactions = PythonOperator(task_id="extract_transactions", python_callable=extract_transactions)
    t_dq = PythonOperator(task_id="validate_data_quality", python_callable=validate_data_quality)
    t_transform = PythonOperator(task_id="transform_and_enrich", python_callable=transform_and_enrich)
    t_load = PythonOperator(task_id="load_to_output", python_callable=load_to_output)
    t_report = PythonOperator(task_id="generate_pipeline_report", python_callable=generate_pipeline_report)
    end = EmptyOperator(task_id="end")

    start >> [t_projects, t_employees, t_transactions] >> t_dq >> t_transform >> t_load >> t_report >> end
