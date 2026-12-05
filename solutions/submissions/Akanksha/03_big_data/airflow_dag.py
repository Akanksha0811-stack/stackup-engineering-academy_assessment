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
        each and RAISES a ValueError (DataQualityGateFailure) when a blocking check fails - e.g.
        completeness < 80% on a key column. Default trigger rules mean nothing downstream runs.
        A gate failure is not retried (the data would not change); retries=2 applies to other errors.
  3.3e  generate_pipeline_report pulls the XComs and writes
        outputs/pipeline_report_<execution_date>.txt

transform_and_enrich runs the clean-stage gate and then writes the clean files and
pipeline_summary.txt (with DQ results and execution time) to a run-specific staging folder,
outputs/_staging/<run_id>/; load_to_output only moves them into outputs/. So the files that land
are exactly the data that passed the gate.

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
import functools
import logging
import os
import re
import sys
import time
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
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


class DataQualityGateFailure(AirflowFailException, ValueError):
    """A blocking data-quality failure.

    It is a ValueError, as the brief requires for the gate, and also an AirflowFailException:
    the data is unchanged on a retry, so retrying would only fail again after 2 x 5 minutes.
    Failing at once marks the task FAILED (not UP_FOR_RETRY) and downstream tasks become
    UPSTREAM_FAILED. The retries=2 in default_args still apply to every other kind of error.
    """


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
    employees = etl.clean_employees(raw["employees"], projects=raw["projects"], transactions=raw["transactions"])
    transactions = etl.enrich_transactions(raw["transactions"], projects, employees)
    history = etl.clean_salary_history(raw["employees_salary_history"])
    return {"projects": projects, "employees": employees, "transactions": transactions,
            "employees_salary_history": history}


def _run_gate(tables, stage):
    """Run run_data_quality_checks() on every dataset, write the reports, then enforce the gate."""
    results = {name: etl.run_data_quality_checks(df, name, tables=tables, stage=stage) for name, df in tables.items()}
    etl.dq.write_reports(results, OUTPUT_DIR)
    try:
        etl.dq.enforce_gate(results)  # raises DataQualityGateError(ValueError) on any blocking failure
    except etl.DataQualityGateError as exc:
        raise DataQualityGateFailure(str(exc)) from exc
    return results


def _summarise(results):
    return {name: {"checks_run": r["checks_run"], "checks_passed": r["checks_passed"],
                   "checks_failed": r["checks_failed"], "blocking_failures": r["blocking_failures"],
                   "gate_passed": not r["blocking_failures"]}
            for name, r in results.items()}


def _timed(task):
    """Record how long a task's work took (XCom 'seconds'); the summary adds them up along the critical path."""
    @functools.wraps(task)
    def wrapper(**context):
        started = time.time()
        try:
            return task(**context)
        finally:
            context["ti"].xcom_push(key="seconds", value=round(time.time() - started, 2))
    return wrapper


def _staging_dir(context):
    """Run-specific folder inside OUTPUT_DIR (same filesystem, so a move is a rename)."""
    run = re.sub(r"[^A-Za-z0-9_.-]", "_", context["run_id"])  # run ids contain ':' and '+'
    return os.path.join(OUTPUT_DIR, "_staging", run)


def alert_on_failure(context):
    """Failure alert (3.3d): a structured ERROR log line. docker-compose.yml configures no SMTP,
    so an e-mail alert would silently do nothing; this callback is where a mail/Slack call goes."""
    ti = context["task_instance"]
    logger.error("ALERT: task '%s' of DAG '%s' FAILED (run_id=%s, try %s) - %s",
                 ti.task_id, ti.dag_id, context["run_id"], ti.try_number, context.get("exception"))


# ------------------------------------------------------------------ tasks
@_timed
def extract_projects(**context):
    df = etl.load_projects(os.path.join(DATA_DIR, "projects.csv"))
    context["ti"].xcom_push(key="projects_raw_count", value=len(df))
    logger.info("Extracted %d project rows", len(df))


@_timed
def extract_employees(**context):
    df = etl.load_employees(os.path.join(DATA_DIR, "employees.csv"))
    context["ti"].xcom_push(key="employees_raw_count", value=len(df))
    logger.info("Extracted %d employee rows", len(df))


@_timed
def extract_transactions(**context):
    df = etl.load_transactions(os.path.join(DATA_DIR, "transactions.json"))
    context["ti"].xcom_push(key="transactions_raw_count", value=len(df))
    logger.info("Extracted %d transaction rows", len(df))


@_timed
def validate_data_quality(**context):
    """DQ GATE. Raises DataQualityGateFailure (a ValueError) -> task FAILED, no retry, downstream tasks do not run."""
    raw = _load_raw()
    context["ti"].xcom_push(key="history_raw_count", value=len(raw["employees_salary_history"]))
    results = _run_gate(raw, stage="raw")
    summary = _summarise(results)
    context["ti"].xcom_push(key="dq_raw_summary", value=summary)
    logger.info("DQ gate passed: %s", summary)


def transform_and_enrich(**context):
    """Clean, enrich, run the clean-stage gate, and only THEN write the outputs - into a staging folder.

    What is staged is exactly what passed the gate; load_to_output() only moves it into place.
    """
    started = time.time()
    ti = context["ti"]
    raw = _load_raw()
    clean = _build_clean(raw)
    results = _run_gate(clean, stage="clean")  # what cleaning should have fixed must now pass
    counts = {name: len(df) for name, df in clean.items()}
    dq_clean = _summarise(results)
    ti.xcom_push(key="clean_counts", value=counts)
    ti.xcom_push(key="dq_clean_summary", value=dq_clean)

    # Execution time = the critical path of task run times: slowest extract + gate + this task so far.
    seconds = lambda task: float(ti.xcom_pull(key="seconds", task_ids=task) or 0)  # noqa: E731
    elapsed = (max(seconds(t) for t in ("extract_projects", "extract_employees", "extract_transactions"))
               + seconds("validate_data_quality") + (time.time() - started))

    staging = _staging_dir(context)
    staged = etl.write_outputs(clean["projects"], clean["employees"], clean["transactions"],
                               elapsed_seconds=elapsed,
                               dq_summaries={"raw": ti.xcom_pull(key="dq_raw_summary", task_ids="validate_data_quality"),
                                             "clean": dq_clean},
                               raw_counts={k: len(v) for k, v in raw.items()},
                               salary_history=clean["employees_salary_history"], output_dir=staging)
    ti.xcom_push(key="staged_files", value=staged)
    logger.info("Transformed and enriched: %s (staged in %s)", counts, staging)


def load_to_output(**context):
    """Move the staged files (the data that passed the gate) into OUTPUT_DIR. Safe to retry."""
    ti = context["ti"]
    staged = ti.xcom_pull(key="staged_files", task_ids="transform_and_enrich") or []
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    files = []
    for path in staged:
        dest = os.path.join(OUTPUT_DIR, os.path.basename(path))
        if os.path.exists(path):
            os.replace(path, dest)          # same filesystem: an atomic rename
        elif not os.path.exists(dest):
            raise FileNotFoundError("neither the staged file nor the output exists: %s" % path)
        files.append(dest)
    for folder in {os.path.dirname(p) for p in staged}:   # remove the empty staging folder (and _staging if empty)
        for d in (folder, os.path.dirname(folder)):
            try:
                os.rmdir(d)
            except OSError:
                pass
    ti.xcom_push(key="files_written", value=files)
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
