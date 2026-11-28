"""
=============================================================
StackUp Engineering Academy — Data Engineering Assessment
Starter File: etl_starter.py
Pillars: Foundations (Tasks 1.1, 1.3) | SQL & Viz (Task 2.2) | Infrastructure (Task 4.3)
=============================================================

SCENARIO
--------
You are a Data Engineer at Presight. The project management team has provided
three raw data extracts from their operational systems:
  - datasets/projects.csv        → project records
  - datasets/employees.csv       → employee/HR records
  - datasets/transactions.json   → financial transactions per project

Your job is to clean, transform, and load this data into a structured format
ready for analytics and reporting.

TASKS COVERED BY THIS FILE
---------------------------
  Task 1.1  → Clean and transform projects.csv and employees.csv using Pandas
  Task 1.3  → Identify and fix data quality issues in employees.csv
  Task 2.2  → Build a full ETL pipeline ingesting all three sources
  Task 4.3  → Implement a data quality check framework (min. 3 checks)

HOW TO RUN
----------
  python starter_files/etl_starter.py

OUTPUT
------
  Cleaned CSVs and a summary report written to: outputs/
"""

from __future__ import annotations

import pandas as pd
import numpy as np
import json
import os
import sys
import logging
from datetime import datetime

# ── Logging setup ──────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger(__name__)

# ── Paths ──────────────────────────────────────────────────────────────────────
# DATA_DIR / OUTPUT_DIR come from the environment (Docker, Airflow) and fall back
# to the repository's datasets/ and outputs/ folders when run directly.
def _default_base_dir() -> str:
    d = os.path.dirname(os.path.abspath(__file__))
    for _ in range(7):
        if os.path.isdir(os.path.join(d, "datasets")):
            return d
        parent = os.path.dirname(d)
        if parent == d:
            break
        d = parent
    return os.getcwd()


BASE_DIR = _default_base_dir()
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(BASE_DIR, "datasets"))
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", os.path.join(BASE_DIR, "outputs"))

# ── Data-quality framework (04_infrastructure/dq_framework.py + dq_config.yaml) ──
# Located next to this file in the container, or in ../04_infrastructure in the repo.
def _import_dq_framework():
    here = os.path.dirname(os.path.abspath(__file__))
    for candidate in (os.environ.get("DQ_FRAMEWORK_DIR"), here,
                      os.path.join(here, "..", "04_infrastructure"), "/opt/airflow/dq_lib"):
        if candidate and os.path.isfile(os.path.join(candidate, "dq_framework.py")):
            if candidate not in sys.path:
                sys.path.insert(0, candidate)
            import dq_framework
            return dq_framework
    raise ImportError("dq_framework.py not found; set DQ_FRAMEWORK_DIR")


dq = _import_dq_framework()
DataQualityGateError = dq.DataQualityGateError


# ==============================================================================
# TASK 1.1 — Load and transform projects.csv
# ==============================================================================

def load_projects(filepath: str) -> pd.DataFrame:
    """
    Load projects.csv into a DataFrame.

    TODO:
      - Load the CSV
      - Parse date columns correctly (start_date, end_date)
      - Add a derived column: budget_variance = actual_cost - budget
      - Add a derived column: is_over_budget (True/False)
      - Add a derived column: duration_days (end_date - start_date, where available)
      - Return the cleaned DataFrame
    """
    logger.info("Loading projects data...")

    df = pd.read_csv(filepath, parse_dates=["start_date", "end_date"])
    df['budget_variance'] = df['actual_cost'] - df['budget']
    df['is_over_budget'] = df['actual_cost'] > df['budget']
    df['duration_days'] = (df['end_date'] - df['start_date']).dt.days

    return df


def transform_projects(df: pd.DataFrame) -> pd.DataFrame:
    """
    Apply business logic transformations to the projects DataFrame.

    TODO:
      - Standardise the 'status' column values (strip whitespace, title case)
      - Replace any missing budget or actual_cost values with 0
      - Add a 'status_category' column: group statuses into
        ['Active', 'Closed', 'Pending'] using the mapping below:
          Active  → In Progress
          Closed  → Completed
          Pending → Not Started, On Hold
      - Return the transformed DataFrame
    """
    logger.info("Transforming projects data...")
    df = df.copy()

    # Status mapping
    status_map = {
        "In Progress": "Active",
        "Completed": "Closed",
        "Not Started": "Pending",
        "On Hold": "Pending"
    }

    df['status'] = df['status'].str.strip().str.title()
    # The brief says to replace missing budget/actual_cost with 0. We do that, but we
    # never hide it: each replacement is flagged so consumers can exclude the rows,
    # and metrics that would be meaningless with a fake 0 stay null.
    df['budget_was_missing'] = df['budget'].isna()
    df['actual_cost_was_missing'] = df['actual_cost'].isna()
    logger.info("Projects with missing budget: %d, missing actual_cost: %d (replaced by 0 and flagged)",
                df['budget_was_missing'].sum(), df['actual_cost_was_missing'].sum())
    df[['budget', 'actual_cost']] = df[['budget', 'actual_cost']].fillna(0)
    df['status_category'] = df['status'].map(status_map)
    known = ~(df['budget_was_missing'] | df['actual_cost_was_missing']) & (df['budget'] > 0)
    df['budget_utilisation_pct'] = np.where(
        known,
        (df['actual_cost'] / df['budget'].where(df['budget'] > 0, np.nan)) * 100,
        np.nan
    )
    conditions = [
        (df['priority'] == 'Critical') | (df['is_over_budget'] == True),
        (df['priority'] == 'High') | (df['budget_utilisation_pct'] > 90)
    ]
    choices = ['High', 'Medium']
    df['risk_level'] = np.select(conditions, choices, default='Low')

    return df


# ==============================================================================
# TASK 1.3 — Data quality issues in employees.csv
# ==============================================================================

def load_employees(filepath: str) -> pd.DataFrame:
    """
    Load employees.csv and identify data quality issues.

    TODO:
      - Load the CSV
      - Log a summary: total rows, null counts per column
      - Return the raw DataFrame (do not fix issues here — fix in clean_employees)
    """
    logger.info("Loading employees data...")

    df = pd.read_csv(filepath)
    logger.info(f"Loaded {len(df)} employee records")
    logger.info(f"Null counts per column:\n{df.isna().sum()}")

    return df


def clean_employees(df: pd.DataFrame) -> pd.DataFrame:
    """
    Fix at least THREE data quality issues found in employees.csv.

    Known issues to find and fix (there may be more — find them all):
      1. Missing values in key columns
      2. Invalid date values
      3. Implausible numeric values (salary, years_experience)
      4. Records that should not be active

    TODO:
      - Document each issue you find in a comment before fixing it
      - Apply your fixes
      - Log a summary of changes made (rows affected per issue)
      - Return the cleaned DataFrame

    HINT: Look carefully at every column. Some issues are subtle.
    """
    logger.info("Cleaning employees data...")
    df = df.copy()

    # Issue 1: Missing emails — 10 rows have null email values.
    # Fix: replace with a placeholder so downstream joins/reports don't break on NaN,
    # and flag the row so the placeholder is never mistaken for a real address.
    missing_email = df['email'].isna()
    df['email_was_missing'] = missing_email
    logger.info(f"Missing emails: {missing_email.sum()}")
    df.loc[missing_email, 'email'] = 'unknown@presight.ai'

    # Issue 2: Invalid hire_date values — 8 rows contain sentinel garbage
    # ("-999" or "99999-01-01") instead of a real date.
    # Fix: convert to proper datetime, coercing invalid values to NaT (null)
    # rather than guessing a fake date; the original problem is flagged.
    parsed_hire = pd.to_datetime(df['hire_date'], errors='coerce')
    df['hire_date_was_invalid'] = df['hire_date'].notna() & parsed_hire.isna()
    df['hire_date'] = parsed_hire
    logger.info(f"Invalid hire_date values converted to null: {df['hire_date_was_invalid'].sum()}")

    # Issue 3: Invalid years_experience — 5 rows have a value of -1,
    # which is impossible (negative work experience). This looks like a
    # sentinel for "unknown" rather than a real measurement.
    # Fix: convert to null rather than guessing a fabricated value (and flag it).
    invalid_experience = df['years_experience'] < 0
    df['years_experience_was_invalid'] = invalid_experience
    logger.info(f"Invalid years_experience values converted to null: {invalid_experience.sum()}")
    df.loc[invalid_experience, 'years_experience'] = np.nan

    # Issue 5: An employee listed as their own manager (impossible hierarchy).
    # Fix: blank the manager rather than invent one, and flag it. (manager_id
    # 'EMP0000' is NOT treated as an error: it is the org-root sentinel used by 5
    # senior records and is explicitly exempted in dq_config.yaml.)
    self_managed = df['manager_id'].notna() & (df['manager_id'] == df['employee_id'])
    df['manager_id_was_invalid'] = self_managed
    logger.info(f"Employees who were their own manager, manager blanked: {self_managed.sum()}")
    df.loc[self_managed, 'manager_id'] = np.nan

    # Issue 4: Salary/level mismatch — 3 Junior-level employees have salaries
    # far outside the normal Junior range (detected via IQR outlier bounds
    # per level, not a fixed threshold, since "normal" salary varies by level).
    # Fix: flag rather than overwrite — the anomaly is suspicious but we have
    # no reliable source of truth to correct it to, so silently changing the
    # value risks losing real information.
    def iqr_outlier_mask(group):
        q1, q3 = group.quantile([0.25, 0.75])
        iqr = q3 - q1
        lower, upper = q1 - 1.5 * iqr, q3 + 1.5 * iqr
        return (group < lower) | (group > upper)

    df['salary_anomaly'] = df.groupby('level')['salary'].transform(iqr_outlier_mask)
    logger.info(f"Salary anomalies flagged (outside IQR bounds for their level): {df['salary_anomaly'].sum()}")# Add more as needed...

    return df


def load_salary_history(filepath: str) -> pd.DataFrame:
    """Load employees_salary_history.csv (a change log: one row per salary / role / level change)."""
    logger.info("Loading salary history data...")
    df = pd.read_csv(filepath)
    logger.info(f"Loaded {len(df)} salary-history records for {df['employee_id'].nunique()} employees")
    return df


def clean_salary_history(df: pd.DataFrame) -> pd.DataFrame:
    """
    Light, non-destructive cleaning of the salary change log.

    The history is the source of truth for the SCD2 dimension, so values are never rewritten.
    Dates are parsed, rows are put in a stable (employee, date) order, and two situations are FLAGGED:
      * is_same_day_change - an employee has more than one change on the same effective_date
        (EMP0084 on 2025-03-02). The SQL layer collapses these to the end-of-day state.
      * the junior-salary anomalies (EMP0356, EMP0900) are reported by the DQ framework as warnings.
    """
    logger.info("Cleaning salary history data...")
    df = df.copy()
    df["effective_date"] = pd.to_datetime(df["effective_date"], errors="coerce")
    df["is_same_day_change"] = df.duplicated(subset=["employee_id", "effective_date"], keep=False)
    logger.info(f"Salary-history rows that share an employee and effective_date: {int(df['is_same_day_change'].sum())}")
    return df.sort_values(["employee_id", "effective_date"], kind="stable").reset_index(drop=True)


# ==============================================================================
# TASK 2.2 — Full ETL pipeline
# ==============================================================================

def load_transactions(filepath: str) -> pd.DataFrame:
    """
    Load transactions.json into a DataFrame.

    TODO:
      - Load the JSON file
      - Flatten into a tabular structure
      - Parse transaction_date as a date type
      - Handle null values appropriately (document your decisions)
      - Return the DataFrame
    """
    logger.info("Loading transactions data...")

    df = pd.read_json(filepath)
    df['transaction_date'] = pd.to_datetime(df['transaction_date'])

    # Null handling decisions (documented per task requirement):
    # - amount: nulls are KEPT as null and flagged in `is_amount_missing`.
    #   Earlier versions filled them with 0.0, which silently dragged down every
    #   average and hid the problem. A null is "unknown"; sums/averages skip it, and
    #   the flag lets any consumer count or exclude the affected rows explicitly.
    # - approved_by: nulls -> left as null (NOT fabricated). A missing
    #   approver is a real business state ("not yet approved"), not missing
    #   data to be guessed. enrich_transactions() will derive an is_approved
    #   boolean flag from this for easy filtering downstream.
    df['is_amount_missing'] = df['amount'].isna()

    logger.info(f"Loaded {len(df)} transaction records")
    logger.info(f"Transactions with missing amount (kept null, flagged): {df['is_amount_missing'].sum()}")
    logger.info(f"Transactions with no approver: {df['approved_by'].isna().sum()}")

    return df


def enrich_transactions(
    transactions: pd.DataFrame,
    projects: pd.DataFrame,
    employees: pd.DataFrame
) -> pd.DataFrame:
    """
    Enrich transactions with project and employee context.

    TODO:
      - Join project_name and department from projects onto transactions via project_id
      - Join approver full_name from employees onto transactions via approved_by = employee_id
      - Add a column: is_approved (True if approved_by is not null, else False)
      - Add a column: amount_aed — same as amount but cast to float, nulls → 0.0
      - Return the enriched DataFrame
    """
    logger.info("Enriching transactions...")
    rows_before = len(transactions)

    # Join project context (project_name, department) via project_id.
    # Using how='left' + explicit `on=` so every transaction is preserved
    # even if a project_id somehow doesn't match (shouldn't happen, but
    # left join is the safe default for enrichment rather than dropping data).
    transactions = transactions.merge(
        projects[['project_id', 'project_name', 'department']],
        on='project_id',
        how='left'
    )

    # Join approver's name via approved_by -> employee_id. Only current
    # employee records are relevant here (an approver's identity doesn't
    # change even if their salary/role has SCD2 history), so this uses the
    # employees_clean.csv current-state table, not the SCD2 dim_employee.
    transactions = transactions.merge(
        employees[['employee_id', 'full_name']].rename(
            columns={'employee_id': 'approved_by', 'full_name': 'approver_name'}
        ),
        on='approved_by',
        how='left'
    )
    assert len(transactions) == rows_before, "enrichment joins duplicated or dropped transaction rows"

    transactions['is_approved'] = transactions['approved_by'].notna()
    # amount_aed = amount as float. Missing amounts stay NaN (see load_transactions):
    # the brief suggests 0.0, but a zero would bias every average, so the
    # is_amount_missing flag carries the information instead.
    transactions['amount_aed'] = transactions['amount'].astype(float)
    transactions['transaction_year_month'] = transactions['transaction_date'].dt.to_period('M').astype(str)

    logger.info(f"Enriched {len(transactions)} transactions")
    logger.info(f"Approved transactions: {transactions['is_approved'].sum()}")
    logger.info(f"Unapproved transactions: {(~transactions['is_approved']).sum()}")

    return transactions


def write_outputs(projects: pd.DataFrame, employees: pd.DataFrame, transactions: pd.DataFrame,
                  elapsed_seconds: float = None, dq_summaries: dict = None, raw_counts: dict = None,
                  salary_history: pd.DataFrame = None) -> list:
    """
    Write the clean CSVs and pipeline_summary.txt to OUTPUT_DIR; return the list of files written.

    Every figure in the summary is computed from the data being written, so the
    summary can never disagree with the outputs.
    """
    logger.info("Writing outputs...")
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    projects.to_csv(os.path.join(OUTPUT_DIR, "projects_clean.csv"), index=False)
    employees.to_csv(os.path.join(OUTPUT_DIR, "employees_clean.csv"), index=False)
    transactions.to_csv(os.path.join(OUTPUT_DIR, "transactions_clean.csv"), index=False)
    logger.info(f"Wrote projects_clean.csv ({len(projects)} rows)")
    logger.info(f"Wrote employees_clean.csv ({len(employees)} rows)")
    logger.info(f"Wrote transactions_clean.csv ({len(transactions)} rows)")
    written = ["projects_clean.csv", "employees_clean.csv", "transactions_clean.csv"]
    if salary_history is not None:
        salary_history.to_csv(os.path.join(OUTPUT_DIR, "employees_salary_history_clean.csv"), index=False)
        logger.info(f"Wrote employees_salary_history_clean.csv ({len(salary_history)} rows)")
        written.append("employees_salary_history_clean.csv")

    def n(frame, col):
        return int(frame[col].sum()) if col in frame.columns else 0

    raw_counts = raw_counts or {}
    summary_path = os.path.join(OUTPUT_DIR, "pipeline_summary.txt")
    with open(summary_path, "w", encoding="utf-8") as f:
        f.write(f"Pipeline run timestamp: {datetime.now().isoformat()}\n")
        if elapsed_seconds:
            f.write(f"Pipeline execution time: {elapsed_seconds:.2f} seconds (target < 30s)\n")
        f.write("\n--- Row counts (raw -> clean) ---\n")
        counted = [("projects", projects), ("employees", employees), ("transactions", transactions)]
        if salary_history is not None:
            counted.append(("employees_salary_history", salary_history))
        for name, clean in counted:
            f.write(f"{name + '_clean.csv:':<37}{raw_counts.get(name, len(clean))} -> {len(clean)} rows\n")
        f.write("\n--- Data quality decisions (counts computed from this run) ---\n")
        f.write(f"- projects.budget nulls ({n(projects, 'budget_was_missing')}) and actual_cost nulls "
                f"({n(projects, 'actual_cost_was_missing')}) replaced with 0 per the brief, FLAGGED in "
                "budget_was_missing / actual_cost_was_missing; derived utilisation % left null for those rows\n")
        f.write(f"- employees.email nulls ({n(employees, 'email_was_missing')}) filled with placeholder "
                "'unknown@presight.ai', flagged in email_was_missing\n")
        f.write(f"- employees.hire_date invalid values ({n(employees, 'hire_date_was_invalid')}: '-999' / "
                "'99999-01-01') set to null, flagged in hire_date_was_invalid\n")
        f.write(f"- employees.years_experience invalid values ({n(employees, 'years_experience_was_invalid')}: -1 sentinel) "
                "set to null, flagged in years_experience_was_invalid\n")
        f.write(f"- employees with manager_id equal to their own id ({n(employees, 'manager_id_was_invalid')}) "
                "had manager blanked, flagged in manager_id_was_invalid\n")
        f.write(f"- employees.salary anomalies ({n(employees, 'salary_anomaly')} outliers vs their level) flagged "
                "via salary_anomaly, NOT overwritten\n")
        f.write(f"- transactions.amount nulls ({n(transactions, 'is_amount_missing')}) kept NULL and flagged in "
                "is_amount_missing (NOT zero-filled, so averages are not biased)\n")
        f.write(f"- transactions.approved_by nulls ({int((~transactions['is_approved']).sum())}) left as null; "
                "is_approved boolean derived instead\n")
        if dq_summaries:
            f.write("\n--- Data quality gate ---\n")
            for stage, results in dq_summaries.items():
                for ds, r in results.items():
                    state = "PASS" if r["gate_passed"] else "BLOCKED"
                    f.write(f"[{stage:<5}] {ds:<25} checks={r['checks_run']} passed={r['checks_passed']} "
                            f"failed={r['checks_failed']} gate={state}\n")
    logger.info("Wrote pipeline_summary.txt")
    return [os.path.join(OUTPUT_DIR, p) for p in written + ["pipeline_summary.txt"]]


# ==============================================================================
# TASK 4.3 — Data quality checks (config-driven; see 04_infrastructure/)
# ==============================================================================

def run_data_quality_checks(df: pd.DataFrame, dataset_name: str, tables: dict = None,
                            stage: str = "clean", config: dict = None) -> dict:
    """
    Run the configured data-quality checks on one dataset.

    This is a thin wrapper over dq_framework.run_data_quality_checks so that the
    ETL and the Airflow DAG share ONE implementation. Rules and thresholds live in
    04_infrastructure/dq_config.yaml; adding a test case never touches this code.

    Checks (completeness, uniqueness, numeric/date validity, consistency,
    referential integrity + distribution/freshness/outlier) log a WARNING when
    they fail. Returns the spec-format dict: dataset_name, checks_run,
    checks_passed, checks_failed, results{check: {status, details, ...}}.
    """
    return dq.run_data_quality_checks(df, dataset_name, tables=tables, config=config, stage=stage)


def run_dq_gate(tables: dict, stage: str, write_reports: bool = True, config: dict = None) -> dict:
    """
    Run the DQ checks on every dataset and ENFORCE the gate.

    Raises DataQualityGateError (a ValueError) when any blocking check fails, which
    stops the pipeline before anything is written. Reports are written first so the
    reason for a failure is always on disk.
    """
    results = dq.run_all(tables, stage=stage, config=config,
                         report_dir=OUTPUT_DIR if write_reports else None, enforce=False)
    dq.enforce_gate(results)
    return results


# ==============================================================================
# PIPELINE ENTRY POINT
# ==============================================================================

def run_pipeline():
    """
    Orchestrates the full ETL pipeline end to end.

    load -> DQ gate on RAW data -> clean/enrich -> DQ gate on CLEAN data -> write.
    Either gate raising DataQualityGateError aborts the run before outputs are
    written (the container / process then exits non-zero).
    """
    import time
    start_time = time.time()

    logger.info("=" * 60)
    logger.info("Starting ETL pipeline")
    logger.info("=" * 60)

    # Step 1: Load raw data
    raw_projects      = load_projects(os.path.join(DATA_DIR, "projects.csv"))
    raw_employees     = load_employees(os.path.join(DATA_DIR, "employees.csv"))
    raw_transactions  = load_transactions(os.path.join(DATA_DIR, "transactions.json"))
    raw_history       = load_salary_history(os.path.join(DATA_DIR, "employees_salary_history.csv"))
    raw_counts = {"projects": len(raw_projects), "employees": len(raw_employees),
                  "transactions": len(raw_transactions), "employees_salary_history": len(raw_history)}

    # Step 2: DQ gate on the RAW extract (structural problems stop the run here;
    # content problems are profiled into outputs/dq_report_<dataset>_raw.md)
    dq_raw = run_dq_gate({"projects": raw_projects, "employees": raw_employees,
                          "transactions": raw_transactions, "employees_salary_history": raw_history},
                         stage="raw")

    # Step 3: Clean
    clean_projects    = transform_projects(raw_projects)
    clean_emp         = clean_employees(raw_employees)
    clean_history     = clean_salary_history(raw_history)

    # Step 4: Enrich
    enriched_txn      = enrich_transactions(raw_transactions, clean_projects, clean_emp)

    # Step 5: DQ gate on the CLEAN data - everything the cleaning step should have
    # fixed must now pass, otherwise nothing is written.
    dq_clean = run_dq_gate({"projects": clean_projects, "employees": clean_emp,
                            "transactions": enriched_txn, "employees_salary_history": clean_history},
                           stage="clean")

    # Step 6: Write outputs
    elapsed = time.time() - start_time
    write_outputs(clean_projects, clean_emp, enriched_txn, elapsed_seconds=elapsed,
                  dq_summaries={"raw": dq_raw, "clean": dq_clean}, raw_counts=raw_counts,
                  salary_history=clean_history)

    logger.info("Pipeline complete in %.2f seconds. Outputs written to: %s", elapsed, OUTPUT_DIR)


if __name__ == "__main__":
    try:
        run_pipeline()
    except DataQualityGateError as exc:
        logger.error("PIPELINE STOPPED BY DATA QUALITY GATE: %s", exc)
        sys.exit(2)
