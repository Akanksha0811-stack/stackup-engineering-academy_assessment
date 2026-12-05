"""
=============================================================
StackUp Engineering Academy — Data Engineering Assessment
Presight ETL pipeline (Author: Akanksha Shreya)
Pillars: Foundations (Tasks 1.1, 1.3) | SQL & Viz (Task 2.2) | Infrastructure (Task 4.3)
=============================================================

WHAT IT DOES
------------
Reads four raw extracts, gates them on data quality, cleans and enriches them, gates the
result again, and only then writes the outputs:
  - datasets/projects.csv                  -> projects_clean.csv
  - datasets/employees.csv                 -> employees_clean.csv
  - datasets/transactions.json             -> transactions_clean.csv
  - datasets/employees_salary_history.csv  -> employees_salary_history_clean.csv

TASKS COVERED BY THIS FILE
---------------------------
  Task 1.1  → Clean and transform projects (derived columns, status categories, risk level)
  Task 1.3  → Detect, flag and log the data quality issues in employees.csv
  Task 2.2  → ETL for the 50,000 transactions (load, enrich, write, pipeline_summary.txt)
  Task 4.3  → Config-driven data quality gate (rules in 04_infrastructure/dq_config.yaml)

HOW TO RUN
----------
  python solutions/submissions/Akanksha/01_foundations/etl_pipeline.py

  DATA_DIR and OUTPUT_DIR can be set as environment variables (the Docker image and the
  Airflow DAG do this); by default the repository's datasets/ and outputs/ folders are used.
  Exit code 0 = success, 2 = stopped by the data quality gate.

OUTPUT
------
  Cleaned CSVs, pipeline_summary.txt and the dq_report_*.md / dq_report*.json files in OUTPUT_DIR.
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
    Load projects.csv with parsed dates and add the first derived columns.

    Parses start_date / end_date, then adds budget_variance (actual_cost - budget),
    is_over_budget and duration_days (end_date - start_date, null when either date is
    missing). Missing budget / actual_cost are handled in transform_projects().
    """
    logger.info("Loading projects data...")

    df = pd.read_csv(filepath, parse_dates=["start_date", "end_date"])
    df['budget_variance'] = df['actual_cost'] - df['budget']
    df['is_over_budget'] = df['actual_cost'] > df['budget']
    df['duration_days'] = (df['end_date'] - df['start_date']).dt.days

    return df


def transform_projects(df: pd.DataFrame) -> pd.DataFrame:
    """
    Apply the business rules to the projects DataFrame (Task 1.1).

    - Standardises 'status' (strip whitespace, title case).
    - Replaces a missing budget / actual_cost with 0 as the brief asks, and flags every
      replacement in budget_was_missing / actual_cost_was_missing.
    - Adds status_category: Active (In Progress), Closed (Completed), Pending (Not Started,
      On Hold).
    - Adds budget_utilisation_pct (actual_cost / budget * 100; null when the budget or the
      cost is unknown, so there is no divide-by-zero and no fake percentage).
    - Adds risk_level: High if priority is Critical or the project is over budget; Medium if
      priority is High or utilisation is above 90%; Low otherwise.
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
    Load employees.csv as extracted and log a profile (row count, null counts per column).

    Nothing is fixed here: the raw frame goes through the raw DQ gate first, and the fixes
    happen in clean_employees().
    """
    logger.info("Loading employees data...")

    df = pd.read_csv(filepath)
    logger.info(f"Loaded {len(df)} employee records")
    logger.info(f"Null counts per column:\n{df.isna().sum()}")

    return df


# Required employee columns for the missing-value check. manager_id is left out on purpose: it is
# legitimately empty at the top of the hierarchy. region is optional.
EMPLOYEE_REQUIRED_COLUMNS = ['employee_id', 'full_name', 'email', 'department', 'role', 'level',
                             'hire_date', 'salary', 'status', 'years_experience']
# No hire date can be earlier than this: a deliberately generous floor (the earliest hire in the data is 2000-02-15).
HIRE_DATE_EARLIEST = pd.Timestamp("1990-01-01")


def _missing_mask(df: pd.DataFrame, columns: list) -> pd.DataFrame:
    """True where a value is null OR an empty / whitespace-only string (vectorised, one column of flags per column)."""
    present = df[columns]
    blank = present.astype("string").apply(lambda s: s.str.strip().eq("")).fillna(False).astype(bool)
    return present.isna() | blank


def clean_employees(df: pd.DataFrame, projects: pd.DataFrame = None, transactions: pd.DataFrame = None) -> pd.DataFrame:
    """
    Detect, flag and fix the data quality issues in employees.csv (Task 1.3).

    Every issue is found with a vectorised mask, counted, logged at INFO and documented in a
    comment before its fix. Nothing is silently rewritten: each fix adds a *_was_* flag
    column, and values that cannot be corrected reliably are nulled or flagged, not guessed.

      1. Missing value (null or empty string)  -> placeholder email + email_was_missing; blanks in
                                                  other required columns become null
      2. Invalid hire_date (sentinel garbage)  -> null + hire_date_was_invalid
      3. Implausible hire_date (before 1990 or in the future) -> null + hire_date_was_invalid
      4. years_experience outside its range    -> null + years_experience_was_invalid
      5. Employee listed as their own manager  -> manager blanked + manager_id_was_invalid
      6. Salary outside its range, or far outside the range for the level -> flagged in salary_anomaly

    At the end it logs ONE line for each of the six categories of the brief (including the ones
    with 0 rows): missing values, invalid date formats, implausible dates, numeric out of range,
    logical inconsistencies and status conflicts. The last one needs `projects` and `transactions`
    (Inactive employees who still manage projects, approve payments or manage people).
    """
    logger.info("Cleaning employees data...")
    df = df.copy()
    rules = dq.load_config()["datasets"]["employees"]          # ranges live in dq_config.yaml, not here
    salary_min, salary_max = (rules["numeric_ranges"]["salary"][k] for k in ("min", "max"))
    years_min, years_max = (rules["numeric_ranges"]["years_experience"][k] for k in ("min", "max"))
    report = {}

    # Category 1 - missing values: null OR an empty / whitespace-only string, in every required column.
    # Blank strings in the other columns become real nulls so downstream completeness checks see them.
    missing = _missing_mask(df, EMPLOYEE_REQUIRED_COLUMNS)
    for col in EMPLOYEE_REQUIRED_COLUMNS:
        if col != 'email':
            blank_only = missing[col] & df[col].notna()
            if blank_only.any():          # assigning NaN even through an all-False mask would turn int columns into floats
                df.loc[blank_only, col] = np.nan
    report['missing'] = {c: int(n) for c, n in missing.sum().items() if n}
    report['missing_rows'] = int(missing.any(axis=1).sum())

    # Issue 1: Missing emails — 10 rows have null email values (an empty string counts too).
    # Fix: replace with a placeholder so downstream joins/reports don't break on NaN,
    # and flag the row so the placeholder is never mistaken for a real address.
    missing_email = missing['email']
    df['email_was_missing'] = missing_email
    logger.info(f"Missing emails: {missing_email.sum()}")
    df.loc[missing_email, 'email'] = 'unknown@presight.ai'

    # Issue 2: Invalid hire_date values — 8 rows contain sentinel garbage
    # ("-999" or "99999-01-01") instead of a real date.
    # Fix: convert to proper datetime, coercing invalid values to NaT (null)
    # rather than guessing a fake date; the original problem is flagged.
    # A well-formed ISO date (YYYY-MM-DD) whose year is absurd is NOT an invalid format but an implausible
    # date (issue 3). It is recognised by pattern and year, not by whether pandas can hold it, so the
    # classification does not depend on the pandas version (pandas 2 cannot represent years after 2262).
    hire_text = df['hire_date'].astype('string').str.strip()
    well_formed = hire_text.str.fullmatch(r'\d{4}-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])').fillna(False).astype(bool)
    hire_year = pd.to_numeric(hire_text.str[:4], errors='coerce')
    parsed_hire = pd.to_datetime(df['hire_date'], errors='coerce')

    # Issue 3: Implausible hire_date — a date that cannot be right: before the company's records
    # start (HIRE_DATE_EARLIEST) or in the future. Same fix as an invalid date: null and flag, never guess.
    today = pd.Timestamp.today()
    implausible_hire = well_formed & ((hire_year < HIRE_DATE_EARLIEST.year) | (hire_year > today.year) | (parsed_hire > today))
    invalid_hire = df['hire_date'].notna() & parsed_hire.isna() & ~implausible_hire
    report['invalid_dates'] = int(invalid_hire.sum())
    report['implausible_dates'] = int(implausible_hire.sum())
    df['hire_date_was_invalid'] = invalid_hire | implausible_hire
    df['hire_date'] = parsed_hire.mask(implausible_hire)
    logger.info(f"Invalid hire_date values converted to null: {invalid_hire.sum()}; implausible: {implausible_hire.sum()}")

    # Issue 4: years_experience outside its range — 5 rows have a value of -1,
    # which is impossible (negative work experience). This looks like a
    # sentinel for "unknown" rather than a real measurement. (An upper bound catches absurd values too.)
    # Fix: convert to null rather than guessing a fabricated value (and flag it).
    invalid_experience = (df['years_experience'] < years_min) | (df['years_experience'] > years_max)
    df['years_experience_was_invalid'] = invalid_experience
    report['years_out_of_range'] = int(invalid_experience.sum())
    logger.info(f"Invalid years_experience values converted to null: {invalid_experience.sum()}")
    df.loc[invalid_experience, 'years_experience'] = np.nan

    # Issue 5: An employee listed as their own manager (impossible hierarchy).
    # Fix: blank the manager rather than invent one, and flag it. (manager_id
    # 'EMP0000' is NOT treated as an error: it is the org-root sentinel used by 5
    # senior records and is explicitly exempted in dq_config.yaml.)
    self_managed = df['manager_id'].notna() & (df['manager_id'] == df['employee_id'])
    df['manager_id_was_invalid'] = self_managed
    report['self_manager'] = int(self_managed.sum())
    logger.info(f"Employees who were their own manager, manager blanked: {self_managed.sum()}")
    df.loc[self_managed, 'manager_id'] = np.nan

    # A manager_id that points at nobody (the exempt org-root sentinel excluded). Reported; the raw
    # referential-integrity gate blocks the run before this point if it ever happens.
    exempt = set(rules["foreign_keys"]["manager_id"].get("exempt_values") or [])
    dangling_manager = df['manager_id'].notna() & ~df['manager_id'].isin(set(df['employee_id']) | exempt)
    report['dangling_manager'] = int(dangling_manager.sum())

    # Issue 6: Salary/level mismatch — 3 Junior-level employees have salaries
    # far outside the normal Junior range (detected via IQR outlier bounds
    # per level, not a fixed threshold, since "normal" salary varies by level).
    # A salary outside the absolute range from dq_config.yaml is flagged the same way.
    # Fix: flag rather than overwrite — the anomaly is suspicious but we have
    # no reliable source of truth to correct it to, so silently changing the
    # value risks losing real information.
    def iqr_outlier_mask(group):
        q1, q3 = group.quantile([0.25, 0.75])
        iqr = q3 - q1
        lower, upper = q1 - 1.5 * iqr, q3 + 1.5 * iqr
        return (group < lower) | (group > upper)

    salary_vs_level = df.groupby('level')['salary'].transform(iqr_outlier_mask)
    salary_out_of_range = (df['salary'] < salary_min) | (df['salary'] > salary_max)
    df['salary_anomaly'] = salary_vs_level | salary_out_of_range
    report['salary_vs_level'] = int(salary_vs_level.sum())
    report['salary_out_of_range'] = int(salary_out_of_range.sum())
    logger.info(f"Salary anomalies flagged (outside IQR bounds for their level): {df['salary_anomaly'].sum()}")

    # Category 6 - status conflicts: a record whose state contradicts other fields. Reported, not rewritten.
    inactive = set(df.loc[df['status'].astype(str).str.strip().str.lower() == 'inactive', 'employee_id'])
    if projects is not None and transactions is not None:
        report['status'] = {
            "Inactive project managers": int(projects['project_manager_id'].isin(inactive).sum()),
            "Inactive approvers": int(transactions['approved_by'].isin(inactive).sum()),
            "Inactive managers of others": int(df['manager_id'].isin(inactive).sum()),
            "Paid transactions with no approver": int(((transactions['payment_status'] == 'Paid')
                                                       & transactions['approved_by'].isna()).sum()),
        }

    _log_employee_detection_report(report, len(df), (salary_min, salary_max), (years_min, years_max))
    return df


def _log_employee_detection_report(report: dict, rows: int, salary_range: tuple, years_range: tuple) -> None:
    """The Task 1.3 detection report: one INFO line per category, 0 results included."""
    fmt = lambda parts: ", ".join("%s=%d" % kv for kv in parts.items())  # noqa: E731
    logger.info("Task 1.3 detection report - employees.csv (%d rows)", rows)
    logger.info("  [1/6] Missing values (null or empty string) in required columns: %s -> %d rows affected",
                fmt(report['missing']) or "none", report['missing_rows'])
    logger.info("  [2/6] Invalid date formats (hire_date does not parse): %d -> set to null and flagged", report['invalid_dates'])
    logger.info("  [3/6] Implausible dates (hire_date before %s or in the future): %d -> set to null and flagged",
                HIRE_DATE_EARLIEST.date(), report['implausible_dates'])
    logger.info("  [4/6] Numeric out of range: years_experience outside %d-%d=%d (set to null), salary outside %d-%d=%d (flagged)",
                years_range[0], years_range[1], report['years_out_of_range'],
                salary_range[0], salary_range[1], report['salary_out_of_range'])
    logger.info("  [5/6] Logical inconsistencies: salary far outside the range for the level=%d, own manager=%d, "
                "manager_id pointing to no employee=%d",
                report['salary_vs_level'], report['self_manager'], report['dangling_manager'])
    if 'status' in report:
        logger.info("  [6/6] Status conflicts: %s", fmt(report['status']))
    else:
        logger.info("  [6/6] Status conflicts: not checked (projects and transactions were not supplied)")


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
    Load transactions.json into a flat DataFrame (Task 2.2).

    Parses transaction_date as a date and flags missing amounts in is_amount_missing. The
    null-handling decisions are documented in the comments below.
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
    Enrich transactions with project and approver context (Task 2.2).

    Left-joins project_name and department (via project_id) and the approver's name as
    approver_name (via approved_by = employee_id), adds is_approved, amount_aed (the amount as
    a float; a missing amount stays null and is flagged, see load_transactions) and
    transaction_year_month. Asserts that the joins neither duplicate nor drop any row.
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
                  salary_history: pd.DataFrame = None, output_dir: str = None) -> list:
    """
    Write the clean CSVs and pipeline_summary.txt to output_dir (default OUTPUT_DIR); return the
    list of files written. The Airflow DAG passes a staging folder here and moves the files into
    OUTPUT_DIR in a later task.

    Every figure in the summary is computed from the data being written, so the
    summary can never disagree with the outputs.
    """
    logger.info("Writing outputs...")
    out_dir = output_dir or OUTPUT_DIR
    os.makedirs(out_dir, exist_ok=True)

    def write_file(name, write):
        """Write to a temporary name, then rename it over the target.

        Renaming needs only a writable FOLDER, so a file left read-only by another user (for example
        by Airflow on a shared mount) is still replaced, and a crash never leaves a half-written output.
        """
        path = os.path.join(out_dir, name)
        tmp = path + ".tmp"
        write(tmp)
        os.replace(tmp, path)

    write_file("projects_clean.csv", lambda p: projects.to_csv(p, index=False))
    write_file("employees_clean.csv", lambda p: employees.to_csv(p, index=False))
    write_file("transactions_clean.csv", lambda p: transactions.to_csv(p, index=False))
    logger.info(f"Wrote projects_clean.csv ({len(projects)} rows)")
    logger.info(f"Wrote employees_clean.csv ({len(employees)} rows)")
    logger.info(f"Wrote transactions_clean.csv ({len(transactions)} rows)")
    written = ["projects_clean.csv", "employees_clean.csv", "transactions_clean.csv"]
    if salary_history is not None:
        write_file("employees_salary_history_clean.csv", lambda p: salary_history.to_csv(p, index=False))
        logger.info(f"Wrote employees_salary_history_clean.csv ({len(salary_history)} rows)")
        written.append("employees_salary_history_clean.csv")

    def n(frame, col):
        return int(frame[col].sum()) if col in frame.columns else 0

    raw_counts = raw_counts or {}
    summary_path = os.path.join(out_dir, "pipeline_summary.txt")
    summary_tmp = summary_path + ".tmp"
    with open(summary_tmp, "w", encoding="utf-8") as f:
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
    os.replace(summary_tmp, summary_path)
    logger.info("Wrote pipeline_summary.txt")
    return [os.path.join(out_dir, p) for p in written + ["pipeline_summary.txt"]]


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
    clean_emp         = clean_employees(raw_employees, projects=raw_projects, transactions=raw_transactions)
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
