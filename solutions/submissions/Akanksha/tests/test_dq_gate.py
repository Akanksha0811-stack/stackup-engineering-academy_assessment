"""
Tests proving the data-quality gate CAN FAIL and DOES stop the pipeline.

Run from the repo root:
    python -m pytest solutions/submissions/Akanksha/tests -v
"""
import copy
import os
import shutil
import sys

import pandas as pd
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
SUB = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(SUB, "04_infrastructure"))
sys.path.insert(0, os.path.join(SUB, "01_foundations"))

import dq_framework as dq  # noqa: E402
import etl_pipeline as etl  # noqa: E402

REPO = etl._default_base_dir()
DATASETS = os.path.join(REPO, "datasets")


@pytest.fixture(scope="module")
def raw_tables():
    return {
        "projects": etl.load_projects(os.path.join(DATASETS, "projects.csv")),
        "employees": etl.load_employees(os.path.join(DATASETS, "employees.csv")),
        "transactions": etl.load_transactions(os.path.join(DATASETS, "transactions.json")),
        "employees_salary_history": etl.load_salary_history(os.path.join(DATASETS, "employees_salary_history.csv")),
    }


@pytest.fixture(scope="module")
def clean_tables(raw_tables):
    projects = etl.transform_projects(raw_tables["projects"])
    employees = etl.clean_employees(raw_tables["employees"], projects=raw_tables["projects"],
                                    transactions=raw_tables["transactions"])
    transactions = etl.enrich_transactions(raw_tables["transactions"], projects, employees)
    history = etl.clean_salary_history(raw_tables["employees_salary_history"])
    return {"projects": projects, "employees": employees, "transactions": transactions,
            "employees_salary_history": history}


@pytest.fixture
def cfg():
    return dq.load_config()


def mutated(tables, name, fn):
    out = {k: v.copy() for k, v in tables.items()}
    fn(out[name])
    return out


# ---------------------------------------------------------------- happy paths
def test_real_clean_data_passes_gate(clean_tables, cfg):
    results = dq.run_all(clean_tables, stage="clean", config=cfg, enforce=True)
    assert all(r["gate_passed"] for r in results.values())


def test_real_raw_data_passes_raw_gate_but_reports_issues(raw_tables, cfg):
    results = dq.run_all(raw_tables, stage="raw", config=cfg, enforce=True)
    emp = results["employees"]["results"]
    assert emp["validity_date"]["status"] == "FAIL"          # the 8 sentinel hire dates are *detected*
    assert emp["validity_numeric"]["status"] == "FAIL"       # -1 years_experience
    assert emp["consistency"]["status"] == "FAIL"            # salary vs level
    assert results["employees"]["gate_passed"]               # ...but profiling does not block raw


def test_result_format_matches_spec(clean_tables, cfg):
    res = dq.run_data_quality_checks(clean_tables["projects"], "projects", tables=clean_tables, config=cfg)
    assert {"dataset_name", "checks_run", "checks_passed", "checks_failed", "results"} <= set(res)
    assert res["checks_run"] == res["checks_passed"] + res["checks_failed"]
    required = {"completeness", "uniqueness", "validity_numeric", "validity_date",
                "consistency", "referential_integrity"}
    assert required <= set(res["results"])
    assert {"status", "details"} <= set(res["results"]["completeness"])
    assert "failed_columns" in res["results"]["completeness"]


# ---------------------------------------------------------------- the gate must be able to fail
def test_duplicate_primary_key_blocks_even_at_raw(raw_tables, cfg):
    bad = mutated(raw_tables, "projects", lambda d: d.__setitem__("project_id", d["project_id"].where(d.index != 1, d.loc[0, "project_id"])))
    with pytest.raises(dq.DataQualityGateError, match="projects.uniqueness"):
        dq.run_all(bad, stage="raw", config=cfg)


def test_key_column_completeness_below_80pct_blocks(raw_tables, cfg):
    def wipe(d):
        d.loc[d.index[: int(len(d) * 0.3)], "amount"] = None
    bad = mutated(raw_tables, "transactions", wipe)
    with pytest.raises(dq.DataQualityGateError, match="transactions.completeness"):
        dq.run_all(bad, stage="raw", config=cfg)


def test_orphan_foreign_key_blocks(raw_tables, cfg):
    bad = mutated(raw_tables, "transactions", lambda d: d.__setitem__("project_id", d["project_id"].where(d.index != 5, "PRJ9999")))
    with pytest.raises(dq.DataQualityGateError, match="referential_integrity"):
        dq.run_all(bad, stage="raw", config=cfg)


def test_negative_amount_blocks_clean_stage(clean_tables, cfg):
    bad = mutated(clean_tables, "transactions", lambda d: d.__setitem__("amount", d["amount"].where(d.index != 3, -50)))
    with pytest.raises(dq.DataQualityGateError, match="validity_numeric"):
        dq.run_all(bad, stage="clean", config=cfg)


def test_start_after_end_blocks_clean_stage(clean_tables, cfg):
    def flip(d):
        i = d.index[d["end_date"].notna() & d["start_date"].notna()][0]
        d.loc[i, "start_date"] = d.loc[i, "end_date"] + pd.Timedelta(days=10)
    bad = mutated(clean_tables, "projects", flip)
    with pytest.raises(dq.DataQualityGateError, match="consistency"):
        dq.run_all(bad, stage="clean", config=cfg)


def test_unflagged_salary_level_mismatch_blocks_clean_stage(clean_tables, cfg):
    def bump(d):
        i = d.index[(d["level"] == "Junior") & (~d["salary_anomaly"])][0]
        d.loc[i, "salary"] = 60000
    bad = mutated(clean_tables, "employees", bump)
    with pytest.raises(dq.DataQualityGateError, match="salary_matches_level"):
        dq.run_all(bad, stage="clean", config=cfg)


def test_warning_only_checks_never_block(clean_tables, cfg):
    res = dq.run_data_quality_checks(clean_tables["transactions"], "transactions", tables=clean_tables, config=cfg)
    assert res["results"]["outlier"]["status"] == "FAIL"
    assert "outlier" not in res["blocking_failures"]


def test_crashing_check_is_a_blocking_failure_not_a_silent_pass(clean_tables, cfg):
    bad = mutated(clean_tables, "projects", lambda d: d.drop(columns=["budget"], inplace=True))
    res = dq.run_data_quality_checks(bad["projects"], "projects", tables=bad, config=cfg)
    assert res["results"]["validity_numeric"]["status"] == "FAIL"
    assert "validity_numeric" in res["blocking_failures"]


def test_distribution_check_names_the_same_value_whatever_the_row_order():
    df = pd.DataFrame({"manager": ["EMP2", "EMP1", "EMP3", "EMP1", "EMP2", "EMP3"]})   # three values tie at 33.3%
    cfg = {"distribution": {"columns": ["manager"], "max_share": 0.5}}
    messages = {dq.check_distribution(rows, cfg, {})["message"] for rows in (df, df.iloc[::-1], df.sample(frac=1, random_state=7))}
    assert messages == {"manager: 'EMP1' is 33.3% of rows"}


def test_dates_that_pandas_versions_disagree_on_are_invalid_everywhere():
    raw = pd.Series(["2024-03-05", "2024-03-05 10:30:00", "-999", "99999-01-01", "0999-01-01", "05/03/2024", None])
    parsed = dq._dates(raw)
    assert parsed.notna().tolist() == [True, True, False, False, False, False, False]
    assert parsed.iloc[1] == pd.Timestamp("2024-03-05 10:30:00")


def test_failures_log_a_warning(clean_tables, cfg, caplog):
    with caplog.at_level("WARNING", logger="dq_framework"):
        dq.run_data_quality_checks(clean_tables["transactions"], "transactions", tables=clean_tables, config=cfg)
    assert any("DQ FAIL" in r.message and "outlier" in r.message for r in caplog.records)


# ---------------------------------------------------------------- extensibility: no code changes
def test_new_rule_added_by_config_only(clean_tables, cfg):
    cfg2 = copy.deepcopy(cfg)
    cfg2["datasets"]["projects"].setdefault("custom_rules", []).append(
        {"name": "no_project_over_1m_budget", "violation_expr": "budget > 1000000", "blocking": True})
    with pytest.raises(dq.DataQualityGateError, match="no_project_over_1m_budget"):
        dq.run_all(clean_tables, stage="clean", config=cfg2)


def test_threshold_change_by_config_only(clean_tables, cfg):
    cfg2 = copy.deepcopy(cfg)
    cfg2["datasets"]["employees"]["numeric_ranges"]["salary"]["max"] = 40000
    with pytest.raises(dq.DataQualityGateError, match="employees.validity_numeric"):
        dq.run_all(clean_tables, stage="clean", config=cfg2)


def test_new_check_type_is_one_registered_function(clean_tables, cfg):
    @dq.register_check("always_fails_demo", "demo_key")
    def _demo(df, c, ctx):
        return {"status": "FAIL", "details": "demo", "message": "demo"}
    try:
        cfg2 = copy.deepcopy(cfg)
        cfg2["datasets"]["projects"]["demo_key"] = True
        cfg2["stages"]["clean"]["blocking_checks"].append("always_fails_demo")
        with pytest.raises(dq.DataQualityGateError, match="always_fails_demo"):
            dq.run_all(clean_tables, stage="clean", config=cfg2)
    finally:
        dq.CHECK_REGISTRY.pop("always_fails_demo")


# ---------------------------------------------------------------- salary history (4th dataset)
def test_salary_history_is_covered_by_the_gate(clean_tables, cfg):
    res = dq.run_data_quality_checks(clean_tables["employees_salary_history"], "employees_salary_history",
                                     tables=clean_tables, config=cfg)
    required = {"completeness", "uniqueness", "validity_numeric", "validity_date", "consistency", "referential_integrity"}
    assert required <= set(res["results"])
    assert res["gate_passed"]
    # real findings are reported as warnings, never hidden and never blocking
    assert res["results"]["duplicate_keys"]["status"] == "FAIL"          # EMP0084 same-day change
    assert res["results"]["custom_rules"]["status"] == "FAIL"            # the 2 injected junior salaries
    assert "junior_salary_implausibly_high: 2 violations" in res["results"]["custom_rules"]["message"]
    assert not res["blocking_failures"]


def test_history_orphan_employee_blocks_raw(raw_tables, cfg):
    bad = mutated(raw_tables, "employees_salary_history", lambda d: d.__setitem__("employee_id", d["employee_id"].where(d.index != 7, "EMP9999")))
    with pytest.raises(dq.DataQualityGateError, match="employees_salary_history.referential_integrity"):
        dq.run_all(bad, stage="raw", config=cfg)


def test_history_broken_salary_chain_blocks_clean(clean_tables, cfg):
    def break_chain(d):
        i = d.index[d["previous_salary"].notna()][3]
        d.loc[i, "previous_salary"] = 1234
    bad = mutated(clean_tables, "employees_salary_history", break_chain)
    with pytest.raises(dq.DataQualityGateError, match="previous_salary_continues_from_earlier_new_salary"):
        dq.run_all(bad, stage="clean", config=cfg)


def test_history_hire_row_with_previous_salary_blocks_clean(clean_tables, cfg):
    def corrupt(d):
        i = d.index[d["change_type"] == "Hire"][0]
        d.loc[i, "previous_salary"] = 20000
    bad = mutated(clean_tables, "employees_salary_history", corrupt)
    with pytest.raises(dq.DataQualityGateError, match="hire_rows_have_no_previous_salary"):
        dq.run_all(bad, stage="clean", config=cfg)


def test_history_exact_duplicate_change_blocks(raw_tables, cfg):
    dup = {k: v.copy() for k, v in raw_tables.items()}
    dup["employees_salary_history"] = pd.concat(
        [dup["employees_salary_history"], dup["employees_salary_history"].iloc[[0]]], ignore_index=True)
    with pytest.raises(dq.DataQualityGateError, match="employees_salary_history.uniqueness"):
        dq.run_all(dup, stage="raw", config=cfg)


def test_history_same_day_change_is_warning_not_block(clean_tables, cfg):
    res = dq.run_data_quality_checks(clean_tables["employees_salary_history"], "employees_salary_history",
                                     tables=clean_tables, config=cfg)
    assert res["results"]["duplicate_keys"]["status"] == "FAIL"
    assert "duplicate_keys" not in res["blocking_failures"]


# ---------------------------------------------------------------- approval dated before the approver exists (Flag 2)
def _txn_result(tables, config):
    return dq.run_data_quality_checks(tables["transactions"], "transactions", tables=tables,
                                      config=config)["results"]["temporal_reference"]


def test_approval_before_approver_exists_is_reported_but_never_blocks(clean_tables, cfg):
    res = _txn_result(clean_tables, cfg)
    assert res["status"] == "FAIL" and not res["blocking"]
    assert "25 rows dated before" in res["message"]                      # the 25 rows the SCD2 join cannot match
    assert all(r["gate_passed"] for r in dq.run_all(clean_tables, stage="clean", config=cfg, enforce=True).values())


def test_temporal_rule_detects_one_more_bad_row(clean_tables, cfg):
    def backdate(d):
        i = d.index[d["approved_by"].notna() & (d["transaction_date"] >= pd.Timestamp("2023-01-01"))][0]
        d.loc[i, "transaction_date"] = pd.Timestamp("2000-01-01")
    res = _txn_result(mutated(clean_tables, "transactions", backdate), cfg)
    assert "26 rows dated before" in res["message"]


def test_temporal_rule_with_missing_reference_table_warns_instead_of_crashing(clean_tables, cfg):
    res = _txn_result({"transactions": clean_tables["transactions"]}, cfg)
    assert res["status"] == "FAIL" and not res["blocking"]
    assert "cannot verify" in res["message"]


def test_temporal_rule_blocks_only_when_the_config_says_so(clean_tables, cfg):
    strict = copy.deepcopy(cfg)
    strict["stages"]["clean"]["blocking_checks"].append("temporal_reference")
    strict["datasets"]["transactions"]["temporal_rules"][0]["blocking"] = True
    with pytest.raises(dq.DataQualityGateError, match="transactions.temporal_reference"):
        dq.run_all(clean_tables, stage="clean", config=strict)


# ---------------------------------------------------------------- Task 1.3: the six detection categories
def _clean_employees_logged(raw_tables, caplog, employees=None, projects=None, transactions=None):
    caplog.clear()
    with caplog.at_level("INFO"):
        out = etl.clean_employees(raw_tables["employees"] if employees is None else employees,
                                  projects=raw_tables["projects"] if projects is None else projects,
                                  transactions=raw_tables["transactions"] if transactions is None else transactions)
    return out, [r.getMessage() for r in caplog.records]


def test_task_13_logs_one_line_per_category_including_zero_results(raw_tables, caplog):
    _, lines = _clean_employees_logged(raw_tables, caplog)
    report = {k: next(l for l in lines if "[%d/6]" % k in l) for k in range(1, 7)}   # every category has a line
    assert "email=10" in report[1] and "10 rows affected" in report[1]
    assert ": 8 ->" in report[2]
    assert ": 0 ->" in report[3]                                                      # a zero is still reported
    assert "years_experience outside 0-50=5" in report[4] and "salary outside 10000-100000=0" in report[4]
    assert "own manager=1" in report[5] and "salary far outside the range for the level=3" in report[5]
    assert "Inactive project managers=0" in report[6] and "Inactive approvers=0" in report[6]
    assert "Inactive managers of others=0" in report[6]
    assert "Paid transactions with no approver=1827" in report[6]


def test_empty_and_whitespace_strings_count_as_missing(raw_tables, caplog):
    emp = raw_tables["employees"].copy()
    emp = emp.astype({"email": "object", "full_name": "object", "department": "object"})
    i_email, i_name, i_dept = emp.index[emp["email"].notna()][:3]
    emp.loc[i_email, "email"] = ""
    emp.loc[i_name, "full_name"] = "   "
    emp.loc[i_dept, "department"] = ""
    out, lines = _clean_employees_logged(raw_tables, caplog, employees=emp)
    assert out.loc[i_email, "email_was_missing"] and out.loc[i_email, "email"] == "unknown@presight.ai"
    assert pd.isna(out.loc[i_name, "full_name"]) and pd.isna(out.loc[i_dept, "department"])   # blanks become real nulls
    line = next(l for l in lines if "[1/6]" in l)
    assert "full_name=1" in line and "department=1" in line and "email=11" in line


def test_cleaning_keeps_column_types_when_nothing_is_blank(raw_tables, caplog):
    """The blank-string handling must not turn integer columns into floats (salary 17839 -> 17839.0)."""
    out, _ = _clean_employees_logged(raw_tables, caplog)
    assert out["salary"].dtype == raw_tables["employees"]["salary"].dtype


def test_inactive_employee_managing_a_project_is_reported_as_a_status_conflict(raw_tables, caplog):
    emp, projects = raw_tables["employees"], raw_tables["projects"].copy()
    inactive = emp.loc[emp["status"] == "Inactive", "employee_id"].iloc[0]
    projects.loc[projects.index[0], "project_manager_id"] = inactive
    _, lines = _clean_employees_logged(raw_tables, caplog, projects=projects)
    assert "Inactive project managers=1" in next(l for l in lines if "[6/6]" in l)


def test_implausible_hire_dates_are_nulled_and_flagged(raw_tables, caplog):
    emp = raw_tables["employees"].copy()
    ok = emp.index[pd.to_datetime(emp["hire_date"], errors="coerce").notna()][:2]
    emp.loc[ok[0], "hire_date"] = "1950-01-01"          # before the company's records start
    emp.loc[ok[1], "hire_date"] = "2999-01-01"          # in the future
    out, lines = _clean_employees_logged(raw_tables, caplog, employees=emp)
    assert out.loc[list(ok), "hire_date"].isna().all() and out.loc[list(ok), "hire_date_was_invalid"].all()
    assert ": 2 ->" in next(l for l in lines if "[3/6]" in l)
    assert ": 8 ->" in next(l for l in lines if "[2/6]" in l)       # the far-future date is implausible, never "invalid format"


# ---------------------------------------------------------------- end to end: the pipeline really stops
def test_pipeline_aborts_and_writes_nothing_when_data_is_bad(tmp_path, monkeypatch):
    data = tmp_path / "datasets"
    out = tmp_path / "outputs"
    data.mkdir()
    for name in ("projects.csv", "employees.csv", "transactions.json", "employees_salary_history.csv"):
        shutil.copy(os.path.join(DATASETS, name), data / name)
    projects = pd.read_csv(data / "projects.csv")
    projects.loc[0, "project_id"] = projects.loc[1, "project_id"]          # duplicate PK
    projects.to_csv(data / "projects.csv", index=False)

    monkeypatch.setattr(etl, "DATA_DIR", str(data))
    monkeypatch.setattr(etl, "OUTPUT_DIR", str(out))
    with pytest.raises(dq.DataQualityGateError):
        etl.run_pipeline()
    assert not (out / "projects_clean.csv").exists()
    assert not (out / "transactions_clean.csv").exists()
    assert (out / "dq_report_projects_raw.md").exists()                  # the reason is on disk


def test_write_outputs_can_stage_without_touching_the_output_folder(clean_tables, tmp_path, monkeypatch):
    """The Airflow DAG stages the gated files in a run folder and moves them into OUTPUT_DIR later."""
    monkeypatch.setattr(etl, "OUTPUT_DIR", str(tmp_path / "outputs"))
    staging = tmp_path / "staging"
    files = etl.write_outputs(clean_tables["projects"], clean_tables["employees"], clean_tables["transactions"],
                              salary_history=clean_tables["employees_salary_history"], output_dir=str(staging))
    assert len(files) == 5 and all(os.path.dirname(f) == str(staging) for f in files)
    assert (staging / "pipeline_summary.txt").exists() and (staging / "transactions_clean.csv").exists()
    assert not (tmp_path / "outputs").exists()                              # nothing leaked into OUTPUT_DIR


@pytest.mark.skipif(os.name == "nt", reason="Windows refuses to rename over a read-only file; the scenario is the Linux container")
def test_write_outputs_replaces_a_file_the_runtime_user_cannot_overwrite(clean_tables, tmp_path, monkeypatch):
    """Renaming needs only a writable FOLDER, so a read-only leftover (e.g. written by another user on a
    shared mount) must not stop the pipeline - this is what the non-root container hits on a bind mount."""
    monkeypatch.setattr(etl, "OUTPUT_DIR", str(tmp_path))
    stale = tmp_path / "projects_clean.csv"
    stale.write_text("stale")
    stale.chmod(0o444)
    etl.write_outputs(clean_tables["projects"], clean_tables["employees"], clean_tables["transactions"])
    assert stale.read_text().startswith("project_id")                      # replaced, not left stale
    assert not list(tmp_path.glob("*.tmp"))                               # no temp files left behind


def test_pipeline_runs_clean_and_flags_missing_amounts(tmp_path, monkeypatch):
    monkeypatch.setattr(etl, "DATA_DIR", DATASETS)
    monkeypatch.setattr(etl, "OUTPUT_DIR", str(tmp_path))
    etl.run_pipeline()
    txn = pd.read_csv(tmp_path / "transactions_clean.csv")
    assert len(txn) == 50000
    assert txn["is_amount_missing"].sum() == txn["amount_aed"].isna().sum() > 0   # not zero-filled
    assert (txn["amount_aed"] == 0).sum() == 0
    assert (tmp_path / "dq_report_employees.md").exists()
