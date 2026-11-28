"""
Presight - DQ gate proof: show that the pipeline STOPS on bad data (and runs on good data).
Author: Akanksha Shreya

Each scenario corrupts a COPY of the source datasets in one specific way, runs the real
pipeline (01_foundations/etl_pipeline.py, exactly as the container does) against it, and
checks four things:

  1. exit code is 2 (the code the pipeline uses for "stopped by the DQ gate")
  2. the failure names the expected dataset.check
  3. the gate stopped at the expected stage (raw vs clean)
  4. NO clean data output was written (only diagnostic DQ reports)

A baseline scenario with untouched data must exit 0 and write all outputs. With --docker
the same duplicate-key scenario is also run inside the presight-etl image.

Writes outputs/results/Akanksha/04_infrastructure/dq_gate_proof.{json,md}.
Exit code 0 only if EVERY scenario behaved as expected.

    python solutions/submissions/Akanksha/04_infrastructure/dq_gate_demo.py [--docker]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))


def repo_root():
    d = HERE
    for _ in range(7):
        if os.path.isdir(os.path.join(d, "datasets")):
            return d
        d = os.path.dirname(d)
    return os.getcwd()


ROOT = repo_root()
DATASETS = os.path.join(ROOT, "datasets")
ETL = os.path.join(ROOT, "solutions", "submissions", "Akanksha", "01_foundations", "etl_pipeline.py")
OUT_DIR = os.path.join(ROOT, "outputs", "results", "Akanksha", "04_infrastructure")
FILES = ("projects.csv", "employees.csv", "transactions.json", "employees_salary_history.csv")
CLEAN_OUTPUTS = ("projects_clean.csv", "employees_clean.csv", "transactions_clean.csv", "employees_salary_history_clean.csv")


# ------------------------------------------------------------------ scenario builders
def csv_edit(name, fn):
    def apply(dst):
        df = pd.read_csv(os.path.join(dst, name))
        fn(df)
        df.to_csv(os.path.join(dst, name), index=False)
    return apply


def txn_edit(fn):
    def apply(dst):
        path = os.path.join(dst, "transactions.json")
        with open(path, encoding="utf-8") as f:
            rows = json.load(f)
        fn(rows)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(rows, f)
    return apply


def dup_project_id(df):
    df.loc[5, "project_id"] = df.loc[4, "project_id"]


def project_start_after_end(df):
    i = df.index[df["start_date"].notna() & df["end_date"].notna()][0]
    df.loc[i, "start_date"], df.loc[i, "end_date"] = df.loc[i, "end_date"], df.loc[i, "start_date"]
    df.loc[i, "start_date"] = "2030-01-01"       # unambiguously after the end date


def txn_orphan_project(rows):
    rows[10]["project_id"] = "PRJ9999"


def txn_amount_mostly_missing(rows):
    for r in rows[: int(len(rows) * 0.4)]:
        r["amount"] = None


def txn_negative_amount(rows):
    rows[3]["amount"] = -50


def history_orphan_employee(df):
    df.loc[7, "employee_id"] = "EMP9999"


def history_broken_chain(df):
    i = df.index[df["previous_salary"].notna()][3]
    df.loc[i, "previous_salary"] = 1234


def history_hire_with_previous(df):
    i = df.index[df["change_type"] == "Hire"][0]
    df.loc[i, "previous_salary"] = 20000


SCENARIOS = [
    # name, description, mutation, expected exit, expected "dataset.check", expected stage
    ("baseline_good_data", "Untouched datasets", None, 0, None, None),
    ("duplicate_primary_key", "projects.project_id duplicated", csv_edit("projects.csv", dup_project_id), 2, "projects.uniqueness", "raw"),
    ("orphan_foreign_key", "a transaction references a project that does not exist", txn_edit(txn_orphan_project), 2, "transactions.referential_integrity", "raw"),
    ("key_column_mostly_missing", "40% of transactions.amount missing (completeness 59% < 80% on a key column)", txn_edit(txn_amount_mostly_missing), 2, "transactions.completeness", "raw"),
    ("negative_amount", "a transaction amount of -50 (passes the raw gate, caught at the clean gate)", txn_edit(txn_negative_amount), 2, "transactions.validity_numeric", "clean"),
    ("project_start_after_end", "a project whose start_date is after its end_date", csv_edit("projects.csv", project_start_after_end), 2, "projects.consistency", "clean"),
    ("history_orphan_employee", "salary history row for an employee that does not exist", csv_edit("employees_salary_history.csv", history_orphan_employee), 2, "employees_salary_history.referential_integrity", "raw"),
    ("history_broken_salary_chain", "a salary change that does not start from the previous salary", csv_edit("employees_salary_history.csv", history_broken_chain), 2, "employees_salary_history.consistency", "clean"),
    ("history_hire_row_with_previous_salary", "a 'Hire' record that claims a previous salary", csv_edit("employees_salary_history.csv", history_hire_with_previous), 2, "employees_salary_history.custom_rules", "clean"),
]


def prepare(mutation):
    work = tempfile.mkdtemp(prefix="dq_gate_")
    data, out = os.path.join(work, "datasets"), os.path.join(work, "outputs")
    os.makedirs(data)
    os.makedirs(out)
    for f in FILES:
        shutil.copy(os.path.join(DATASETS, f), os.path.join(data, f))
    if mutation:
        mutation(data)
    return work, data, out


def run_local(data, out):
    env = dict(os.environ, DATA_DIR=data, OUTPUT_DIR=out)
    return subprocess.run([sys.executable, ETL], env=env, capture_output=True, text=True, encoding="utf-8")


def run_docker(data, out):
    return subprocess.run(["docker", "run", "--rm", "-v", "%s:/app/datasets" % data, "-v", "%s:/app/outputs" % out, "presight-etl"],
                          capture_output=True, text=True, encoding="utf-8")


def judge(name, desc, proc, out, exp_exit, exp_check, exp_stage, runner):
    log = proc.stdout + proc.stderr
    written = sorted(os.listdir(out))
    clean_written = [f for f in written if f in CLEAN_OUTPUTS]
    stage = re.search(r"Data quality gate FAILED \((\w+) stage\)", log)
    blocked_by = sorted(set(re.findall(r"DQ FAIL \[(\w+)/\w+\] (\w+): .*\[BLOCKING\]", log)))
    blocked_by = ["%s.%s" % pair for pair in blocked_by]
    checks = [("exit code == %d" % exp_exit, proc.returncode == exp_exit)]
    if exp_exit == 0:
        checks.append(("all %d clean outputs written" % len(CLEAN_OUTPUTS), len(clean_written) == len(CLEAN_OUTPUTS)))
    else:
        checks += [
            ("blocked by %s" % exp_check, exp_check in blocked_by),
            ("stopped at the %s stage" % exp_stage, bool(stage) and stage.group(1) == exp_stage),
            ("no clean data output written", not clean_written),
            ("DQ report left on disk to explain why", any(f.startswith("dq_report_") for f in written)),
        ]
    return {"scenario": name, "description": desc, "runner": runner, "exit_code": proc.returncode,
            "stage": stage.group(1) if stage else None, "blocking_checks": blocked_by,
            "clean_outputs_written": clean_written, "checks": [{"check": c, "passed": ok} for c, ok in checks],
            "passed": all(ok for _, ok in checks)}


def render(results, started):
    lines = ["# DQ gate proof", "",
             "_Generated %s by `04_infrastructure/dq_gate_demo.py`. Each row corrupts a copy of the source data and runs the real "
             "pipeline against it. **Expected: the pipeline stops (exit 2) at the stated stage and writes no clean data.**_" % started, "",
             "| Scenario | What was corrupted | Runner | Exit | Stopped at | Blocked by | Clean data written | Result |",
             "|---|---|---|---|---|---|---|---|"]
    for r in results:
        lines.append("| %s | %s | %s | %d | %s | %s | %s | %s |" % (
            r["scenario"], r["description"], r["runner"], r["exit_code"], r["stage"] or "-",
            ", ".join(r["blocking_checks"]) or "-", "yes" if r["clean_outputs_written"] else "none",
            "PASS" if r["passed"] else "**FAIL**"))
    ok = all(r["passed"] for r in results)
    lines += ["", "**Overall: %s** (%d of %d scenarios behaved as expected)." % (
        "ALL PASS" if ok else "FAILURES", sum(r["passed"] for r in results), len(results)), "",
        "Why two stages: the **raw** gate only blocks on structural problems (duplicate keys, orphan keys, a key column "
        "below 80% complete) so a bad extract never reaches the transform. Value problems (a negative amount, start after end) are "
        "legitimate things the cleaning step may fix, so they are checked on the **clean** data, where anything still wrong blocks the write."]
    return "\n".join(lines) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--docker", action="store_true", help="also run the duplicate-key scenario inside the presight-etl image")
    args = ap.parse_args()
    started = datetime.now().strftime("%Y-%m-%d %H:%M")
    results, workdirs = [], []
    try:
        for name, desc, mutation, exp_exit, exp_check, exp_stage in SCENARIOS:
            work, data, out = prepare(mutation)
            workdirs.append(work)
            proc = run_local(data, out)
            r = judge(name, desc, proc, out, exp_exit, exp_check, exp_stage, "python")
            results.append(r)
            print("[%s] %-40s exit=%d stage=%s blocked_by=%s" % ("PASS" if r["passed"] else "FAIL", name, r["exit_code"], r["stage"], r["blocking_checks"]))
            if not r["passed"]:
                print((proc.stdout + proc.stderr)[-1500:])
        if args.docker:
            name, desc, mutation, exp_exit, exp_check, exp_stage = SCENARIOS[1]
            work, data, out = prepare(mutation)
            workdirs.append(work)
            r = judge(name + "_in_docker", desc + " (inside the container)", run_docker(data, out), out, exp_exit, exp_check, exp_stage, "docker")
            results.append(r)
            print("[%s] %-40s exit=%d stage=%s" % ("PASS" if r["passed"] else "FAIL", r["scenario"], r["exit_code"], r["stage"]))
    finally:
        for w in workdirs:
            shutil.rmtree(w, ignore_errors=True)

    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "dq_gate_proof.json"), "w", encoding="utf-8") as f:
        json.dump({"generated": started, "all_passed": all(r["passed"] for r in results), "scenarios": results}, f, indent=2)
    with open(os.path.join(OUT_DIR, "dq_gate_proof.md"), "w", encoding="utf-8") as f:
        f.write(render(results, started))
    ok = all(r["passed"] for r in results)
    print("\n%d/%d scenarios behaved as expected" % (sum(r["passed"] for r in results), len(results)))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
