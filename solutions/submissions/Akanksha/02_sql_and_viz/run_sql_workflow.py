"""
Presight - run the complete SQL workflow end to end and VERIFY it.
Author: Akanksha Shreya

Executes solutions/submissions/Akanksha/01_foundations/data_model.sql statement by
statement in a brand-new in-memory DuckDB (schema -> load -> SCD2 validation ->
business questions Q1-Q6 -> query-optimisation section), then asserts the things the
panel found broken:

  * the file runs from start to finish with no error
  * dim_employee has no inverted, overlapping or gapped validity periods
  * a same-day change (EMP0084, 2025-03-02) yields one valid row, not an inverted one
  * every current SCD2 salary equals employees.csv
  * bridge_employee_project is populated
  * missing transaction amounts are NULL + flagged, not zero
  * the original and rewritten optimisation queries return identical results

Prerequisite: the ETL has produced outputs/*_clean.csv
    python solutions/submissions/Akanksha/01_foundations/etl_pipeline.py
Run:
    python solutions/submissions/Akanksha/02_sql_and_viz/run_sql_workflow.py
Exit code 0 = everything passed. Results: outputs/results/Akanksha/02_sql_and_viz/ (and the SCD2 / bridge
validation evidence for Task 1.2 in outputs/results/Akanksha/01_foundations/)
"""
from __future__ import annotations

import json
import math
import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import datetime

import duckdb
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
SQL_FILE = os.path.join(ROOT, "solutions", "submissions", "Akanksha", "01_foundations", "data_model.sql")
OUT_DIR = os.path.join(ROOT, "outputs", "results", "Akanksha", "02_sql_and_viz")
OUT_DIR_P1 = os.path.join(ROOT, "outputs", "results", "Akanksha", "01_foundations")

CHECKS = []


def check(name, ok, detail=""):
    CHECKS.append({"check": name, "passed": bool(ok), "detail": str(detail)})
    print("[%s] %s %s" % ("PASS" if ok else "FAIL", name, ("- " + str(detail)) if detail != "" else ""))


def block(text, name):
    m = re.search(r"--\s*BEGIN %s\s*\n(.*?)\n--\s*END %s" % (name, name), text, re.S)
    return m.group(1).strip()


def main():
    os.chdir(ROOT)  # the SQL uses repo-relative paths
    for f in ("projects_clean.csv", "employees_clean.csv", "transactions_clean.csv", "employees_salary_history_clean.csv"):
        if not os.path.exists(os.path.join("outputs", f)):
            print("missing outputs/%s - run the ETL first (01_foundations/etl_pipeline.py)" % f)
            return 2

    sql = open(SQL_FILE, encoding="utf-8").read()
    con = duckdb.connect(":memory:")
    statements = con.extract_statements(sql)
    results, started = [], time.time()
    for i, stmt in enumerate(statements, 1):
        text = stmt.query.strip()
        text = re.sub(r"^(?:\s*--[^\n]*\n)+", "", text).strip()  # drop leading comment lines so SELECTs are recognised
        try:
            con.execute(stmt)
            rows = con.fetchall() if con.description else []
            cols = [d[0] for d in con.description] if con.description else []
        except Exception as exc:
            print("SQL FILE FAILED at statement %d:\n%s\n-> %s" % (i, text[:400], exc))
            return 1
        results.append({"n": i, "sql": " ".join(text.split())[:110], "rows": len(rows), "cols": cols, "head": rows[:5]})
    check("data_model.sql runs start to finish on an empty database",
          True, "%d statements in %.1fs" % (len(statements), time.time() - started))

    q = lambda s: con.execute(s).fetchall()  # noqa: E731

    # ---- SCD2 integrity
    check("SCD2: no employee has two current rows", not q("SELECT 1 FROM dim_employee WHERE is_current GROUP BY employee_id HAVING COUNT(*)>1"))
    check("SCD2: every employee has exactly one current row",
          q("SELECT COUNT(DISTINCT employee_id) FROM dim_employee WHERE is_current")[0][0] == 1000)
    check("SCD2: no inverted periods (valid_to < valid_from)", q("SELECT COUNT(*) FROM dim_employee WHERE valid_to < valid_from")[0][0] == 0)
    check("SCD2: no overlapping periods", q("""SELECT COUNT(*) FROM dim_employee a JOIN dim_employee b
        ON a.employee_id=b.employee_id AND a.employee_key<b.employee_key
        WHERE a.valid_from<=b.valid_to AND b.valid_from<=a.valid_to""")[0][0] == 0)
    check("SCD2: no gaps between consecutive versions", q("""SELECT COUNT(*) FROM (SELECT valid_to, LEAD(valid_from) OVER
        (PARTITION BY employee_id ORDER BY valid_from) nf FROM dim_employee) WHERE nf IS NOT NULL AND nf <> valid_to + INTERVAL 1 DAY""")[0][0] == 0)

    hist = pd.read_csv(os.path.join("outputs", "employees_salary_history_clean.csv"))   # the gated file the SQL loads
    emp = pd.read_csv(os.path.join("outputs", "employees_clean.csv"))
    expected = hist.drop_duplicates(["employee_id", "effective_date"]).shape[0] + (~emp.employee_id.isin(hist.employee_id)).sum()
    got = q("SELECT COUNT(*) FROM dim_employee")[0][0]
    check("SCD2: version count = distinct (employee, effective_date) + employees without history", got == expected,
          "dim_employee=%d expected=%d (same-day duplicates in source: %d)" % (got, expected, len(hist) - hist.drop_duplicates(["employee_id", "effective_date"]).shape[0]))

    e84 = q("SELECT valid_from, valid_to, salary, level, is_current FROM dim_employee WHERE employee_id='EMP0084' ORDER BY valid_from DESC LIMIT 2")
    check("Same-day change (EMP0084 on 2025-03-02) is one valid, non-inverted version",
          len(e84) == 2 and e84[0][4] and e84[0][0] == pd.Timestamp("2025-03-02").date() and e84[1][1] < e84[0][0],
          "latest version from %s salary %s (%s)" % (e84[0][0], e84[0][2], e84[0][3]))

    mism = q("""SELECT d.employee_id, d.salary, e.salary FROM dim_employee d
        JOIN read_csv_auto('outputs/employees_clean.csv') e USING (employee_id) WHERE d.is_current AND d.salary <> e.salary""")
    check("SCD2: current-version salary equals employees.csv for every employee", not mism, "%d mismatches %s" % (len(mism), mism[:3]))

    # ---- bridge
    bridge = q("SELECT COUNT(*), COUNT(DISTINCT employee_key), COUNT(DISTINCT project_key) FROM bridge_employee_project")[0]
    check("bridge_employee_project is populated", bridge[0] > 0, "%d rows, %d employees, %d projects" % bridge)
    pm = q("SELECT COUNT(*) FROM bridge_employee_project WHERE role_on_project='Manager'")[0][0]
    pm_expected = q("SELECT COUNT(DISTINCT (project_manager_id, project_id)) FROM read_csv_auto('outputs/projects_clean.csv') WHERE project_manager_id IS NOT NULL")[0][0]
    check("every project manager appears in the bridge as 'Manager'", pm == pm_expected, "%d of %d" % (pm, pm_expected))

    # ---- facts
    fx = q("SELECT COUNT(*), SUM(CASE WHEN amount IS NULL THEN 1 ELSE 0 END), SUM(CASE WHEN is_amount_missing THEN 1 ELSE 0 END), SUM(CASE WHEN amount = 0 THEN 1 ELSE 0 END) FROM fact_transactions")[0]
    check("fact_transactions loaded all rows", fx[0] == 50000, fx[0])
    check("missing amounts are NULL and flagged (never zero)", fx[1] == fx[2] and fx[1] > 0 and fx[3] == 0,
          "%d NULL amounts, %d flagged, %d zero amounts" % (fx[1], fx[2], fx[3]))
    check("fact rows resolve to a project and a date", q("SELECT COUNT(*) FROM fact_transactions WHERE project_key IS NULL OR date_key IS NULL")[0][0] == 0)

    # ---- optimisation section: both queries return the same rows
    text = sql
    a = sorted(map(str, q(block(text, "ORIGINAL_QUERY"))))
    b = sorted(map(str, q(block(text, "REWRITTEN_QUERY"))))
    check("Task 2.3: original and rewritten queries return identical results", a == b, "%d rows" % len(a))

    # ---- business questions executed (Q1..Q6 are part of the script; report their row counts)
    business = [r for r in results if r["sql"].upper().startswith(("SELECT", "WITH")) and r["rows"] >= 0]

    # ---- Q1 must leave out projects whose budget / actual_cost the ETL filled with 0 (flagged), and say how many
    proj = pd.read_csv(os.path.join("outputs", "projects_clean.csv"))
    unknown = proj.budget_was_missing | proj.actual_cost_was_missing
    known = proj[~unknown].groupby("department")[["budget", "actual_cost"]].sum()
    known["pct"] = (known.actual_cost / known.budget * 100).round(2)
    expected_q1 = known[known.pct > 90].pct.to_dict()
    q1_rows = next(r for r in business if r["sql"].startswith("SELECT department, SUM(budget)"))
    got_q1 = {row[0]: float(row[3]) for row in q1_rows["head"]}
    # The Q1 comment in data_model.sql hard-codes the exclusion counts; fail if they stop matching the data.
    neither = int((proj.budget_was_missing & proj.actual_cost_was_missing).sum())
    cost_only = int((proj.actual_cost_was_missing & ~proj.budget_was_missing).sum())
    c = re.search(r"(\d+) of (\d+) projects are excluded \((\d+) with neither value, (\d+) with a budget but no recorded cost\)", sql)
    comment_ok = bool(c) and tuple(map(int, c.groups())) == (int(unknown.sum()), len(proj), neither, cost_only)
    check("Q1 excludes projects with unknown (zero-filled) budget or cost",
          got_q1 == expected_q1 and q1_rows["rows"] == len(expected_q1) and comment_ok,
          "%d projects excluded; Q1 returns %d departments %s; counts in the Q1 comment %s the data" % (
              unknown.sum(), q1_rows["rows"], got_q1, "match" if comment_ok else "DO NOT match"))

    # ---- V7: approved transactions that lost their approver in the fact load (reported, expected count in the comment)
    txn = pd.read_csv(os.path.join("outputs", "transactions_clean.csv"), parse_dates=["transaction_date"])
    txn = txn[txn.approved_by.notna()]
    first_known = pd.concat([pd.to_datetime(emp.set_index("employee_id").hire_date),
                             pd.to_datetime(hist.groupby("employee_id").effective_date.min())], axis=1).min(axis=1)
    expected_v7 = int((txn.transaction_date < txn.approved_by.map(first_known)).sum())
    v7 = next(r for r in results if r["sql"].startswith("SELECT COUNT(*) AS approved_rows_without_employee_key"))
    got_v7 = int(v7["head"][0][0])
    m7 = re.search(r"Expected: (\d+) on this dataset", sql)
    check("V7: approved transactions without an employee_key are counted, not hidden",
          got_v7 == expected_v7 and bool(m7) and int(m7.group(1)) == got_v7,
          "SQL finds %d; independent pandas count (date before approver's first known date) = %d; comment says %s" % (
              got_v7, expected_v7, m7.group(1) if m7 else "n/a"))

    # ---- Flag 12: the SCD2 build reads the gated, cleaned salary history, not the raw extract
    check("dim_employee is built from outputs/employees_salary_history_clean.csv (not the raw file)",
          "read_csv_auto('outputs/employees_salary_history_clean.csv')" in sql
          and "read_csv_auto('datasets/employees_salary_history.csv')" not in sql)

    # ---- Flags 14-16: the numbers quoted in the Q2 / Q3 / Q5 comments must match the data
    by_manager = q("SELECT MAX(c) FROM (SELECT COUNT(*) c FROM dim_project WHERE status = 'In Progress' GROUP BY project_manager_id)")[0][0]
    m2 = re.search(r"per individual manager is (\d+), so none exceed", sql)
    q2_rows = next(r for r in results if r["sql"].startswith("SELECT e.full_name, e.email, COUNT(*)"))["rows"]
    check("Q2: 0 rows, and the max active projects per manager stated in its comment is right",
          q2_rows == 0 and bool(m2) and int(m2.group(1)) == by_manager, "max per manager = %s, comment says %s" % (by_manager, m2.group(1) if m2 else "n/a"))

    top_vendor = q("SELECT vendor_name, ROUND(SUM(amount) / SUM(SUM(amount)) OVER () * 100, 2) FROM fact_transactions f "
                   "JOIN dim_vendor v USING (vendor_key) GROUP BY vendor_name ORDER BY 2 DESC LIMIT 1")[0]
    m3 = re.search(r"largest, (.+?), has (\d+\.\d+)% of total spend", sql)
    q3_rows = next(r for r in results if r["sql"].startswith("WITH vendor_totals"))["rows"]
    check("Q3: 0 rows, and the top vendor named in its comment is right",
          q3_rows == 0 and bool(m3) and m3.group(1) == top_vendor[0] and float(m3.group(2)) == float(top_vendor[1]),
          "top vendor %s %.2f%%, comment says %s" % (top_vendor[0], top_vendor[1], "%s %s%%" % m3.groups() if m3 else "n/a"))

    monthly = con.execute("SELECT d.year * 12 + d.month AS mi, strftime(make_date(d.year, d.month, 1), '%Y-%m') AS ym, f.category, "
                          "SUM(f.amount) AS spend FROM fact_transactions f JOIN dim_date d ON d.date_key = f.date_key "
                          "GROUP BY 1, 2, 3").fetchdf().sort_values(["category", "mi"])
    span = monthly.groupby("category").mi.agg(["min", "max", "count"])
    gap_months = int((span["max"] - span["min"] + 1 - span["count"]).sum())
    m5 = re.search(r"(\d+) such gap months exist", sql)
    monthly["prev_mi"] = monthly.groupby("category").mi.shift()
    monthly["prev_spend"] = monthly.groupby("category").spend.shift()
    adjacent = (monthly.prev_mi == monthly.mi - 1) & (monthly.prev_spend != 0)
    monthly["expected"] = ((monthly.spend - monthly.prev_spend) / monthly.prev_spend * 100).where(adjacent).round(2)
    q5 = next(r for r in results if r["sql"].startswith("WITH monthly AS"))
    q5_rows = {(r[1], r[0]): r[4] for r in con.execute(statements[q5["n"] - 1]).fetchall()}
    mismatch = [(k, got, exp) for k, got, exp in ((k, q5_rows.get((r.category, r.ym)), r.expected)
                for r in monthly.itertuples() for k in [(r.category, r.ym)])
                if not ((got is None and (exp is None or math.isnan(exp))) or (got is not None and not math.isnan(exp) and abs(got - exp) < 0.01))]
    check("Q5: month-over-month is NULL unless the previous row is the previous calendar month; gap count in its comment is right",
          not mismatch and len(q5_rows) == len(monthly) and bool(m5) and int(m5.group(1)) == gap_months,
          "%d rows, %d gap months (comment says %s), %d month-over-month values differ from the independent calculation" % (
              len(q5_rows), gap_months, m5.group(1) if m5 else "n/a", len(mismatch)))

    # ---- Flag 17: each plan pasted in section 4 must match the real plan, as one contiguous block.
    # Only the plan structure is compared: DuckDB timings, the "slowest operator" marker and the leading step
    # numbers of SQLite's plan (they differ between SQLite versions) are ignored. The plans are generated into a
    # temporary file, so this check never rewrites the committed query_plans_trimmed.txt.
    bench = os.path.join(HERE, "benchmark_query_optimisation.py")
    plan_line = lambda s: re.sub(r"^\d+\s+(?=[A-Z])", "", re.sub(r"\s+\d+\.\d+ ms(\s+<-- slowest operator)?$", "", s.strip()))  # noqa: E731
    plans, notes, current, failure = [], [], None, ""
    with tempfile.TemporaryDirectory() as tmp:
        plans_file = os.path.join(tmp, "query_plans_trimmed.txt")
        run = subprocess.run([sys.executable, bench, "--plans-only", "--out", plans_file],
                             capture_output=True, text=True, cwd=ROOT)
        if run.returncode != 0:
            failure = "plan generation failed: " + ((run.stderr or run.stdout).strip().splitlines() or ["no output"])[-1]
        else:
            with open(plans_file, encoding="utf-8") as f:
                for line in f:
                    if line.startswith("==="):
                        current = [line.strip(), []]
                        plans.append(current)
                    elif line.startswith("#"):
                        notes.append(line.strip())
                    elif current and line.strip() and not line.startswith("total "):
                        current[1].append(plan_line(line.rstrip()))
    comment_lines = [plan_line(l[2:]) for l in sql.splitlines() if l.startswith("--")]

    def pasted(block):
        n = len(block)
        return any(comment_lines[i:i + n] == block for i in range(len(comment_lines) - n + 1))

    not_pasted = [title for title, block in plans if not pasted(block)]
    expected_plans = 2 if notes else 4   # the two DuckDB plans are skipped when DuckDB cannot produce the 1.x profile
    check("Section 4: each real plan (DuckDB and SQLite, before and after) is pasted in data_model.sql, comparing structure only",
          not failure and len(plans) == expected_plans and not not_pasted,
          failure or "%d plans, %d lines checked%s%s" % (len(plans), sum(len(b) for _, b in plans),
                                                         (", not matching: " + not_pasted[0]) if not_pasted else "",
                                                         (" (%s)" % notes[0].lstrip("# ")) if notes else ""))

    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "sql_workflow_run.json"), "w", encoding="utf-8") as f:
        json.dump({"run": datetime.now().isoformat(timespec="seconds"), "statements": len(statements),
                   "checks": CHECKS, "all_passed": all(c["passed"] for c in CHECKS)}, f, indent=2)
    with open(os.path.join(OUT_DIR, "sql_workflow_results.txt"), "w", encoding="utf-8") as f:
        f.write("Statement-by-statement results of data_model.sql (%s)\n\n" % datetime.now().isoformat(timespec="seconds"))
        for r in business:
            f.write("#%d %s\n   rows=%d cols=%s\n" % (r["n"], r["sql"], r["rows"], r["cols"]))
            for row in r["head"]:
                f.write("   %s\n" % (tuple(str(v) for v in row),))
            f.write("\n")
    failed = [c for c in CHECKS if not c["passed"]]

    # Task 1.2 evidence belongs to Pillar 1: validation queries V1-V6 (everything before Q1) and the SCD2/bridge checks.
    q1 = next(i for i, r in enumerate(business) if r["sql"].startswith("SELECT department, SUM(budget)"))
    scd2_checks = [c for c in CHECKS if c["check"].startswith(("SCD2", "Same-day", "bridge", "every project manager", "V7"))]
    os.makedirs(OUT_DIR_P1, exist_ok=True)
    with open(os.path.join(OUT_DIR_P1, "scd2_validation_results.txt"), "w", encoding="utf-8") as f:
        f.write("Task 1.2 - SCD2 / bridge validation (data_model.sql run on an empty DuckDB, %s)\n\n" % datetime.now().isoformat(timespec="seconds"))
        f.write("Assertions\n")
        for c in scd2_checks:
            f.write("  [%s] %s %s\n" % ("PASS" if c["passed"] else "FAIL", c["check"], ("- " + c["detail"]) if c["detail"] else ""))
        f.write("\nValidation queries (zero rows = integrity holds)\n\n")
        for r in business[:q1]:
            f.write("#%d %s\n   rows=%d cols=%s\n" % (r["n"], r["sql"], r["rows"], r["cols"]))
            for row in r["head"]:
                f.write("   %s\n" % (tuple(str(v) for v in row),))
            f.write("\n")
    print("\n%d/%d checks passed" % (len(CHECKS) - len(failed), len(CHECKS)))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
