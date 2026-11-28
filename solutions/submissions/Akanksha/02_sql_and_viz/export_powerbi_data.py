"""
Presight - Task 2.4 helper: export the star schema as CSVs that Power BI Desktop can load directly.
Author: Akanksha Shreya

Runs 01_foundations/data_model.sql in a fresh in-memory DuckDB (same as run_sql_workflow.py), then
writes each warehouse table to CSV. Two convenience columns are added for the required visuals:
  * dim_date.year_month      - 'YYYY-MM' text axis for the monthly spend line chart
  * dim_vendor.vendor_group  - vendor name for the top-5 vendors by spend, otherwise 'Other' (donut chart)

Prerequisite: the ETL has produced outputs/*_clean.csv.
    python solutions/submissions/Akanksha/02_sql_and_viz/export_powerbi_data.py [--out DIR]
Default output: outputs/results/Akanksha/02_sql_and_viz/powerbi_data/
Then follow POWERBI_BUILD_GUIDE.md (same folder as this script).
"""
from __future__ import annotations

import argparse
import os
import sys

import duckdb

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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(ROOT, "outputs", "results", "Akanksha", "02_sql_and_viz", "powerbi_data"))
    args = ap.parse_args()

    os.chdir(ROOT)  # the SQL uses repo-relative paths
    con = duckdb.connect(":memory:")
    for stmt in con.extract_statements(open(SQL_FILE, encoding="utf-8").read()):
        con.execute(stmt)

    os.makedirs(args.out, exist_ok=True)
    exports = {
        "fact_transactions": "SELECT * FROM fact_transactions",
        "dim_project": "SELECT * FROM dim_project",
        "dim_employee": "SELECT * FROM dim_employee",
        "bridge_employee_project": "SELECT * FROM bridge_employee_project",
        "dim_date": "SELECT *, CAST(year AS VARCHAR) || '-' || LPAD(CAST(month AS VARCHAR), 2, '0') AS year_month FROM dim_date",
        "dim_vendor": """
            WITH spend AS (
                SELECT v.vendor_key, COALESCE(SUM(f.amount), 0) AS spend
                FROM dim_vendor v LEFT JOIN fact_transactions f USING (vendor_key) GROUP BY v.vendor_key),
            ranked AS (SELECT vendor_key, ROW_NUMBER() OVER (ORDER BY spend DESC) AS rnk FROM spend)
            SELECT v.*, CASE WHEN r.rnk <= 5 THEN v.vendor_name ELSE 'Other' END AS vendor_group
            FROM dim_vendor v JOIN ranked r USING (vendor_key)""",
    }
    for name, query in exports.items():
        path = os.path.join(args.out, name + ".csv").replace("\\", "/")
        con.execute("COPY (%s) TO '%s' (HEADER, DELIMITER ',')" % (query, path))
        n = con.execute("SELECT COUNT(*) FROM read_csv_auto('%s')" % path).fetchone()[0]
        print("%-26s %7d rows -> %s" % (name, n, path))
    print("\nNext: open Power BI Desktop and follow POWERBI_BUILD_GUIDE.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
