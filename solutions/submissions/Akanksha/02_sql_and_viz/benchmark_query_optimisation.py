"""
Presight - Task 2.3: reproducible query-optimisation benchmark.
Author: Akanksha Shreya

Reads the ORIGINAL query, the REWRITTEN query and the production INDEX DDL straight
out of 01_foundations/data_model.sql (between the BEGIN/END markers), so the SQL file
is the single source of truth, then measures them on the cleaned extracts
(500 projects, 1,000 employees, 50,000 transactions).

What is measured, and why it is split this way
----------------------------------------------
Three separate effects are reported, because lumping them together is how a
"10x" claim becomes misleading:

  1. REWRITE ONLY (CTEs, explicit joins, early filters)          - no indexes
  2. INDEXES ONLY (original query text + the 4c indexes)
  3. COMBINED     (rewritten query + indexes)  vs  the untuned baseline

Engines:
  * DuckDB  - columnar, hash joins, automatic filter push-down. Expect ~1x for every
              variant: the optimiser already does what the rewrite does by hand.
  * SQLite  - row store with nested-loop joins. The baseline runs with
              PRAGMA automatic_index=OFF and no declared indexes, i.e. a production
              table with no supporting indexes. This is where the rewrite + indexes
              from section 4c make a measurable difference.

Every variant must return the identical result set or the script fails.

Usage (from anywhere):
    python solutions/submissions/Akanksha/02_sql_and_viz/benchmark_query_optimisation.py [--runs 15] [--min-speedup 10]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import statistics
import sys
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
OUTPUTS = os.path.join(ROOT, "outputs")


def block(text, name):
    m = re.search(r"--\s*BEGIN %s\s*\n(.*?)\n--\s*END %s" % (name, name), text, re.S)
    if not m:
        raise SystemExit("marker block %s not found in data_model.sql" % name)
    return m.group(1).strip()


def timed(fn, runs):
    fn()
    fn()  # warm-up
    samples = []
    rows = None
    for _ in range(runs):
        t0 = time.perf_counter()
        rows = fn()
        samples.append((time.perf_counter() - t0) * 1000)
    samples.sort()
    return {"median_ms": round(statistics.median(samples), 2), "min_ms": round(samples[0], 2),
            "p90_ms": round(samples[max(int(len(samples) * 0.9) - 1, 0)], 2), "runs": runs}, rows


def norm(rows):
    return sorted(tuple("" if v is None else str(v) for v in r) for r in rows)


def split_statements(sql):
    sql = re.sub(r"--[^\n]*", "", sql)
    return [s.strip() for s in sql.split(";") if s.strip()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=15)
    ap.add_argument("--min-speedup", type=float, default=10.0,
                    help="fail if COMBINED speedup on the nested-loop engine is below this")
    args = ap.parse_args()

    text = open(SQL_FILE, encoding="utf-8").read()
    original, rewritten = block(text, "ORIGINAL_QUERY"), block(text, "REWRITTEN_QUERY")
    index_ddl = split_statements(block(text, "INDEXES"))

    frames = {n: pd.read_csv(os.path.join(OUTPUTS, "%s_clean.csv" % n)) for n in ("employees", "projects", "transactions")}
    print("rows:", {k: len(v) for k, v in frames.items()})

    report = {"generated": datetime.now().isoformat(timespec="seconds"), "runs_per_variant": args.runs,
              "rows": {k: len(v) for k, v in frames.items()}, "engines": {}}
    plans = []
    reference = None

    def check(rows, label):
        nonlocal reference
        n = norm(rows)
        if reference is None:
            reference = n
        if n != reference:
            raise SystemExit("RESULT MISMATCH in %s: %d rows vs reference %d" % (label, len(n), len(reference)))

    # ------------------------------------------------------------ DuckDB
    con = duckdb.connect()
    for name, df in frames.items():
        con.register("_%s" % name, df)
        con.execute("CREATE TABLE %s AS SELECT * FROM _%s" % (name, name))
    duck = {}
    for label, q in (("original", original), ("rewritten", rewritten)):
        duck["%s_no_index" % label], rows = timed(lambda q=q: con.execute(q).fetchall(), args.runs)
        check(rows, "duckdb/%s/no_index" % label)
    plans.append("=== DuckDB EXPLAIN ANALYZE - ORIGINAL (no indexes) ===\n" + str(con.execute("EXPLAIN ANALYZE " + original).fetchall()[0][1]))
    plans.append("=== DuckDB EXPLAIN ANALYZE - REWRITTEN (no indexes) ===\n" + str(con.execute("EXPLAIN ANALYZE " + rewritten).fetchall()[0][1]))
    for stmt in index_ddl:
        con.execute(stmt)
    for label, q in (("original", original), ("rewritten", rewritten)):
        duck["%s_with_indexes" % label], rows = timed(lambda q=q: con.execute(q).fetchall(), args.runs)
        check(rows, "duckdb/%s/indexes" % label)
    duck["rewrite_only_speedup"] = round(duck["original_no_index"]["median_ms"] / duck["rewritten_no_index"]["median_ms"], 2)
    duck["combined_speedup"] = round(duck["original_no_index"]["median_ms"] / duck["rewritten_with_indexes"]["median_ms"], 2)
    report["engines"]["duckdb"] = duck

    # ------------------------------------------------------------ SQLite (nested loop, no auto-index)
    db = sqlite3.connect(":memory:")
    for name, df in frames.items():
        df.to_sql(name, db, index=False)
    db.execute("PRAGMA automatic_index=OFF")
    lite = {}
    for label, q in (("original", original), ("rewritten", rewritten)):
        lite["%s_no_index" % label], rows = timed(lambda q=q: db.execute(q).fetchall(), max(3, args.runs // 3))
        check(rows, "sqlite/%s/no_index" % label)
    plans.append("=== SQLite EXPLAIN QUERY PLAN - ORIGINAL (no indexes) ===\n" +
                 "\n".join("%s %s" % (r[0], r[3]) for r in db.execute("EXPLAIN QUERY PLAN " + original)))
    for stmt in index_ddl:
        db.execute(stmt)
    db.execute("ANALYZE")
    for label, q in (("original", original), ("rewritten", rewritten)):
        lite["%s_with_indexes" % label], rows = timed(lambda q=q: db.execute(q).fetchall(), args.runs)
        check(rows, "sqlite/%s/indexes" % label)
    plans.append("=== SQLite EXPLAIN QUERY PLAN - REWRITTEN (with indexes) ===\n" +
                 "\n".join("%s %s" % (r[0], r[3]) for r in db.execute("EXPLAIN QUERY PLAN " + rewritten)))
    base = lite["original_no_index"]["median_ms"]
    lite["rewrite_only_speedup"] = round(base / lite["rewritten_no_index"]["median_ms"], 2)
    lite["indexes_only_speedup"] = round(base / lite["original_with_indexes"]["median_ms"], 2)
    lite["combined_speedup"] = round(base / lite["rewritten_with_indexes"]["median_ms"], 2)
    lite["baseline"] = "original query, no indexes, automatic_index=OFF (nested loops)"
    report["engines"]["sqlite_nested_loop"] = lite

    report["result_rows"] = len(reference)
    report["all_variants_return_identical_results"] = True
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "query_benchmark.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    with open(os.path.join(OUT_DIR, "query_plans.txt"), "w", encoding="utf-8") as f:
        f.write("\n\n".join(plans) + "\n")

    print(json.dumps(report["engines"], indent=2))
    print("result rows (identical across all variants):", len(reference))
    ok = lite["combined_speedup"] >= args.min_speedup
    print("SQLite combined speedup %.1fx (required >= %.0fx): %s" % (lite["combined_speedup"], args.min_speedup, "OK" if ok else "FAILED"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
