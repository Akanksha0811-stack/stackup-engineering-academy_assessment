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


class DuckDBProfileUnsupported(Exception):
    """DuckDB 2.x writes its JSON profile in a different layout from the 1.x one parsed below."""


def duckdb_trimmed_plan(con, query):
    """EXPLAIN ANALYZE as a compact operator tree: operator, join / filter condition, rows and time.

    Built from DuckDB's own JSON profile, with the projection operators left out (they only compress
    and decompress strings), the optional join min/max bounds left out, and the slowest operator marked,
    so the bottleneck is readable in a comment. Raises DuckDBProfileUnsupported if the profile does not
    have the 1.x layout (requirements.txt pins duckdb to 1.5.x).
    """
    path = os.path.join(tempfile.gettempdir(), "presight_duckdb_profile.json")
    con.execute("PRAGMA enable_profiling='json'")
    con.execute("PRAGMA profiling_output='%s'" % path.replace("\\", "/"))
    con.execute(query).fetchall()
    con.execute("PRAGMA disable_profiling")
    with open(path, encoding="utf-8") as f:
        profile = json.load(f)

    ops = []

    def walk(node, depth):
        name = node.get("operator_name")
        if name and name != "PROJECTION":
            ops.append((depth, node))
            depth += 1
        for child in node.get("children", []):
            walk(child, depth)

    walk(profile, 0)
    if not ops or "latency" not in profile or any("operator_timing" not in node for _, node in ops):
        raise DuckDBProfileUnsupported("the profile written by duckdb %s has no operator tree in the 1.x layout" % duckdb.__version__)
    slowest = max(ops, key=lambda d_n: d_n[1]["operator_timing"])[1]

    def detail(node):
        info = node.get("extra_info") or {}
        if node["operator_name"] == "SEQ_SCAN":
            text = info.get("Table", "").replace("memory.main.", "")
            if info.get("Filters"):
                text += " WHERE " + str(info["Filters"])
            if info.get("Dynamic Filters") and not str(info["Dynamic Filters"]).startswith("optional:"):
                text += " + DYNAMIC FILTER " + str(info["Dynamic Filters"])   # derived at run time, pushed into the scan
            return text
        for key in ("Conditions", "Order By", "Aggregates"):
            if key in info:
                value = info[key]
                return ", ".join(value) if isinstance(value, list) else str(value)
        return ""

    lines = ["total %.2f ms, %d rows returned, %d rows scanned in total" % (
        profile["latency"] * 1000, profile["rows_returned"], profile["cumulative_rows_scanned"])]
    for depth, node in ops:
        label = ("%s%s %s" % ("  " * depth, node["operator_name"], detail(node))).rstrip()
        scanned = " (scans %d)" % node["operator_rows_scanned"] if node.get("operator_rows_scanned") else ""
        lines.append("%s  rows=%d%s  %.2f ms%s" % (label, node["operator_cardinality"], scanned,
                                                   node["operator_timing"] * 1000,
                                                   "   <-- slowest operator" if node is slowest else ""))
    return "\n".join(lines)


def write_trimmed_plans(frames, original, rewritten, index_ddl, out_path=None):
    """query_plans_trimmed.txt: the four plans quoted in section 4 of data_model.sql (no timing benchmark).

    If the installed DuckDB cannot produce the 1.x-style plan, the two DuckDB plans are skipped with a
    "# DuckDB plans skipped" note at the top of the file. The committed evidence file (out_path=None) is then
    left untouched rather than overwritten with a partial one.
    """
    con = duckdb.connect()
    for name, df in frames.items():
        con.register("_%s" % name, df)
        con.execute("CREATE TABLE %s AS SELECT * FROM _%s" % (name, name))
    db = sqlite3.connect(":memory:")
    for name, df in frames.items():
        df.to_sql(name, db, index=False)
    db.execute("PRAGMA automatic_index=OFF")
    sqlite_plan = lambda q: "\n".join("%s %s" % (r[0], r[3]) for r in db.execute("EXPLAIN QUERY PLAN " + q))  # noqa: E731
    note, parts = None, []
    try:
        parts = ["=== DuckDB EXPLAIN ANALYZE (trimmed) - ORIGINAL, no indexes ===\n" + duckdb_trimmed_plan(con, original),
                 "=== DuckDB EXPLAIN ANALYZE (trimmed) - REWRITTEN, no indexes ===\n" + duckdb_trimmed_plan(con, rewritten)]
    except DuckDBProfileUnsupported as e:
        note = "# DuckDB plans skipped: %s. Install duckdb 1.5.x (see requirements.txt) to regenerate them." % e
    parts.append("=== SQLite EXPLAIN QUERY PLAN - ORIGINAL, no indexes ===\n" + sqlite_plan(original))
    for stmt in index_ddl:
        db.execute(stmt)
    db.execute("ANALYZE")
    parts.append("=== SQLite EXPLAIN QUERY PLAN - REWRITTEN, with the section 4c indexes ===\n" + sqlite_plan(rewritten))
    if note:
        print(note)
    if note and out_path is None:
        print("query_plans_trimmed.txt was not rewritten (the committed copy has all four plans).")
        return parts
    out_path = out_path or os.path.join(OUT_DIR, "query_plans_trimmed.txt")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        f.write((note + "\n\n" if note else "") + "\n\n".join(parts) + "\n")
    return parts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=15)
    ap.add_argument("--min-speedup", type=float, default=10.0,
                    help="fail if COMBINED speedup on the nested-loop engine is below this")
    ap.add_argument("--plans-only", action="store_true",
                    help="only write query_plans_trimmed.txt (no timings, leaves query_benchmark.json untouched)")
    ap.add_argument("--out", help="with --plans-only: write the trimmed plans to this file instead of the committed evidence file")
    args = ap.parse_args()

    text = open(SQL_FILE, encoding="utf-8").read()
    original, rewritten = block(text, "ORIGINAL_QUERY"), block(text, "REWRITTEN_QUERY")
    index_ddl = split_statements(block(text, "INDEXES"))

    frames = {n: pd.read_csv(os.path.join(OUTPUTS, "%s_clean.csv" % n)) for n in ("employees", "projects", "transactions")}
    print("rows:", {k: len(v) for k, v in frames.items()})
    if args.plans_only:
        print("\n\n".join(write_trimmed_plans(frames, original, rewritten, index_ddl, args.out)))
        return 0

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
    write_trimmed_plans(frames, original, rewritten, index_ddl)

    print(json.dumps(report["engines"], indent=2))
    print("result rows (identical across all variants):", len(reference))
    ok = lite["combined_speedup"] >= args.min_speedup
    print("SQLite combined speedup %.1fx (required >= %.0fx): %s" % (lite["combined_speedup"], args.min_speedup, "OK" if ok else "FAILED"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
