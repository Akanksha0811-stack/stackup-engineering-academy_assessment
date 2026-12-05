# Submission Notes - Akanksha Shreya

Reassessment version. Everything below was run, and the evidence files are listed next to each claim. Where the result is not what the brief hoped for, it says so.

## Tools used

Development was assisted by GitHub Copilot (VS Code). I directed the work, reviewed every change, and ran and verified all results myself; the evidence files are listed in section 2. The Power BI dashboard was built and saved in Power BI Desktop.

## 1. How to run everything

Prerequisites: Python 3.9+ (tested on 3.14 locally, 3.11 in Docker, 3.8 in the Airflow image), Docker Desktop, Java 17 for local Spark.

```bash
python -m venv .venv && . .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt pyspark               # root requirements.txt has no PySpark line
```

| Task | Command (from repo root) | Expected result |
|---|---|---|
| 1.1 / 1.3 / 2.2 ETL | `python solutions/submissions/Akanksha/01_foundations/etl_pipeline.py` | ~1.4 s; writes `outputs/*_clean.csv`, `pipeline_summary.txt`, `dq_report_*.md`; exit 2 if the DQ gate blocks |
| 4.3 DQ tests | `python -m pytest solutions/submissions/Akanksha/tests -v` | 33 passed, 1 skipped on Windows (the skipped test is Linux-only; it passes as a non-root user in a Linux container) |
| 4.3 DQ gate proof | `python solutions/submissions/Akanksha/04_infrastructure/dq_gate_demo.py [--docker]` | corrupts copies of the data in 8 different ways, runs the real pipeline, asserts it stops (exit 2) at the right stage with no clean output; 10 scenarios in total = the good-data baseline + the 8 kinds of bad data + one of those repeated inside the Docker image, and all 10 behave as expected |
| 4.3 DQ CLI | `python solutions/submissions/Akanksha/04_infrastructure/dq_framework.py --stage clean` (or `--stage raw`) | summary + reports for all four datasets; exit 1 on a blocking failure |
| 2.4 Power BI data | `python solutions/submissions/Akanksha/02_sql_and_viz/export_powerbi_data.py`, then follow `02_sql_and_viz/POWERBI_BUILD_GUIDE.md` | star-schema CSVs used to build `outputs/presight_dashboard.pbix` by hand in Power BI Desktop (rebuild steps and check values in the guide) |
| 1.2 / 2.1 / 2.3 SQL | `python solutions/submissions/Akanksha/02_sql_and_viz/run_sql_workflow.py` | 22/22 checks pass (needs the ETL outputs first) |
| 2.3 benchmark | `python solutions/submissions/Akanksha/02_sql_and_viz/benchmark_query_optimisation.py` (add `--plans-only` to regenerate only the trimmed plans pasted in section 4) | identical 923-row results; 18x on the nested-loop engine |
| 3.1 Spark | `python solutions/submissions/Akanksha/03_big_data/spark_pipeline.py` | 5 Parquet tables in `outputs/spark/`; see Windows note below |
| 3.2 Kafka | `docker compose up -d zookeeper kafka` then `python solutions/submissions/Akanksha/03_big_data/kafka_streaming.py run` | resets topics, ~7 min, writes `outputs/kafka/summary.json` |
| 3.3 Airflow | `docker compose up -d` then `docker exec presight-airflow-scheduler airflow dags trigger presight_etl_pipeline`; UI at http://localhost:8081 (admin / admin) | DAG `presight_etl_pipeline`, report in `outputs/pipeline_report_*.txt` |
| 4.1 Docker | `docker build -t presight-etl .` then `docker run --rm -v "$(pwd)/outputs:/app/outputs" presight-etl` | **no datasets mount needed**; or `docker compose run --rm etl` (the `etl` service has the `etl` profile, so `docker compose up -d` does not start it) |

Notes: the container runs as the unprivileged user uid 10001 and only `/app/outputs` is writable by it (the code and the baked-in datasets are owned by root). On Linux, run the container with `--user $(id -u):$(id -g)` if the host `outputs/` folder itself is not writable by uid 10001. Existing files in `outputs/` do not need to be writable: the pipeline writes each output to a temporary name and renames it into place, so a read-only leftover (for example one written by Airflow) is replaced instead of failing with `PermissionError`. Local Spark on Windows needs `JAVA_HOME` set to a path **without spaces** (use the 8.3 short path) and falls back to a pandas/pyarrow writer when `winutils` is absent; on Linux/Docker it uses Spark's native writer.

## 2. Evidence (what was actually run)

| Area | Result | Evidence |
|---|---|---|
| ETL | 50,000 transactions in 1.4 s locally; in the container 7.7 s including container start, 1.77 s for the pipeline itself (target < 30 s) | `outputs/pipeline_summary.txt`, `outputs/results/Akanksha/01_foundations/etl_run_log.txt` (INFO detection report: one line for each of the six Task 1.3 categories, 0 results included. No status conflicts exist in the data: 0 Inactive employees manage projects, approve payments or manage people; 1,827 Paid transactions have no approver and are reported as a conflict, not rewritten) |
| DQ gate | 34 tests (33 run on Windows, 1 Linux-only); 6 required + 3 bonus check types + 4 extra types (allowed values, soft-unique keys, custom rules, cross-table date rule) over **all four datasets including salary history**; gate blocks on duplicate key / orphan key / key column < 80% / negative amount / start > end / unflagged salary-level mismatch / broken salary chain / Hire row with a previous salary; an approval dated before the approver's record is a warning only; a crashing check is a blocking failure | `tests/test_dq_gate.py`, `outputs/dq_report_*.md`, `outputs/dq_report_*_raw.md` |
| DQ gate proof | 10 scenarios, all behave as expected: the good-data baseline (must pass), 8 kinds of bad data, and one of those 8 repeated inside the Docker image. For each bad one the real pipeline is run on corrupted copies of the data and stops with exit 2 at the right stage (raw or clean), writes no clean output, and leaves a DQ report | `outputs/results/Akanksha/04_infrastructure/dq_gate_proof.md` / `.json` |
| SQL | Whole file runs on an empty DuckDB (47 statements); 22/22 assertions, including that the numbers quoted in the Q1, Q2, Q3, Q5 and V7 comments match the data and that the plans pasted in section 4 match the real ones; the SCD2 build reads the gated `employees_salary_history_clean.csv`; bridge has 69,830 rows; 0 inverted / overlapping / gapped SCD2 periods | `outputs/results/Akanksha/02_sql_and_viz/sql_workflow_run.json`, SCD2 / bridge validation in `outputs/results/Akanksha/01_foundations/scd2_validation_results.txt` |
| Query optimisation | Nested-loop row store: 164.6 ms to 9.0 ms = **18.3x** (indexes alone 16.0x, rewrite alone 0.71x). DuckDB ~1.0x. Same 923 rows in every variant. The EXPLAIN ANALYZE (DuckDB) and EXPLAIN QUERY PLAN (SQLite) plans, before and after, are pasted in section 4 of `data_model.sql` with the bottleneck operator marked | `query_benchmark.json`, `query_plans.txt`, `query_plans_trimmed.txt` |
| Spark | 99,996 events, 365 daily partitions 2025-01-01..2025-12-31, **no 2026 partition**; 55.7 s, ~1,800 events/s (Linux container, native writer); identical row counts to the Windows run | `outputs/results/Akanksha/03_big_data/spark_run_summary.json` |
| Kafka | Live broker: 8,333 January events produced and consumed, 14 Critical forwarded, 14 confirmed on the broker's topic offset, 19.2 msg/s | `outputs/kafka/summary.json` |
| Airflow | A run through the scheduler succeeded (Airflow 2.7.3, all 9 tasks); it covers all four datasets, and the `pipeline_summary.txt` it writes has the same sections as the standalone run (execution time, DQ gate results). Failure test (a salary-history row for a non-existent employee), re-run on 2026-12-05: `validate_data_quality` **failed at once with no retry** (a gate failure is an `AirflowFailException`; other errors keep `retries=2`), the 4 downstream tasks were `upstream_failed`, no clean outputs were written. Clean files are staged in `outputs/_staging/<run_id>/` after the clean-stage gate and only moved into `outputs/` by `load_to_output` | `outputs/pipeline_report_*.txt`, `outputs/results/Akanksha/04_infrastructure/airflow_gate_failure_evidence.txt` |
| Docker | Builds; runs as uid 10001 and cannot modify the code or datasets in the image; 467 MB (was 1.34 GB, then 489 MB); the task command works with no datasets mount (exit 0, 7.7 s including container start; the pipeline itself takes 1.77 s); bad data makes the container exit 2 with no data outputs | commands in section 1 |

## 3. Deviations from the brief (and why)

1. **`amount_aed` is NULL, not 0.0, for missing amounts.** The brief says nulls to 0.0; zero-filling silently dragged down every average (panel finding). They stay NULL with an `is_amount_missing` flag (740 rows). Projects' missing budget / actual cost *are* replaced by 0 as the brief says, but flagged, and derived percentages stay NULL.
2. **Docker installs `requirements-etl.txt`, not the root `requirements.txt`.** The root file carries Airflow, Kafka, great-expectations and more that the ETL never imports; installing it produced a 1.34 GB, unpinned image. The ETL file pins three packages.
3. **Docker runs `etl_pipeline.py`**, the completed pipeline, not the `etl_starter.py` stub (the stub's functions are unimplemented).
4. **Query optimisation >= 10x is demonstrated on SQLite with automatic indexing turned off (nested-loop joins, no supporting indexes), not on DuckDB.** The brief does not name a nested-loop engine; I chose this setup so that the effect of the indexes is visible. DuckDB's optimiser already produces the efficient plan, so nothing can speed it up (1.0x). Attribution is stated: the indexes give ~16x; the rewrite adds ~1.15x on top and is *slower* (0.71x) without indexes.
5. **Escalation matching is one-to-one FIFO**, not the hint's left join (which lets one resolution close several escalations). 871 escalations remain open and 835 resolution events have no earlier open escalation in their project; they are reported, not forced into a match.
6. **Kafka `run` mode deletes and recreates the two topics** so counts are exact on a repeat run. Throughput is bounded by the mandated 50 ms sleep, not by the broker.
7. **Airflow deployment uses `docker-compose.override.yml`** to mount my DAG instead of copying files into `starter_files/` (which must stay untouched). The earlier stray DAG in `starter_files/` was removed.
8. **Transaction freshness shows as a WARNING** (latest transaction is 116 days old at the time of the run) because the dataset is a static extract. It is intentionally non-blocking.
9. **Salary history DQ has no salary-vs-level band rule.** The bands describe current pay; historical pay drifts upward (618 of 1,826 rows are outside today's bands), so the rule would only add noise. Instead: salary-chain continuity, Hire/non-Hire previous-salary rules, a hard key on (employee, date, new salary), and a warn-only same-day duplicate check. The two injected Junior anomalies (EMP0356, EMP0900) are reported as warnings, not rewritten, because the history is the source of truth.
10. **Dashboard: both mockup PDF and `outputs/presight_dashboard.pbix` delivered.** The `.pbix` was built and saved in Power BI Desktop on the star-schema CSVs exported by `export_powerbi_data.py` (3 relationships, 6 measures, 12 visuals, data embedded). KPIs were checked against the source data (264.25M budget, 226.87M spend, 29.0% of projects over budget, 50,000 transactions). The `.pbix` is a data snapshot. `POWERBI_BUILD_GUIDE.md` explains how to rebuild it by hand in Power BI Desktop from those CSVs (model, measures, visuals and check values); an earlier script that generated the Power BI project files was removed in favour of that manual guide.
11. **Q1 excludes projects with an unknown cost; the dashboard KPIs do not.** As the brief says, the ETL replaces a missing project `budget` / `actual_cost` with 0, and flags it (`budget_was_missing`, `actual_cost_was_missing`; 60 of 500 projects). Q1 divides spend by budget, so it uses only projects where both values are known: it returns 4 departments (Legal 92.9%, Data Science 90.9%, Procurement 90.9%, Finance 90.2%) instead of 1 (Legal 90.4%). The dashboard KPIs are plain totals and stay true totals. The 264.25M total budget includes 8.2M of budget for 28 projects with no recorded cost, so a spend-versus-budget comparison should exclude them, as Q1 now does.
12. **25 approvals pre-date their approver's record; they are reported, not repaired.** The fact load matches `approved_by` to the approver's SCD2 version that was valid on `transaction_date`. 25 transactions (8 approvers, dated 2022-01-08 to 2022-08-10) are dated before the approver's hire date / first salary-history record, so no version matches and `employee_key` is NULL. I did not fall back to the approver's earliest version: that would show someone as approving before they existed in the data, and hide a source problem. Instead it is reported three ways: (a) the warn-only DQ rule `approval_not_before_approver_exists` in `dq_config.yaml` (a new `temporal_reference` check type; it never blocks); (b) validation query V7 in `data_model.sql`, which expects 25 and is asserted by `run_sql_workflow.py` against an independent pandas count; (c) this note. A further 614 approved transactions cannot be checked because their 8 approvers have no usable hire date (they carry the 1900-01-01 "unknown" start in `dim_employee`). Treat the 25 as "approver record starts later" when reporting by approver.
13. **Q5's month-over-month change is NULL when the previous row is not the previous calendar month.** A category has no row for a month with no transactions (nothing is invented), and 20 such gap months exist inside the categories' date ranges, so a plain `LAG()` compared some months with one several months earlier and called it month-over-month. Now the change is computed only when the previous row is exactly one month earlier; the running total and the row count (726) are unchanged. `run_sql_workflow.py` checks every value against an independent pandas calculation.
14. **Q2 groups by `employee_id`, and Q2 and Q3 return 0 rows on this data, by design of the data, not by a bug.** No manager has more than 3 active projects, and the largest vendor (Integra Tech) has 4.36% of spend, below the 5% threshold. Both comments say so, and the runner asserts the quoted numbers.
15. **The Docker image bakes in the datasets, which include personal data (employees, salary history).** The data is synthetic assessment data, baked in only so that the task's own `docker run` command works with no extra mount. In production the image would hold no data: the pipeline would read from governed storage through `DATA_DIR`, under a service account, and the governance document's access rules (no interactive human access to salary history) would apply to that storage.

## 4. Panel feedback and what changed

| Panel finding | Fix |
|---|---|
| Airflow DAG ran event data instead of the batch ETL, no schedule, gate could not fail | `03_big_data/airflow_dag.py`: `presight_etl_pipeline`, 06:00 Asia/Dubai, `max_active_runs=1`, retries 2 / 5 min (a gate failure is not retried: the data would not change), the 7 specified tasks with parallel extracts, a gate that raises, XCom report. Failure and success both run live |
| Kafka streamed all 12 files, missed most of the spec | Rewritten: January file only, `produced_at`, key = `event_type`, 50 ms sleep, log every 100th, consumer forwards Critical escalations, `summary.json`; forwarded count verified against the broker |
| ETL `run_data_quality_checks` was the unedited template; real checks were in a script the pipeline never called | One config-driven framework (`dq_config.yaml` + `dq_framework.py`) called by the ETL, the Airflow DAG and the container; gate runs at raw **and** clean stage |
| DQ covered 4 of 6 check types, only on cleaned data, not extensible | All 6 + 3 bonus, on all four datasets incl. salary history; configurable; `custom_rules` + `violation_expr` add a rule with zero code; new check type = one `@register_check` function; `dq_gate_demo.py` proves the pipeline stops on 8 kinds of bad data |
| Missing amounts set to zero without a flag | NULL + `is_amount_missing`; all other imputations flagged too |
| Bridge table empty | Populated: 69,830 rows, all 500 managers present; asserted by the runner |
| Same-day SCD2 change gave an inverted period | Same-day changes collapsed to the end-of-day state (chosen by salary chain); reproduced the original defect first (EMP0084: 2025-03-02 to 2025-03-01); validation queries V4 / V5 added; current salaries now match `employees.csv` for all 1,000 employees |
| SQL could not run start to finish | Section 4 creates its source tables; script is re-runnable; `run_sql_workflow.py` runs it on an empty DB and asserts |
| 10x optimisation not demonstrated | 18.3x measured and reproducible, with honest attribution (see deviation 4) |
| Spark 2026 partition | Root cause: timestamps bucketed in the machine's UTC+4 zone. Session and driver pinned to UTC, plus a check that fails the run if any date is outside 2025 |
| One resolution closed several escalations | One-to-one FIFO matching, verified from the written output (1,098 closed by 1,098 distinct resolutions, 0 negative durations) |
| Spark task only checked output folders existed | Every table is read back from disk and its row count compared; escalation and partition invariants asserted |
| Access matrix had conflicting permissions; could not explain retention / access | Governance doc v2: four allowed access levels with footnotes, no delete outside the retention process, consistent classification, written reasoning for every retention period and persona |
| Container needed an undocumented datasets mount | Datasets baked in; task command verified without a mount; run instructions above |
| Container ran as root; image large; requirements unpinned | uid 10001 (only `/app/outputs` is writable by it); pinned minimal requirements; 467 MB |
| No notes; deviations undocumented; results reported as verified when the checks could not fail | This file; section 3 lists every deviation; section 2 lists evidence; the tests show the checks can fail |

## 5. Interview crib: how to add a DQ test without changing code

Open `04_infrastructure/dq_config.yaml`, find the dataset, and add an entry. Examples: a new range under `numeric_ranges`; a new allowed set under `allowed_values`; or a free-form rule under `custom_rules`:

```yaml
custom_rules:
  - name: no_project_over_1m_budget
    violation_expr: "budget > 1000000"   # rows matching this are violations
    blocking: true                       # false = warning only
```

Which checks block, and at which stage, is decided by the `stages:` block in the same file. `tests/test_dq_gate.py::test_new_rule_added_by_config_only` proves it.
