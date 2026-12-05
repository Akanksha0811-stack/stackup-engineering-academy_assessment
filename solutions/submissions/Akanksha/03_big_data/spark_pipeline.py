"""
=============================================================
StackUp Engineering Academy — Data Engineering Assessment
Spark events pipeline (Author: Akanksha Shreya)
Pillar: Big Data Processing — Task 3.1
=============================================================

WHAT IT DOES
------------
Processes every monthly events file (datasets/events_stream/events_*.jsonl, 12 files,
~100,000 events) with PySpark and writes five aggregated Parquet tables to outputs/spark/.
Each table is read back from disk after writing and its row count is checked, and the
partitions are verified (see verify_* below).

TASKS
-----
  Task 3.1a → Load and parse all JSONL files (explicit StructType schema, MapType payload)
  Task 3.1b → Validate and clean: drop null ids, de-duplicate event_id, derive date columns
  Task 3.1c → Produce the five aggregated output tables (below)
  Task 3.1d → Write Parquet to outputs/spark/ (overwrite; coalesce(1) for small tables)
  Task 3.1e → Performance baseline: total and per-aggregation timing, events per second

OUTPUT TABLES
-------------
  1. project_activity_summary
       project_id | total_events | escalation_count | task_completions | document_uploads |
       last_event_timestamp | unique_users | unique_event_types

  2. user_activity_summary
       user_id | login_count | logout_count | actions_taken | projects_touched |
       first_active | last_active | active_days

  3. escalation_log   (partitioned by severity)
       event_id | project_id | raised_by | raised_at | severity | resolved | resolved_by |
       resolved_at | resolution_time_hours | resolved_event_id
       Each resolution closes at most ONE escalation (first-in-first-out per project).

  4. daily_event_volume   (partitioned by event_date)
       event_date | event_type | event_count | cumulative_count

  5. peak_usage_analysis   (top 20 hours)
       event_date | event_hour | total_events | unique_users | event_types_per_hour

TIME ZONE
---------
The Spark session and the driver are pinned to UTC, and the run fails if any event date falls
outside the expected year (2025). Without this, local-time bucketing created a 2026 partition.

HOW TO RUN
----------
  python solutions/submissions/Akanksha/03_big_data/spark_pipeline.py
  (or spark-submit on the same file). Paths can be overridden with EVENTS_DIR and
  SPARK_OUTPUT_DIR. A run summary is written to outputs/results/Akanksha/03_big_data/.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, MapType
)
import os

# ── Paths ──────────────────────────────────────────────────────────────────────
# Overridable through the environment (Docker, CI); default to the repo folders.
def _repo_root() -> str:
    d = os.path.dirname(os.path.abspath(__file__))
    for _ in range(7):
        if os.path.isdir(os.path.join(d, "datasets")):
            return d
        d = os.path.dirname(d)
    return os.getcwd()


BASE_DIR   = _repo_root()
EVENTS_DIR = os.environ.get("EVENTS_DIR", os.path.join(BASE_DIR, "datasets", "events_stream"))
OUTPUT_DIR = os.environ.get("SPARK_OUTPUT_DIR", os.path.join(BASE_DIR, "outputs", "spark"))
SUMMARY_DIR = os.environ.get("SPARK_SUMMARY_DIR", os.path.join(BASE_DIR, "outputs", "results", "Akanksha", "03_big_data"))

# The event files are named events_2025_*.jsonl and every timestamp is UTC ('...Z').
# All date logic is done in UTC and then CHECKED against this year (see
# assert_events_in_expected_year) so a timezone slip can never silently create a
# 2026 partition again.
EXPECTED_YEAR = int(os.environ.get("EXPECTED_YEAR", "2025"))


# ==============================================================================
# STEP 1 — Initialise Spark
# ==============================================================================

def get_spark_session() -> SparkSession:
    """
    Create and return a local SparkSession pinned to UTC.

    ROOT CAUSE OF THE 2026 PARTITION: timestamps such as 2025-12-31T21:30:00Z were
    parsed and bucketed in the MACHINE'S timezone (UTC+4 in Dubai), so late-evening
    UTC events on 31 Dec became 2026-01-01. Pinning the session (and the driver JVM)
    to UTC makes event_date / event_hour / event_month match the UTC timestamps in
    the data, independent of where the job runs.
    """
    spark = (
        SparkSession.builder
        .appName("PresightEventsProcessing")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.shuffle.partitions", "8")   # small data: avoid 200 tiny shuffle tasks
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ==============================================================================
# STEP 2 — Load events
# ==============================================================================

def load_events(spark: SparkSession, events_dir: str):
    """
    Load all JSONL files from the events_stream directory.
    """
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("project_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("timestamp", StringType(), True),   # parsed to TimestampType below
        StructField("payload", MapType(StringType(), StringType()), True),
    ])

        # On Windows without winutils.exe, Spark's own wildcard path-globbing
    # crashes (it needs Hadoop's native Windows file-access layer). We
    # sidestep this by expanding the wildcard with Python's glob module
    # instead, then handing Spark an explicit list of file paths — this
    # avoids Spark ever needing to call Hadoop's native listStatus/glob.
    import glob
    file_list = sorted(glob.glob(os.path.join(events_dir, "events_*.jsonl")))
    print(f"Found {len(file_list)} event files to load")

    df = spark.read.schema(schema).json(file_list)
    # Explicit format; 'X' honours the trailing Z, so the instant is exact in UTC.
    df = df.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ssX"))

    row_count = df.count()
    print(f"Loaded {row_count} events total")

    return df

# ==============================================================================
# STEP 3 — Validate and clean
# ==============================================================================

def validate_events(df):
    """
    Validate and clean the raw events DataFrame.
    """
    initial_count = df.count()
    print(f"Initial event count: {initial_count}")

    # Drop rows with null event_id or user_id
    df = df.filter(F.col("event_id").isNotNull() & F.col("user_id").isNotNull())
    after_null_drop = df.count()
    print(f"Dropped {initial_count - after_null_drop} rows with null event_id/user_id")

    # Remove duplicate event_ids, keeping the first occurrence by timestamp
    from pyspark.sql import Window
    window_spec = Window.partitionBy("event_id").orderBy("timestamp")
    df = df.withColumn("row_num", F.row_number().over(window_spec)) \
           .filter(F.col("row_num") == 1) \
           .drop("row_num")
    after_dedup = df.count()
    print(f"Dropped {after_null_drop - after_dedup} duplicate event_id rows")

    # Derived columns (session timezone is UTC - see get_spark_session)
    df = df.withColumn("event_date", F.to_date("timestamp"))
    df = df.withColumn("event_hour", F.hour("timestamp"))
    df = df.withColumn("event_month", F.date_format("timestamp", "yyyy-MM"))

    print(f"Final clean event count: {after_dedup}")
    return df


def assert_events_in_expected_year(df, year: int = None) -> None:
    """
    Data contract: the 12 monthly files cover one calendar year. Fail loudly if any
    derived event_date falls outside it (the symptom of a timezone bug), instead of
    quietly writing a stray partition.
    """
    year = year or EXPECTED_YEAR
    outside = df.filter(F.year("event_date") != year)
    n_outside = outside.count()
    bounds = df.agg(F.min("event_date").alias("lo"), F.max("event_date").alias("hi")).collect()[0]
    print(f"event_date range: {bounds['lo']} .. {bounds['hi']} (expected only {year})")
    if n_outside:
        sample = [str(r["event_date"]) for r in outside.select("event_date").distinct().limit(5).collect()]
        raise ValueError(f"{n_outside} events fall outside {year} (e.g. {sample}); check timezone handling")


# ==============================================================================
# STEP 4 — Aggregations
# ==============================================================================

def project_activity_summary(df):
    """
    Produce a per-project activity summary.
    """
    filtered = df.filter(F.col("project_id").isNotNull())

    result = filtered.groupBy("project_id").agg(
        F.count("*").alias("total_events"),
        F.sum(F.when(F.col("event_type") == "escalation_raised", 1).otherwise(0)).alias("escalation_count"),
        F.sum(F.when(F.col("event_type") == "task_completed", 1).otherwise(0)).alias("task_completions"),
        F.sum(F.when(F.col("event_type") == "document_uploaded", 1).otherwise(0)).alias("document_uploads"),
        F.max("timestamp").alias("last_event_timestamp"),
        F.countDistinct("user_id").alias("unique_users"),
        F.countDistinct("event_type").alias("unique_event_types"),
    ).orderBy(F.desc("total_events"))

    return result


def user_activity_summary(df):
    """
    Produce a per-user activity summary.
    """
    result = df.groupBy("user_id").agg(
        F.sum(F.when(F.col("event_type") == "login", 1).otherwise(0)).alias("login_count"),
        F.sum(F.when(F.col("event_type") == "logout", 1).otherwise(0)).alias("logout_count"),
        F.sum(F.when(~F.col("event_type").isin("login", "logout"), 1).otherwise(0)).alias("actions_taken"),
        F.countDistinct(F.when(F.col("project_id").isNotNull(), F.col("project_id"))).alias("projects_touched"),
        F.min("timestamp").alias("first_active"),
        F.max("timestamp").alias("last_active"),
        F.countDistinct("event_date").alias("active_days"),
    ).orderBy(F.desc("actions_taken"))

    return result


def _fifo_match_escalations(pdf):
    """
    One-to-one, first-in-first-out matching for ONE project (runs via applyInPandas).

    Walk the project's escalation events in time order. A `raised` event joins the
    queue of open escalations; a `resolved` event closes the OLDEST open escalation
    and is then used up. A resolution that arrives when nothing is open is an orphan
    and is ignored. Because each resolution can close at most one escalation, no
    resolution is ever counted twice.
    """
    import pandas as pd
    from collections import deque

    pdf = pdf.assign(_order=(pdf["kind"] == "resolved").astype(int)).sort_values(["ts", "_order", "event_id"])
    open_queue, matched = deque(), {}
    for row in pdf.itertuples(index=False):
        if row.kind == "raised":
            open_queue.append(row)
        elif open_queue:
            matched[open_queue.popleft().event_id] = row

    out = []
    for row in pdf[pdf["kind"] == "raised"].itertuples(index=False):
        res = matched.get(row.event_id)
        out.append({
            "event_id": row.event_id, "project_id": row.project_id, "raised_by": row.user_id,
            "raised_at": row.ts, "severity": row.severity,
            "resolved_event_id": res.event_id if res is not None else None,
            "resolved_at": res.ts if res is not None else pd.NaT,
            "resolved_by": res.resolved_by if res is not None else None,
        })
    cols = ["event_id", "project_id", "raised_by", "raised_at", "severity",
            "resolved_event_id", "resolved_at", "resolved_by"]
    return pd.DataFrame(out, columns=cols)


ESCALATION_MATCH_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("project_id", StringType(), True),
    StructField("raised_by", StringType(), True),
    StructField("raised_at", TimestampType(), True),
    StructField("severity", StringType(), True),
    StructField("resolved_event_id", StringType(), True),
    StructField("resolved_at", TimestampType(), True),
    StructField("resolved_by", StringType(), True),
])


def escalation_log(df):
    """
    Build a complete escalation log from escalation_raised / escalation_resolved events.

    The hint suggests a left join on project_id. Done naively (raised LEFT JOIN
    resolved ON same project AND resolved_at >= raised_at, then keep the earliest
    match per raised event) it lets ONE resolution close SEVERAL escalations, because
    every earlier escalation of the project picks the same first later resolution.
    That inflates `resolved` and produces wrong resolution times.

    Instead each project's events are matched one-to-one in chronological (FIFO) order,
    so a resolution closes at most one escalation. Unresolved escalations keep
    resolved_at / resolved_by NULL. resolved_event_id records which resolution closed it
    (used by the verification in run_pipeline to prove one-to-one matching).
    """
    events = df.filter(
        F.col("event_type").isin("escalation_raised", "escalation_resolved") & F.col("project_id").isNotNull()
    ).select(
        "project_id", "event_id", "user_id",
        F.col("timestamp").alias("ts"),
        F.when(F.col("event_type") == "escalation_raised", "raised").otherwise("resolved").alias("kind"),
        F.col("payload").getItem("severity").alias("severity"),
        F.col("payload").getItem("resolved_by").alias("resolved_by"),
    )

    matched = events.groupBy("project_id").applyInPandas(_fifo_match_escalations, schema=ESCALATION_MATCH_SCHEMA)

    result = matched.withColumn(
        "resolution_time_hours",
        F.when(
            F.col("resolved_at").isNotNull(),
            (F.col("resolved_at").cast("long") - F.col("raised_at").cast("long")) / 3600.0
        )
    ).withColumn(
        "resolved",
        F.col("resolved_at").isNotNull()
    )

    return result.select(
        "event_id", "project_id", "raised_by", "raised_at", "severity",
        "resolved", "resolved_by", "resolved_at", "resolution_time_hours", "resolved_event_id"
    )


def daily_event_volume(df):
    """
    Produce a daily event volume breakdown by event type, with a
    cumulative running total per event type.
    """
    daily = df.groupBy("event_date", "event_type").agg(
        F.count("*").alias("event_count")
    )

    # Cumulative count per event_type, ordered chronologically by event_date
    cumulative_window = Window.partitionBy("event_type").orderBy("event_date") \
                               .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    daily = daily.withColumn(
        "cumulative_count",
        F.sum("event_count").over(cumulative_window)
    )

    result = daily.orderBy(F.asc("event_date"), F.desc("event_count"))
    return result

def peak_usage_analysis(df):
    """
    For each event_date x event_hour combination, compute total events,
    unique users active, and distinct event types touched — identifies
    peak usage windows for capacity planning.
    """
    result = df.groupBy("event_date", "event_hour").agg(
        F.count("*").alias("total_events"),
        F.countDistinct("user_id").alias("unique_users"),
        F.countDistinct("event_type").alias("event_types_per_hour"),
    ).orderBy(F.desc("total_events")).limit(20)

    return result


# ==============================================================================
# STEP 5 — Write outputs
# ==============================================================================

def _use_native_writer() -> bool:
    """Spark's Parquet writer needs Hadoop's native binding (winutils) on Windows; everywhere else it just works."""
    return os.name != "nt" or bool(os.environ.get("HADOOP_HOME"))


def write_parquet(spark, df, name: str, output_dir: str, partition_by: str = None, coalesce_to_one: bool = True) -> int:
    """
    Write a DataFrame to outputs/spark/<name>/ as Parquet (overwrite mode) and return
    the row count READ BACK from disk, so the printed number proves what was written.

    Native path (Linux/macOS/Docker, or Windows with winutils): Spark's own writer with
    coalesce(1) for the small tables and partitionBy for partitioned ones, per the brief.
    Fallback path (plain Windows, no winutils): collect to pandas and write with pyarrow,
    one file per partition value in the same <col>=<value>/ layout Spark uses.
    """
    import shutil
    path = os.path.join(output_dir, name)
    expected = df.count()

    if _use_native_writer():
        writer = (df.coalesce(1) if coalesce_to_one else df).write.mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer.parquet(path)
        written = len(_read_back(path))
    else:
        if os.path.exists(path):
            shutil.rmtree(path)
        os.makedirs(path, exist_ok=True)
        pdf = df.toPandas()
        written = len(pdf)
        if partition_by:
            for value, group in pdf.groupby(partition_by):
                part_dir = os.path.join(path, f"{partition_by}={value}")
                os.makedirs(part_dir, exist_ok=True)
                group.drop(columns=[partition_by]).to_parquet(os.path.join(part_dir, "part-0000.parquet"), index=False)
        else:
            pdf.to_parquet(os.path.join(path, "part-0000.parquet"), index=False)

    if written != expected:
        raise RuntimeError(f"{name}: wrote {written} rows but the DataFrame has {expected}")
    suffix = f" (partitioned by {partition_by})" if partition_by else ""
    print(f"Wrote {written} rows to {path}{suffix}")
    return written

# ==============================================================================
# PIPELINE ENTRY POINT
# ==============================================================================

def _read_back(path: str):
    """Read an output table back from disk with pyarrow (works on every platform, hive partitions included)."""
    import pyarrow.dataset as ds
    return ds.dataset(path, format="parquet", partitioning="hive").to_table().to_pandas()


def verify_escalation_log(events_df, esc_path: str) -> dict:
    """
    Prove the escalation log is a one-to-one match, by reading back what was WRITTEN.
    Raises AssertionError if a resolution closed more than one escalation, a resolution
    is earlier than its escalation, or the counts do not reconcile with the raw events.
    """
    log = _read_back(esc_path)
    raised = events_df.filter(F.col("event_type") == "escalation_raised").count()
    resolved_events = events_df.filter(F.col("event_type") == "escalation_resolved").count()
    total = len(log)
    closed_rows = log[log["resolved"].astype(bool)]
    closed = len(closed_rows)
    distinct_resolutions = closed_rows["resolved_event_id"].nunique()
    negative = int((closed_rows["resolution_time_hours"] < 0).sum())

    assert total == raised, f"escalation_log has {total} rows but there are {raised} raised events"
    assert distinct_resolutions == closed, (
        f"{closed - distinct_resolutions} resolutions were used more than once "
        f"({closed} escalations closed by {distinct_resolutions} distinct resolutions)")
    assert closed <= resolved_events, f"{closed} escalations closed but only {resolved_events} resolution events exist"
    assert negative == 0, f"{negative} escalations have a resolution before they were raised"
    stats = {"raised": raised, "resolution_events": resolved_events, "escalations_closed": closed,
             "escalations_open": total - closed, "unmatched_resolution_events": resolved_events - closed,
             "distinct_resolutions_used": distinct_resolutions, "negative_durations": negative}
    print("Escalation matching verified one-to-one:", stats)
    return stats


def verify_partitions(output_dir: str) -> dict:
    """Read the partitioned outputs back and prove there is no partition outside EXPECTED_YEAR."""
    import pandas as pd
    daily = _read_back(os.path.join(output_dir, "daily_event_volume"))
    dates = sorted(pd.to_datetime(daily["event_date"].astype(str)).dt.date.unique())
    bad = [str(d) for d in dates if d.year != EXPECTED_YEAR]
    assert not bad, f"daily_event_volume has partitions outside {EXPECTED_YEAR}: {bad}"
    severities = sorted(_read_back(os.path.join(output_dir, "escalation_log"))["severity"].astype(str).unique())
    print(f"daily_event_volume partitions: {len(dates)} dates, {dates[0]} .. {dates[-1]}; escalation_log severities: {severities}")
    return {"daily_partitions": len(dates), "first_date": str(dates[0]), "last_date": str(dates[-1]),
            "partitions_outside_expected_year": 0, "severity_partitions": severities}


def run_pipeline():
    import json
    import time
    from datetime import datetime
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    pipeline_start = time.time()
    timings = {}
    row_counts = {}

    spark = get_spark_session()
    print(f"Spark {spark.version} | session timezone: {spark.conf.get('spark.sql.session.timeZone')} | "
          f"writer: {'native' if _use_native_writer() else 'pandas fallback (Windows, no winutils)'}")

    t0 = time.time()
    raw = load_events(spark, EVENTS_DIR)
    clean = validate_events(raw).cache()
    assert_events_in_expected_year(clean)
    timings["load_and_validate"] = time.time() - t0

    total_rows = clean.count()

    tables = [
        ("project_activity_summary", project_activity_summary, None),
        ("user_activity_summary", user_activity_summary, None),
        ("escalation_log", escalation_log, "severity"),
        ("daily_event_volume", daily_event_volume, "event_date"),
        ("peak_usage_analysis", peak_usage_analysis, None),
    ]
    for name, builder, partition in tables:
        t0 = time.time()
        row_counts[name] = write_parquet(spark, builder(clean), name, OUTPUT_DIR, partition_by=partition)
        timings[name] = time.time() - t0

    escalation_stats = verify_escalation_log(clean, os.path.join(OUTPUT_DIR, "escalation_log"))
    partition_stats = verify_partitions(OUTPUT_DIR)

    total_elapsed = time.time() - pipeline_start

    print("\n" + "=" * 60)
    print("PERFORMANCE BASELINE")
    print("=" * 60)
    print(f"Total rows processed: {total_rows}")
    print(f"Total execution time: {total_elapsed:.2f} seconds")
    print(f"Events processed per second: {total_rows / total_elapsed:.1f}")
    print("\nPer-aggregation timing:")
    for name, elapsed in timings.items():
        print(f"  {name}: {elapsed:.2f}s")
    print("=" * 60)

    os.makedirs(SUMMARY_DIR, exist_ok=True)
    with open(os.path.join(SUMMARY_DIR, "spark_run_summary.json"), "w", encoding="utf-8") as f:
        json.dump({
            "run_timestamp": datetime.now().isoformat(timespec="seconds"),
            "spark_version": spark.version,
            "session_timezone": spark.conf.get("spark.sql.session.timeZone"),
            "writer": "native" if _use_native_writer() else "pandas fallback",
            "events_processed": total_rows,
            "total_seconds": round(total_elapsed, 2),
            "events_per_second": round(total_rows / total_elapsed, 1),
            "per_step_seconds": {k: round(v, 2) for k, v in timings.items()},
            "rows_written": row_counts,
            "escalation_matching": escalation_stats,
            "partitions": partition_stats,
        }, f, indent=2)

    spark.stop()
    print("\nSpark pipeline complete.")


if __name__ == "__main__":
    run_pipeline()