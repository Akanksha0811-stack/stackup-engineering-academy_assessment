"""
Presight - Task 4.3: Configurable Data Quality Framework
Author: Akanksha Shreya

Design
------
* Rules and thresholds live in dq_config.yaml, never in code. A check runs only if
  the dataset's config contains the key it needs, so adding a rule = editing YAML.
* Every check type is a plain function registered with @register_check(name, key).
  Adding a brand-new TYPE of check is one decorated function; nothing else changes.
* Generic one-off rules need no code at all: use `custom_rules` + `violation_expr`.
* The framework is stage-aware. The same config is applied to RAW data (profiling +
  structural gate) and CLEAN data (full gate). The config decides which checks are
  blocking at each stage, and `enforce_gate()` raises DataQualityGateError (a
  ValueError) when one fails, so callers (ETL, Airflow) actually STOP.
* A check that crashes counts as a blocking FAIL. It can never silently pass.

Result format (per dataset) follows the assessment spec:
    {"dataset_name", "checks_run", "checks_passed", "checks_failed",
     "results": {check: {"status", "details", ["failed_columns"], ...}}}
plus extras: stage, blocking_failures, gate_passed.

CLI
---
    python dq_framework.py --stage clean      # validate outputs/*_clean.csv
    python dq_framework.py --stage raw        # profile datasets/ as extracted
Exit code is 1 when a blocking check fails (use --no-fail to always exit 0).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime

import numpy as np
import pandas as pd
import yaml

logger = logging.getLogger("dq_framework")


class DataQualityGateError(ValueError):
    """Raised when one or more blocking data-quality checks fail."""


# ------------------------------------------------------------------ paths / config
def _repo_root():
    here = os.path.dirname(os.path.abspath(__file__))
    d = here
    for _ in range(7):
        if os.path.isdir(os.path.join(d, "datasets")):
            return d
        parent = os.path.dirname(d)
        if parent == d:
            break
        d = parent
    return os.getcwd()


DATA_DIR = os.environ.get("DATA_DIR", os.path.join(_repo_root(), "datasets"))
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", os.path.join(_repo_root(), "outputs"))
DEFAULT_CONFIG_PATH = os.environ.get(
    "DQ_CONFIG_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "dq_config.yaml")
)


def load_config(path=None):
    with open(path or DEFAULT_CONFIG_PATH, "r", encoding="utf-8-sig") as f:
        return yaml.safe_load(f)


# ------------------------------------------------------------------ registry
CHECK_REGISTRY = {}  # name -> (config_key, function); insertion order = report order


def register_check(name, config_key=None):
    def decorator(fn):
        CHECK_REGISTRY[name] = (config_key or name, fn)
        return fn
    return decorator


# ------------------------------------------------------------------ helpers
def _num(series):
    return pd.to_numeric(series, errors="coerce")


_ISO_DATE = r"\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?)?"


def _dates(series):
    """Parse a column of ISO dates the same way on every pandas version.

    Only YYYY-MM-DD (optionally with a time) is accepted, and only years a nanosecond timestamp can hold.
    Without this, pandas 3 reads "-999" as the year -999 (a valid date) while pandas 2 rejects it, and the
    raw-stage reports would show different counts depending on the installed pandas.
    """
    if pd.api.types.is_datetime64_any_dtype(series):
        return series
    text = series.astype("string")
    shaped = text.str.fullmatch(_ISO_DATE).fillna(False).astype(bool)
    year = pd.to_numeric(text.str[:4].where(shaped), errors="coerce")
    return pd.to_datetime(text.where(shaped & year.between(1678, 2261)), errors="coerce", format="ISO8601")


def _require(df, *cols):
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise KeyError("column(s) missing from dataset: %s" % ", ".join(missing))


def _samples(df, mask, cfg, n=3):
    pk = (cfg.get("pk_columns") or [None])[0]
    if pk and pk in df.columns:
        vals = df.loc[mask, pk].head(n).astype(str).tolist()
        return " (e.g. %s)" % ", ".join(vals) if vals else ""
    return ""


def _result(ok, message, details=None, **extra):
    out = {"status": "PASS" if ok else "FAIL", "details": details if details is not None else message,
           "message": message}
    out.update(extra)
    return out


# ------------------------------------------------------------------ the six required checks
@register_check("completeness", "completeness_threshold")
def check_completeness(df, cfg, ctx):
    default = float(cfg["completeness_threshold"])
    overrides = cfg.get("column_thresholds") or {}
    critical = set(cfg.get("critical_columns") or [])
    crit_threshold = float(ctx["settings"].get("critical_completeness_threshold", 0.80))
    n = len(df)
    ratios, failed, critical_failed = {}, [], []
    for col in df.columns:
        ratio = float(df[col].notna().mean()) if n else 0.0
        ratios[col] = round(ratio, 4)
        if ratio < float(overrides.get(col, default)):
            failed.append(col)
    for col in critical:
        ratio = ratios.get(col, 0.0)  # a missing key column counts as 0% complete
        ratios.setdefault(col, 0.0)
        if ratio < crit_threshold:
            critical_failed.append(col)
            if col not in failed:
                failed.append(col)
    msg = "OK" if not failed else "below threshold: " + ", ".join(
        "%s=%.3f (min %.2f)" % (c, ratios[c], float(overrides.get(c, default))) for c in failed)
    if critical_failed:
        msg += " | CRITICAL (<%.0f%% on key column): %s" % (crit_threshold * 100, ", ".join(critical_failed))
    return _result(not failed, msg, details=ratios, failed_columns=failed,
                   critical_failed_columns=critical_failed, blocking=bool(critical_failed))


@register_check("uniqueness", "pk_columns")
def check_uniqueness(df, cfg, ctx):
    pk = cfg["pk_columns"]
    _require(df, *pk)
    total = len(df)
    dups = int(df.duplicated(subset=pk).sum())
    nulls = int(df[pk].isna().any(axis=1).sum())
    unique = int(df.drop_duplicates(subset=pk).shape[0])
    detail = "%s: %d unique / %d total" % (", ".join(pk), unique, total)
    if dups or nulls:
        detail += " (%d duplicate rows, %d null keys)" % (dups, nulls)
    return _result(dups == 0 and nulls == 0, detail)


@register_check("validity_numeric", "numeric_ranges")
def check_validity_numeric(df, cfg, ctx):
    parts, bad = [], False
    for col, rng in cfg["numeric_ranges"].items():
        _require(df, col)
        raw = df[col]
        vals = _num(raw)
        non_numeric = int((raw.notna() & vals.isna()).sum())
        lo, hi = rng.get("min"), rng.get("max")
        below = int((vals < lo).sum()) if lo is not None else 0
        above = int((vals > hi).sum()) if hi is not None else 0
        if below or above or non_numeric:
            bad = True
            bits = []
            if below:
                bits.append("%d below minimum (%s)" % (below, lo))
            if above:
                bits.append("%d above maximum (%s)" % (above, hi))
            if non_numeric:
                bits.append("%d non-numeric" % non_numeric)
            parts.append("%s: %s" % (col, ", ".join(bits)))
        else:
            parts.append("%s: within [%s, %s]" % (col, lo, hi))
    return _result(not bad, "; ".join(parts))


@register_check("validity_date", "date_columns")
def check_validity_date(df, cfg, ctx):
    today = ctx["as_of"]
    parts, bad = [], False
    for col, opts in cfg["date_columns"].items():
        _require(df, col)
        parsed = _dates(df[col])
        invalid = int((df[col].notna() & parsed.isna()).sum())
        future = 0 if (opts or {}).get("allow_future", False) else int((parsed > today).sum())
        if invalid or future:
            bad = True
        parts.append("%s: %d invalid, %d future-dated" % (col, invalid, future))
    return _result(not bad, "; ".join(parts))


@register_check("consistency", "consistency_rules")
def check_consistency(df, cfg, ctx):
    parts, bad = [], False
    for rule in cfg["consistency_rules"]:
        kind = rule["type"]
        if kind == "before":
            a, b = rule["columns"]
            _require(df, a, b)
            da, db = _dates(df[a]), _dates(df[b])
            both = da.notna() & db.notna()
            viol = both & ((da > db) if rule.get("allow_equal", False) else (da >= db))
            name = "%s<%s%s" % (a, "=" if rule.get("allow_equal") else "", b)
        elif kind == "non_negative":
            col = rule["column"]
            _require(df, col)
            viol = _num(df[col]) < 0
            name = "%s>=0" % col
        elif kind == "in_band_by_group":
            val, grp, bands = rule["value_column"], rule["group_column"], rule["bands"]
            _require(df, val, grp)
            v = _num(df[val])
            lo = df[grp].map({k: x[0] for k, x in bands.items()})
            hi = df[grp].map({k: x[1] for k, x in bands.items()})
            viol = v.notna() & lo.notna() & ((v < lo) | (v > hi))
            name = rule.get("name", "%s within %s band" % (val, grp))
            flag = rule.get("exclude_flagged_by")  # rows already flagged + quarantined by the ETL
            if flag and flag in df.columns:
                acknowledged = df[flag].fillna(False).astype(bool)
                n_ack = int((viol & acknowledged).sum())
                viol = viol & ~acknowledged
                if n_ack:
                    name += " (%d already flagged in %s)" % (n_ack, flag)
        elif kind == "value_continuity":
            # Each row's `previous_column` must equal the `current_column` of an earlier (or same-day)
            # row of the same group, e.g. a salary change must start from the salary the employee had.
            grp, order, prev, cur = rule["group_column"], rule["order_column"], rule["previous_column"], rule["current_column"]
            _require(df, grp, order, prev, cur)
            d = df[[grp, order, prev, cur]].copy()
            d["_id"] = range(len(d))
            d[order] = _dates(d[order])
            other = d[[grp, order, cur, "_id"]].rename(columns={order: "_o_order", cur: "_o_cur", "_id": "_o_id"})
            m = d.merge(other, on=grp)
            m = m[(m["_o_id"] != m["_id"]) & (m["_o_order"] <= m[order])]
            satisfied = set(m.loc[m[prev] == m["_o_cur"], "_id"])
            viol = d[prev].notna() & ~d["_id"].isin(satisfied)
            name = rule.get("name", "%s continues from earlier %s" % (prev, cur))
        else:
            raise ValueError("unknown consistency rule type '%s'" % kind)
        count = int(viol.sum())
        if count:
            bad = True
            parts.append("%s: %d violations%s" % (name, count, _samples(df, viol, cfg)))
        else:
            parts.append("%s: 0 violations" % name)
    return _result(not bad, "; ".join(parts))


@register_check("referential_integrity", "foreign_keys")
def check_referential_integrity(df, cfg, ctx):
    parts, bad = [], False
    for col, ref in cfg["foreign_keys"].items():
        _require(df, col)
        ref_table = ref["table"]
        ref_df = df if ref_table == ctx["dataset"] else (ctx["tables"] or {}).get(ref_table)
        label = "%s->%s.%s" % (col, ref_table, ref["column"])
        if ref_df is None or ref["column"] not in ref_df.columns:
            bad = True
            parts.append("%s: reference table '%s' not available (cannot verify)" % (label, ref_table))
            continue
        valid = set(ref_df[ref["column"]].dropna().astype(str))
        exempt = set(map(str, ref.get("exempt_values") or []))
        values = df[col].dropna().astype(str)
        orphan = ~values.isin(valid | exempt)
        count = int(orphan.sum())
        if count:
            bad = True
            parts.append("%s: %d orphaned (e.g. %s)" % (label, count, ", ".join(values[orphan].head(3))))
        else:
            parts.append("%s: 0 orphaned" % label)
    return _result(not bad, "; ".join(parts))


# ------------------------------------------------------------------ extra / bonus checks
@register_check("allowed_values", "allowed_values")
def check_allowed_values(df, cfg, ctx):
    parts, bad = [], False
    for col, allowed in cfg["allowed_values"].items():
        _require(df, col)
        vals = df[col].dropna()
        invalid = ~vals.isin(allowed)
        count = int(invalid.sum())
        if count:
            bad = True
            parts.append("%s: %d outside %s (e.g. %s)" % (col, count, allowed, ", ".join(map(str, vals[invalid].unique()[:3]))))
        else:
            parts.append("%s: all values allowed" % col)
    return _result(not bad, "; ".join(parts))


@register_check("distribution", "distribution")
def check_distribution(df, cfg, ctx):
    limit = float(cfg["distribution"].get("max_share", 0.30))
    parts, bad = [], False
    for col in cfg["distribution"]["columns"]:
        _require(df, col)
        counts = df[col].value_counts(dropna=True)
        if counts.empty:
            continue
        # Several values can share the top count (e.g. 1.0% each): take the smallest, so the report does not
        # change between runs or between pandas versions.
        top_val = sorted(counts[counts == counts.max()].index, key=str)[0]
        top = float(counts.max()) / float(counts.sum())
        flagged = top > limit
        bad = bad or flagged
        parts.append("%s: '%s' is %.1f%% of rows%s" % (col, top_val, top * 100, " (> %.0f%%)" % (limit * 100) if flagged else ""))
    return _result(not bad, "; ".join(parts))


@register_check("freshness", "freshness")
def check_freshness(df, cfg, ctx):
    col, limit = cfg["freshness"]["column"], int(cfg["freshness"]["max_age_days"])
    _require(df, col)
    latest = _dates(df[col]).max()
    age = (ctx["as_of"] - latest).days
    return _result(age <= limit, "max %s=%s, age=%dd (limit %dd)" % (col, latest.date(), age, limit))


@register_check("outlier", "outlier")
def check_outlier(df, cfg, ctx):
    z = float(cfg["outlier"].get("z_threshold", 3.0))
    allowed = int(cfg["outlier"].get("max_outliers", 0))
    parts, bad = [], False
    for col in cfg["outlier"]["columns"]:
        _require(df, col)
        v = _num(df[col]).dropna()
        std = float(v.std(ddof=0)) if len(v) else 0.0
        count = int(((v - v.mean()).abs() > z * std).sum()) if std > 0 else 0
        bad = bad or count > allowed
        parts.append("%s: %d values beyond %.1f std dev" % (col, count, z))
    return _result(not bad, "; ".join(parts))


@register_check("duplicate_keys", "soft_unique")
def check_duplicate_keys(df, cfg, ctx):
    """Warn-only uniqueness on a business key that is not a hard primary key (never blocking unless listed)."""
    parts, bad = [], False
    for cols in cfg["soft_unique"]:
        _require(df, *cols)
        dup = df.duplicated(subset=cols, keep=False)
        n = int(dup.sum())
        bad = bad or n > 0
        parts.append("%s: %d rows share a key%s" % (" + ".join(cols), n, _samples(df, dup, cfg)))
    return _result(not bad, "; ".join(parts))


@register_check("custom_rules", "custom_rules")
def check_custom_rules(df, cfg, ctx):
    """Generic YAML-defined rules: any row matching `violation_expr` is a violation."""
    parts, bad, blocking = [], False, False
    for rule in cfg["custom_rules"]:
        viol = df.query(rule["violation_expr"], engine="python")
        count = len(viol)
        limit = int(rule.get("max_violations", 0))
        failed = count > limit
        if failed:
            bad = True
            blocking = blocking or bool(rule.get("blocking", True))
        parts.append("%s: %d violations" % (rule["name"], count))
    return _result(not bad, "; ".join(parts), blocking=blocking)


def _earliest_reference_dates(rule, ctx):
    """Earliest known date per key across the rule's reference tables, or None if a table is unavailable."""
    frames = []
    for ref in rule["reference_dates"]:
        ref_df = (ctx["tables"] or {}).get(ref["table"])
        if ref_df is None or ref["key_column"] not in ref_df.columns or ref["date_column"] not in ref_df.columns:
            return None
        frames.append(pd.DataFrame({"key": ref_df[ref["key_column"]].astype(str), "date": _dates(ref_df[ref["date_column"]])}))
    return pd.concat(frames).groupby("key")["date"].min()


@register_check("temporal_reference", "temporal_rules")
def check_temporal_reference(df, cfg, ctx):
    """Cross-table date rule: a row's date must not be earlier than the referenced record's first known date
    (e.g. a transaction approved before the approver was hired). Rows whose key has no reference date are
    reported as unverifiable, not as violations. Warning-only unless a rule sets `blocking: true` AND the
    stage lists `temporal_reference` under its blocking checks."""
    parts, bad, blocking = [], False, False
    for rule in cfg["temporal_rules"]:
        _require(df, rule["date_column"], rule["key_column"])
        first = _earliest_reference_dates(rule, ctx)
        if first is None:
            bad = True
            parts.append("%s: reference table(s) not available (cannot verify)" % rule["name"])
            continue
        keys = df[rule["key_column"]]
        has_key = keys.notna()
        reference = keys.astype(str).map(first)
        when = _dates(df[rule["date_column"]])
        violation = has_key & reference.notna() & when.notna() & (when < reference)
        unverifiable = int((has_key & reference.isna()).sum())
        count = int(violation.sum())
        if count > int(rule.get("max_violations", 0)):
            bad = True
            blocking = blocking or bool(rule.get("blocking", False))
        parts.append("%s: %d rows dated before the %s's first known date%s; %d rows unverifiable (no reference date)"
                     % (rule["name"], count, rule["key_column"], _samples(df, violation, cfg), unverifiable))
    return _result(not bad, "; ".join(parts), blocking=blocking)


# ------------------------------------------------------------------ runner
def _as_of(config):
    raw = os.environ.get("DQ_AS_OF") or (config.get("settings") or {}).get("as_of_date")
    return pd.Timestamp(raw) if raw else pd.Timestamp(datetime.now().date())


def run_data_quality_checks(df, dataset_name, tables=None, config=None, stage="clean"):
    """Run every configured check on one dataset and return the spec-format result.

    tables: {name: DataFrame} used to resolve foreign keys into other datasets.
    stage:  'raw' or 'clean' - selects which failing checks are blocking.
    """
    config = config or load_config()
    ds_cfg = (config.get("datasets") or {}).get(dataset_name)
    if ds_cfg is None:
        raise KeyError("no data-quality config for dataset '%s'" % dataset_name)
    blocking_checks = set(((config.get("stages") or {}).get(stage) or {}).get("blocking_checks") or [])
    ctx = {"dataset": dataset_name, "tables": tables, "settings": config.get("settings") or {},
           "as_of": _as_of(config)}
    logger.info("Running data quality checks on: %s (%s stage, %d rows)", dataset_name, stage, len(df))

    results, blocking_failures = {}, []
    for name, (key, fn) in CHECK_REGISTRY.items():
        if key not in ds_cfg:
            continue
        try:
            out = fn(df, ds_cfg, ctx)
            errored = False
        except Exception as exc:  # a crashing check must fail loudly, never pass silently
            out = {"status": "FAIL", "details": "check error: %r" % (exc,), "message": "check error: %r" % (exc,)}
            errored = True
        # A check may narrow blocking (e.g. completeness only blocks on KEY columns,
        # custom rules carry their own flag); it can never block a stage that does not list it.
        stage_blocks = name in blocking_checks and bool(out.get("blocking", True))
        out["blocking"] = out["status"] == "FAIL" and (stage_blocks or errored)
        if out["status"] == "FAIL":
            logger.warning("DQ FAIL [%s/%s] %s: %s%s", dataset_name, stage, name, out["message"],
                           " [BLOCKING]" if out["blocking"] else "")
            if out["blocking"]:
                blocking_failures.append(name)
        results[name] = out

    passed = sum(1 for r in results.values() if r["status"] == "PASS")
    return {
        "dataset_name": dataset_name,
        "stage": stage,
        "checks_run": len(results),
        "checks_passed": passed,
        "checks_failed": len(results) - passed,
        "blocking_failures": blocking_failures,
        "gate_passed": not blocking_failures,
        "results": results,
    }


def run_all(tables, stage="clean", config=None, report_dir=None, enforce=True):
    """Run the framework on every dataset in `tables`; optionally write reports and enforce the gate."""
    config = config or load_config()
    all_results = {}
    for name, df in tables.items():
        all_results[name] = run_data_quality_checks(df, name, tables=tables, config=config, stage=stage)
    if report_dir:
        write_reports(all_results, report_dir)
    if enforce:
        enforce_gate(all_results)
    return all_results


def enforce_gate(all_results):
    """Raise DataQualityGateError if any dataset has a blocking failure."""
    problems = []
    for name, res in all_results.items():
        for check in res["blocking_failures"]:
            problems.append("%s.%s -> %s" % (name, check, res["results"][check]["message"]))
    if problems:
        stage = next(iter(all_results.values()))["stage"]
        raise DataQualityGateError("Data quality gate FAILED (%s stage): %s" % (stage, " | ".join(problems)))


# ------------------------------------------------------------------ reporting
def _jsonable(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    return str(o)


def render_markdown(res):
    icon = {"PASS": "✅ PASS", "FAIL": "⚠️ FAIL"}
    lines = [
        "# Data Quality Report — %s (%s stage)" % (res["dataset_name"], res["stage"]),
        "_Generated %s_" % datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        "",
        "**Checks run:** %d | **Passed:** %d | **Failed:** %d | **Gate:** %s" % (
            res["checks_run"], res["checks_passed"], res["checks_failed"],
            "PASSED" if res["gate_passed"] else "BLOCKED (%s)" % ", ".join(res["blocking_failures"])),
        "",
        "| Check | Status | Blocking | Details |",
        "|---|---|---|---|",
    ]
    for name, r in res["results"].items():
        detail = r["message"] if isinstance(r["details"], dict) else r["details"]
        lines.append("| %s | %s | %s | %s |" % (name, icon[r["status"]], "yes" if r["blocking"] else "no",
                                                 str(detail).replace("|", "/")))
    comp = res["results"].get("completeness")
    if comp and isinstance(comp["details"], dict):
        lines += ["", "**Completeness by column:** " + ", ".join("%s=%s" % kv for kv in comp["details"].items())]
    return "\n".join(lines) + "\n"


def _write_text_atomic(path, write):
    """Write to a temporary name, then rename over `path` (needs only a writable folder; see etl_pipeline.write_outputs)."""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        write(f)
    os.replace(tmp, path)


def write_reports(all_results, report_dir):
    os.makedirs(report_dir, exist_ok=True)
    stage = next(iter(all_results.values()))["stage"]
    suffix = "" if stage == "clean" else "_%s" % stage
    for name, res in all_results.items():
        _write_text_atomic(os.path.join(report_dir, "dq_report_%s%s.md" % (name, suffix)),
                           lambda f, res=res: f.write(render_markdown(res)))
    _write_text_atomic(os.path.join(report_dir, "dq_report%s.json" % suffix),
                       lambda f: json.dump({"run_timestamp": datetime.now().isoformat(), "stage": stage,
                                            "datasets": all_results}, f, indent=2, default=_jsonable))


# ------------------------------------------------------------------ CLI
def load_tables(stage, data_dir=None, output_dir=None):
    data_dir, output_dir = data_dir or DATA_DIR, output_dir or OUTPUT_DIR
    if stage == "raw":
        return {
            "projects": pd.read_csv(os.path.join(data_dir, "projects.csv")),
            "employees": pd.read_csv(os.path.join(data_dir, "employees.csv")),
            "transactions": pd.read_json(os.path.join(data_dir, "transactions.json")),
            "employees_salary_history": pd.read_csv(os.path.join(data_dir, "employees_salary_history.csv")),
        }
    return {n: pd.read_csv(os.path.join(output_dir, "%s_clean.csv" % n))
            for n in ("projects", "employees", "transactions", "employees_salary_history")}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--stage", choices=["raw", "clean"], default="clean")
    ap.add_argument("--config", default=None)
    ap.add_argument("--data-dir", default=None)
    ap.add_argument("--output-dir", default=None)
    ap.add_argument("--no-fail", action="store_true", help="always exit 0 (report only)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")

    tables = load_tables(args.stage, args.data_dir, args.output_dir)
    results = run_all(tables, args.stage, load_config(args.config), args.output_dir or OUTPUT_DIR, enforce=False)
    for name, r in results.items():
        print("%-13s checks=%d passed=%d failed=%d gate=%s" % (
            name, r["checks_run"], r["checks_passed"], r["checks_failed"], "PASS" if r["gate_passed"] else "BLOCKED"))
    try:
        enforce_gate(results)
    except DataQualityGateError as exc:
        print(str(exc))
        return 0 if args.no_fail else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
