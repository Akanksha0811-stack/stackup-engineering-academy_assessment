"""
Presight - Task 2.4: generate an openable Power BI Project (PBIP) for the executive dashboard.
Author: Akanksha Shreya

Builds   presight_dashboard.pbip
         presight_dashboard.SemanticModel/   TMDL star schema over the CSVs from export_powerbi_data.py
         presight_dashboard.Report/          one page with every visual the brief requires

Then open the .pbip in Power BI Desktop and use File > Save as to produce outputs/presight_dashboard.pbix
(a .pbix can only be written by Power BI Desktop itself; this script prepares everything it needs).

Model (relationships are many-to-one, single direction):
    fact_transactions[project_key] -> dim_project[project_key]
    fact_transactions[vendor_key]  -> dim_vendor[vendor_key]
    fact_transactions[date_key]    -> dim_date[date_key]
Missing transaction amounts are NULL (not zero): SUM ignores them, so no average or total is biased.

Required visuals (tasks/02_sql_and_viz/INSTRUCTIONS.md, Task 2.4):
    4 KPI cards | bar: actual vs budget by department (Q1) | line: monthly spend by category (Q5)
    table: top 10 projects by budget variance | donut: top 5 vendors + Other (Q3) | slicers: region, status, year
    + a title text box with the author name and date.

Usage:
    python export_powerbi_data.py --out <DATA_DIR>
    python build_powerbi_project.py --data-dir <DATA_DIR> --out <PROJECT_DIR> [--author "Akanksha Shreya"] [--date 2026-11-30]
"""
from __future__ import annotations

import argparse
import json
import os
import uuid

NAVY = "#0B2545"


def g():
    return str(uuid.uuid4())


def w(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)


# ------------------------------------------------------------------ semantic model
# (name, TMDL dataType, M type, summarizeBy, formatString)
COLUMNS = {
    "fact_transactions": [
        ("transaction_key", "int64", "Int64.Type", "none", None),
        ("transaction_id", "string", "type text", "none", None),
        ("project_key", "int64", "Int64.Type", "none", None),
        ("vendor_key", "int64", "Int64.Type", "none", None),
        ("date_key", "int64", "Int64.Type", "none", None),
        ("amount", "double", "type number", "none", "#,0.00"),
        ("is_amount_missing", "boolean", "type logical", "none", None),
        ("category", "string", "type text", "none", None),
        ("payment_status", "string", "type text", "none", None),
    ],
    "dim_project": [
        ("project_key", "int64", "Int64.Type", "none", None),
        ("project_id", "string", "type text", "none", None),
        ("project_name", "string", "type text", "none", None),
        ("department", "string", "type text", "none", None),
        ("status", "string", "type text", "none", None),
        ("region", "string", "type text", "none", None),
        ("start_date", "dateTime", "type date", "none", "Long Date"),
        ("end_date", "dateTime", "type date", "none", "Long Date"),
        ("budget", "double", "type number", "none", "#,0"),
        ("actual_cost", "double", "type number", "none", "#,0"),
        ("budget_variance", "double", "type number", "none", "#,0"),
        ("is_over_budget", "boolean", "type logical", "none", None),
    ],
    "dim_vendor": [
        ("vendor_key", "int64", "Int64.Type", "none", None),
        ("vendor_id", "string", "type text", "none", None),
        ("vendor_name", "string", "type text", "none", None),
        ("vendor_group", "string", "type text", "none", None),
    ],
    "dim_date": [
        ("date_key", "int64", "Int64.Type", "none", None),
        ("full_date", "dateTime", "type date", "none", "Long Date"),
        ("year", "int64", "Int64.Type", "none", "0"),
        ("month", "int64", "Int64.Type", "none", "0"),
        ("year_month", "string", "type text", "none", None),
    ],
}

# (name, DAX, formatString)
MEASURES = {
    "dim_project": [
        ("Total Budget", "SUM(dim_project[budget])", "#,0"),
        ("Total Actual Spend", "SUM(dim_project[actual_cost])", "#,0"),
        ("Over Budget Project %",
         "DIVIDE(CALCULATE(COUNTROWS(dim_project), dim_project[is_over_budget] = TRUE()), COUNTROWS(dim_project))", "0.0%"),
        ("Budget Variance (Total)", "SUM(dim_project[budget_variance])", "#,0"),
    ],
    "fact_transactions": [
        ("Total Transactions", "COUNTROWS(fact_transactions)", "#,0"),
        ("Transaction Spend", "SUM(fact_transactions[amount])", "#,0"),
    ],
}

CALC_COLUMNS = {
    "dim_project": [("start_year", "YEAR([start_date])", "int64", "0")],
}

RELATIONSHIPS = [
    ("fact_transactions", "project_key", "dim_project", "project_key"),
    ("fact_transactions", "vendor_key", "dim_vendor", "vendor_key"),
    ("fact_transactions", "date_key", "dim_date", "date_key"),
]


def table_tmdl(table):
    out = ["table %s\n\tlineageTag: %s\n\n" % (table, g())]
    for name, dax, fmt in MEASURES.get(table, []):
        q = "'%s'" % name if (" " in name or "%" in name or "(" in name) else name
        out.append("\tmeasure %s = %s\n\t\tformatString: %s\n\t\tlineageTag: %s\n\n" % (q, dax, fmt, g()))
    for name, dtype, mtype, summ, fmt in COLUMNS[table]:
        s = "\tcolumn %s\n\t\tdataType: %s\n" % (name, dtype)
        if fmt:
            s += "\t\tformatString: %s\n" % fmt
        s += "\t\tlineageTag: %s\n\t\tsummarizeBy: %s\n\t\tsourceColumn: %s\n" % (g(), summ, name)
        if dtype == "dateTime":
            s += "\n\t\tannotation UnderlyingDateTimeDataType = Date\n"
        out.append(s + "\n")
    for name, dax, dtype, fmt in CALC_COLUMNS.get(table, []):
        out.append("\tcolumn %s = %s\n\t\tdataType: %s\n\t\tformatString: %s\n\t\tlineageTag: %s\n\t\tsummarizeBy: none\n\n"
                   % (name, dax, dtype, fmt, g()))
    cols = ", ".join('"%s"' % c[0] for c in COLUMNS[table])
    types = ", ".join('{"%s", %s}' % (c[0], c[2]) for c in COLUMNS[table])
    out.append(
        "\tpartition %s = m\n\t\tmode: import\n\t\tsource =\n"
        "\t\t\t\tlet\n"
        "\t\t\t\t\tSource = Csv.Document(File.Contents(DataFolder & \"\\%s.csv\"), [Delimiter=\",\", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),\n"
        "\t\t\t\t\tPromoted = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),\n"
        "\t\t\t\t\tSelected = Table.SelectColumns(Promoted, {%s}),\n"
        "\t\t\t\t\tTyped = Table.TransformColumnTypes(Selected, {%s})\n"
        "\t\t\t\tin\n\t\t\t\t\tTyped\n\n"
        "\tannotation PBI_ResultType = Table\n" % (table, table, cols, types))
    return "".join(out)


def write_model(sm, data_dir):
    w(os.path.join(sm, ".platform"), json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "SemanticModel", "displayName": "presight_dashboard"},
        "config": {"version": "2.0", "logicalId": g()}}, indent=2))
    w(os.path.join(sm, "definition.pbism"), json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
        "version": "4.2", "settings": {}}, indent=2))
    w(os.path.join(sm, "definition", "database.tmdl"), "database\n\tcompatibilityLevel: 1606\n\n")
    tables = list(COLUMNS)
    order = json.dumps(["DataFolder"] + tables)
    model = ("model Model\n\tculture: en-US\n\tdefaultPowerBIDataSourceVersion: powerBI_V3\n\tdiscourageImplicitMeasures\n"
             "\tsourceQueryCulture: en-US\n\tdataAccessOptions\n\t\tlegacyRedirects\n\t\treturnErrorValuesAsNull\n\n"
             "annotation PBI_QueryOrder = %s\n\nannotation __PBI_TimeIntelligenceEnabled = 0\n\n" % order
             + "".join("ref table %s\n" % t for t in tables) + "\n")
    w(os.path.join(sm, "definition", "model.tmdl"), model)
    w(os.path.join(sm, "definition", "relationships.tmdl"), "\n".join(
        "relationship %s\n\tfromColumn: %s.%s\n\ttoColumn: %s.%s\n" % (g(), a, b, c, d) for a, b, c, d in RELATIONSHIPS))
    w(os.path.join(sm, "definition", "expressions.tmdl"),
      'expression DataFolder = "%s" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]\n'
      "\tlineageTag: %s\n\n\tannotation PBI_ResultType = Text\n\n" % (data_dir.replace("/", "\\"), g()))
    for t in tables:
        w(os.path.join(sm, "definition", "tables", t + ".tmdl"), table_tmdl(t))


# ------------------------------------------------------------------ report
ALIAS = {"dim_project": "p", "fact_transactions": "f", "dim_vendor": "v", "dim_date": "d"}


def col(entity, prop):
    return {"Column": {"Expression": {"SourceRef": {"Source": ALIAS[entity]}}, "Property": prop}, "Name": "%s.%s" % (entity, prop)}


def meas(entity, prop):
    return {"Measure": {"Expression": {"SourceRef": {"Source": ALIAS[entity]}}, "Property": prop}, "Name": "%s.%s" % (entity, prop)}


def order_by(kind, entity, prop, direction=2):
    return {"Direction": direction, "Expression": {kind: {"Expression": {"SourceRef": {"Source": ALIAS[entity]}}, "Property": prop}}}


def visual(x, y, width, height, z, vtype, selects, projections, title, order=None, filters="[]", objects=None):
    entities = sorted({s[next(iter(s))]["Expression"]["SourceRef"]["Source"] for s in selects})
    rev = {v: k for k, v in ALIAS.items()}
    proto = {"Version": 2, "From": [{"Name": a, "Entity": rev[a], "Type": 0} for a in entities], "Select": selects}
    if order:
        proto["OrderBy"] = order
    cfg = {
        "name": g(),
        "layouts": [{"id": 0, "position": {"x": x, "y": y, "z": z, "width": width, "height": height, "tabOrder": z}}],
        "singleVisual": {
            "visualType": vtype, "projections": projections, "prototypeQuery": proto,
            "drillFilterOtherVisuals": True, "hasDefaultSort": True, "objects": objects or {},
            "vcObjects": {"title": [{"properties": {
                "show": {"expr": {"Literal": {"Value": "true"}}},
                "text": {"expr": {"Literal": {"Value": "'%s'" % title}}},
                "fontColor": {"solid": {"color": {"expr": {"Literal": {"Value": "'%s'" % NAVY}}}}}}}]},
        },
    }
    return {"config": json.dumps(cfg), "filters": filters, "height": height, "width": width, "x": x, "y": y, "z": z}


def top10_filter():
    p = lambda: {"Column": {"Expression": {"SourceRef": {"Source": "p"}}, "Property": "project_id"}}  # noqa: E731
    return json.dumps([{
        "name": g().replace("-", "")[:20],
        "expression": {"Column": {"Expression": {"SourceRef": {"Entity": "dim_project"}}, "Property": "project_id"}},
        "filter": {"Version": 2,
                   "From": [{"Name": "subquery", "Expression": {"Subquery": {"Query": {
                       "Version": 2, "From": [{"Name": "p", "Entity": "dim_project", "Type": 0}],
                       "Select": [dict(p(), Name="field")],
                       "OrderBy": [order_by("Measure", "dim_project", "Budget Variance (Total)")], "Top": 10}}}, "Type": 2},
                       {"Name": "p", "Entity": "dim_project", "Type": 0}],
                   "Where": [{"Condition": {"In": {"Expressions": [p()], "Table": {"SourceRef": {"Source": "subquery"}}}}}]},
        "type": "TopN", "howCreated": 0, "isHiddenInViewMode": False}])


def write_report(rp, author, date):
    w(os.path.join(rp, ".platform"), json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Report", "displayName": "presight_dashboard"},
        "config": {"version": "2.0", "logicalId": g()}}, indent=2))
    w(os.path.join(rp, "definition.pbir"), json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
        "version": "4.0", "datasetReference": {"byPath": {"path": "../presight_dashboard.SemanticModel"}}}, indent=2))

    vcs, z = [], 0
    kpis = [("dim_project", "Total Budget", "Total Budget (AED)"),
            ("dim_project", "Total Actual Spend", "Total Actual Spend (AED)"),
            ("dim_project", "Over Budget Project %", "% Over-Budget Projects"),
            ("fact_transactions", "Total Transactions", "Total Transactions")]
    for (ent, m, title), x in zip(kpis, (16, 336, 656, 976)):
        vcs.append(visual(x, 56, 288, 96, z, "card", [meas(ent, m)], {"Values": [{"queryRef": "%s.%s" % (ent, m)}]}, title)); z += 1000

    vcs.append(visual(16, 168, 610, 300, z, "clusteredBarChart",
                      [col("dim_project", "department"), meas("dim_project", "Total Budget"), meas("dim_project", "Total Actual Spend")],
                      {"Category": [{"queryRef": "dim_project.department", "active": True}],
                       "Y": [{"queryRef": "dim_project.Total Budget"}, {"queryRef": "dim_project.Total Actual Spend"}]},
                      "Actual Spend vs Budget by Department (Q1)",
                      order=[order_by("Measure", "dim_project", "Total Actual Spend")])); z += 1000

    vcs.append(visual(642, 168, 622, 300, z, "lineChart",
                      [col("dim_date", "year_month"), col("fact_transactions", "category"), meas("fact_transactions", "Transaction Spend")],
                      {"Category": [{"queryRef": "dim_date.year_month", "active": True}],
                       "Series": [{"queryRef": "fact_transactions.category"}],
                       "Y": [{"queryRef": "fact_transactions.Transaction Spend"}]},
                      "Monthly Transaction Spend by Category (Q5)")); z += 1000

    vcs.append(visual(498, 484, 300, 300, z, "donutChart",
                      [col("dim_vendor", "vendor_group"), meas("fact_transactions", "Transaction Spend")],
                      {"Category": [{"queryRef": "dim_vendor.vendor_group", "active": True}],
                       "Y": [{"queryRef": "fact_transactions.Transaction Spend"}]},
                      "Vendor Concentration: Top 5 + Other (Q3)",
                      order=[order_by("Measure", "fact_transactions", "Transaction Spend")])); z += 1000

    vcs.append(visual(814, 484, 450, 300, z, "tableEx",
                      [col("dim_project", "project_id"), col("dim_project", "project_name"),
                       meas("dim_project", "Total Budget"), meas("dim_project", "Budget Variance (Total)")],
                      {"Values": [{"queryRef": "dim_project.project_id"}, {"queryRef": "dim_project.project_name"},
                                  {"queryRef": "dim_project.Total Budget"}, {"queryRef": "dim_project.Budget Variance (Total)"}]},
                      "Top 10 Projects by Budget Variance",
                      order=[order_by("Measure", "dim_project", "Budget Variance (Total)")], filters=top10_filter())); z += 1000

    for (prop, title), x in zip((("region", "Region"), ("status", "Project Status"), ("start_year", "Year (project start)")), (16, 174, 332)):
        vcs.append(visual(x, 484, 150, 300, z, "slicer", [col("dim_project", prop)],
                          {"Values": [{"queryRef": "dim_project.%s" % prop, "active": True}]}, title)); z += 1000

    title_cfg = {"name": g(), "layouts": [{"id": 0, "position": {"x": 16, "y": 8, "z": z, "width": 1248, "height": 44, "tabOrder": z}}],
                 "singleVisual": {"visualType": "textbox", "drillFilterOtherVisuals": True, "vcObjects": {},
                                  "objects": {"general": [{"properties": {"paragraphs": [{"textRuns": [{
                                      "value": "Presight \u2014 Project Spend Performance  |  %s  |  %s" % (author, date),
                                      "textStyle": {"fontWeight": "bold", "fontSize": "18px", "color": NAVY}}]}]}}]}}}
    vcs.append({"config": json.dumps(title_cfg), "filters": "[]", "height": 44, "width": 1248, "x": 16, "y": 8, "z": z})

    report = {
        "config": json.dumps({"version": "5.66", "themeCollection": {"baseTheme": {
            "name": "CY24SU10", "version": {"visual": "2.12.0", "report": "3.4.0", "page": "2.3.1"}}},
            "activeSectionIndex": 0, "defaultDrillFilterOtherVisuals": True, "linguisticSchemaSyncVersion": 2,
            "settings": {"useStylableVisualContainerHeader": True, "defaultFilterActionIsDataFilter": True, "useEnhancedTooltips": False}}),
        "filters": "[]", "layoutOptimization": 0,
        "sections": [{"config": "{}", "displayName": "Spend Performance", "displayOption": 1, "filters": "[]",
                      "height": 800.0, "name": "ReportSection" + g().replace("-", "")[:12],
                      "visualContainers": vcs, "width": 1280.0}],
    }
    w(os.path.join(rp, "report.json"), json.dumps(report, indent=2))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data-dir", required=True, help="folder holding the CSVs written by export_powerbi_data.py")
    ap.add_argument("--out", required=True, help="folder to create the PBIP project in")
    ap.add_argument("--author", default="Akanksha Shreya")
    ap.add_argument("--date", default="2026-11-30")
    a = ap.parse_args()
    data_dir, out = os.path.abspath(a.data_dir), os.path.abspath(a.out)
    missing = [t for t in COLUMNS if not os.path.exists(os.path.join(data_dir, t + ".csv"))]
    if missing:
        raise SystemExit("missing CSVs in %s: %s (run export_powerbi_data.py first)" % (data_dir, ", ".join(missing)))
    w(os.path.join(out, "presight_dashboard.pbip"), json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json",
        "version": "1.0", "artifacts": [{"report": {"path": "presight_dashboard.Report"}}],
        "settings": {"enableAutoRecovery": True}}, indent=2))
    write_model(os.path.join(out, "presight_dashboard.SemanticModel"), data_dir)
    write_report(os.path.join(out, "presight_dashboard.Report"), a.author, a.date)
    print("PBIP project written to", out)
    print("Open:", os.path.join(out, "presight_dashboard.pbip"))


if __name__ == "__main__":
    main()
