# Power BI build guide - Task 2.4 (`outputs/presight_dashboard.pbix`)

The brief accepts a `.pbix` **or** an annotated mockup; this repo has both (`outputs/presight_dashboard.pbix` and
`outputs/dashboard_mockup.pdf`). This guide explains how to rebuild the `.pbix` **by hand in Power BI Desktop** from the
star-schema CSVs that `export_powerbi_data.py` writes. The `.pbix` is a data snapshot; to refresh it, re-run the export and
point Power BI at the new CSVs (Transform data > Data source settings).

## 1. Export the data (about 1 minute)
```bash
# from the repo root, after the ETL has produced outputs/*_clean.csv
python solutions/submissions/Akanksha/02_sql_and_viz/export_powerbi_data.py --out C:\pbi_build\data
```
This runs `01_foundations/data_model.sql` in a fresh DuckDB and writes six CSVs. The dashboard uses four of them:
`fact_transactions.csv`, `dim_project.csv`, `dim_vendor.csv` and `dim_date.csv`. The export adds two helper columns:
`dim_date[year_month]` (`YYYY-MM`) and `dim_vendor[vendor_group]` (the vendor name for the top 5 vendors by spend,
otherwise `Other`).

## 2. Load the four tables
Power BI Desktop > **Home > Get data > Text/CSV**, one table per file, then **Transform data** to confirm the types:

| Table | Columns to check |
|---|---|
| `fact_transactions` | `transaction_key`, `project_key`, `vendor_key`, `date_key` whole number; `amount` decimal number; `is_amount_missing` true/false; `category`, `payment_status` text |
| `dim_project` | `project_key` whole number; `start_date`, `end_date` date; `budget`, `actual_cost`, `budget_variance` decimal number; `is_over_budget` true/false; `department`, `status`, `region`, `project_id`, `project_name` text |
| `dim_vendor` | `vendor_key` whole number; `vendor_name`, `vendor_group` text |
| `dim_date` | `date_key`, `year`, `month` whole number; `full_date` date; `year_month` text |

Missing transaction amounts are **NULL, not zero** (flagged in `is_amount_missing`), so `SUM` skips them and no total or
average is biased. Close and apply.

## 3. Model
In **Model view**, create three relationships, each **many-to-one, single direction** (fact on the many side):

| From (many) | To (one) |
|---|---|
| `fact_transactions[project_key]` | `dim_project[project_key]` |
| `fact_transactions[vendor_key]` | `dim_vendor[vendor_key]` |
| `fact_transactions[date_key]` | `dim_date[date_key]` |

Add one calculated column on `dim_project` (**Table tools > New column**):
```
start_year = YEAR(dim_project[start_date])
```
Add six measures (**Table tools > New measure**; the first four on `dim_project`, the last two on `fact_transactions`):
```
Total Budget            = SUM(dim_project[budget])
Total Actual Spend      = SUM(dim_project[actual_cost])
Over Budget Project %   = DIVIDE(CALCULATE(COUNTROWS(dim_project), dim_project[is_over_budget] = TRUE()), COUNTROWS(dim_project))
Budget Variance (Total) = SUM(dim_project[budget_variance])
Total Transactions      = COUNTROWS(fact_transactions)
Transaction Spend       = SUM(fact_transactions[amount])
```
Formats: `Over Budget Project %` as percentage with 1 decimal; the others as whole numbers with thousands separators.

## 4. Visuals (one page, about 1280 x 840)
| Required visual (brief) | How to build it | Check value |
|---|---|---|
| Title text box | Insert > Text box: `Presight - Project Spend Performance \| Akanksha Shreya \| <date>` (bold, 18 pt, across the top) | |
| 4 KPI cards | Four **Card** visuals: `Total Budget`, `Total Actual Spend`, `Over Budget Project %`, `Total Transactions` | **264,250,000** / **226,866,407** / **29.0%** / **50,000** |
| Bar chart (Q1) | **Clustered bar**: Y axis `dim_project[department]`; values `Total Budget` and `Total Actual Spend` | 12 departments |
| Line chart (Q5) | **Line chart**: X axis `dim_date[year_month]`; legend `fact_transactions[category]`; values `Transaction Spend` | one line per category |
| Table | **Table** with `project_id`, `project_name`, `Total Budget`, `Budget Variance (Total)`. Filters pane > this visual: `project_id` > **Top N** > Top **10** > By value `Budget Variance (Total)` | 10 rows |
| Donut (Q3) | **Donut chart**: legend `dim_vendor[vendor_group]`; values `Transaction Spend` | 6 slices; "Other" is 78.55% |
| Slicers | Three **Slicer** visuals: `dim_project[region]`, `dim_project[status]`, `dim_project[start_year]` | all visuals respond |

Suggested layout: title across the top, the four KPI cards in a row under it, the bar and line charts side by side (about
340 px tall), and the donut, the table and the three slicers in the bottom row. Make the table tall enough to show the
Budget Variance column and the bar chart tall enough to show all 12 departments.

Known and expected: the **Year** slicer has a `(Blank)` entry, because 65 projects have no start date in the source.
Total transaction spend is 3,095,911,173 AED (740 transactions have no amount and are excluded from it).

## 5. Save
**File > Save as** `outputs\presight_dashboard.pbix`, then commit it:
`git add outputs/presight_dashboard.pbix && git commit -m "Task 2.4: Power BI dashboard (.pbix)"`.

If a number differs from the check values above, re-run the export (it always reads the current `outputs/*_clean.csv`) and
compare with `outputs/results/Akanksha/02_sql_and_viz/sql_workflow_results.txt`.
