# Power BI build guide - Task 2.4 (`outputs/presight_dashboard.pbix`)

The brief accepts a `.pbix` **or** an annotated mockup; `outputs/dashboard_mockup.pdf` already covers the mockup option.
This guide is for adding the `.pbix` as well (about 15 minutes). A `.pbix` can only be saved from Power BI Desktop itself.

## 1. Get the data
```bash
python solutions/submissions/Akanksha/02_sql_and_viz/export_powerbi_data.py
```
Writes 6 CSVs to `outputs/results/Akanksha/02_sql_and_viz/powerbi_data/`. In Power BI Desktop: **Get data > Text/CSV**, load all six
(`fact_transactions`, `dim_project`, `dim_vendor`, `dim_date`, `dim_employee`, `bridge_employee_project`).

## 2. Model (Model view)
| From (many) | To (one) | Column |
|---|---|---|
| fact_transactions | dim_project | project_key |
| fact_transactions | dim_vendor | vendor_key |
| fact_transactions | dim_date | date_key |

Leave `dim_employee` and the bridge unrelated (not needed for this page). Cross-filter direction: single.

## 3. Measures (Modeling > New measure)
```DAX
Total Budget       = SUM ( dim_project[budget] )
Total Actual Spend = SUM ( dim_project[actual_cost] )
% Over Budget      = DIVIDE ( CALCULATE ( COUNTROWS ( dim_project ), dim_project[is_over_budget] = TRUE () ), COUNTROWS ( dim_project ) )
Total Transactions = COUNTROWS ( fact_transactions )
Transaction Spend  = SUM ( fact_transactions[amount] )
```
Missing transaction amounts are **NULL, not zero** (flagged in `is_amount_missing`), so `SUM` ignores them correctly and an average is not biased.

## 4. Visuals (one page; each row is a required visual from the brief)
| Required visual | Build | Check value |
|---|---|---|
| KPI cards x4 | Card visuals: Total Budget, Total Actual Spend, % Over Budget, Total Transactions | **264,250,000** / **226,866,407** / **29.0%** / **50,000** |
| Bar chart (Q1) | Clustered bar: Axis `dim_project[department]`, Values Total Budget + Total Actual Spend | departments over 90% of budget appear on top |
| Line chart (Q5) | Line: Axis `dim_date[year_month]`, Legend `fact_transactions[category]`, Values Transaction Spend | one line per category |
| Table: top 10 by budget variance | Table: project_id, project_name, department, budget, actual_cost, budget_variance. Filter pane: `budget_variance` **Top N = 10 by budget_variance** | 10 rows |
| Donut (Q3) | Donut: Legend `dim_vendor[vendor_group]` (top 5 + "Other"), Values Transaction Spend | 6 slices |
| Slicers | `dim_project[region]`, `dim_project[status]`, `dim_date[year]` | all visuals respond |

Total spend across all transactions is 3,095,911,173 AED (740 transactions have no amount and are excluded from it).

## 5. Finish
- Insert > Text box at the top: **"Presight - Project Spend Performance | Akanksha Shreya | <date>"** (required by the brief).
- File > Save as > `outputs/presight_dashboard.pbix`. Optionally File > Export > PDF to refresh the PDF.
- Commit it: `git add outputs/presight_dashboard.pbix && git commit -m "Task 2.4: Power BI dashboard (.pbix)"`.
