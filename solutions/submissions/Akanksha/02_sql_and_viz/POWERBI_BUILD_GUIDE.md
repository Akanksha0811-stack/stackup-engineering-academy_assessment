# Power BI build guide - Task 2.4 (`outputs/presight_dashboard.pbix`)

The brief accepts a `.pbix` **or** an annotated mockup; `outputs/dashboard_mockup.pdf` already covers the mockup option.
A `.pbix` can only be written by Power BI Desktop itself, so the scripts below generate a complete **Power BI Project (PBIP)**
(model, relationships, measures and every required visual) and you open it and use *Save as*.

## 1. Generate the project (about 1 minute)
```bash
# from the repo root, after the ETL has produced outputs/*_clean.csv
python solutions/submissions/Akanksha/02_sql_and_viz/export_powerbi_data.py --out C:\pbi_build\data
python solutions/submissions/Akanksha/02_sql_and_viz/build_powerbi_project.py --data-dir C:\pbi_build\data --out C:\pbi_build\project
```
`--data-dir` must stay where it is: it becomes the `DataFolder` parameter the model reads the CSVs from (Transform data > Edit
parameters changes it later).

## 2. Open and save
1. Double-click `C:\pbi_build\project\presight_dashboard.pbip` (or Power BI Desktop > Open > Browse this device).
   Accept a prompt to enable the Power BI Project preview if shown. Wait for the data to load (50,000 rows).
2. **File > Save as** and save as `outputs\presight_dashboard.pbix` in this repo (Save as converts the project to a single `.pbix`).
3. Commit: `git add outputs/presight_dashboard.pbix && git commit -m "Task 2.4: Power BI dashboard (.pbix)"`.

## 3. What the project contains
Model (many-to-one, single direction): `fact_transactions` -> `dim_project`, `dim_vendor`, `dim_date`.

| Required visual (brief) | Built as | Check value |
|---|---|---|
| 4 KPI cards | Total Budget, Total Actual Spend, % Over-Budget Projects, Total Transactions | **264,250,000** / **226,866,407** / **29.0%** / **50,000** |
| Bar chart (Q1) | Clustered bar by `dim_project[department]`: Total Budget vs Total Actual Spend | |
| Line chart (Q5) | `dim_date[year_month]` x `fact_transactions[category]`, Transaction Spend | |
| Table | Top 10 projects by Budget Variance (Top N filter on `project_id`) | 10 rows |
| Donut (Q3) | `dim_vendor[vendor_group]` = top 5 vendors + "Other" | 6 slices |
| Slicers | Region, Project Status, Year (project start year) | all visuals respond |
| Title text box | "Presight - Project Spend Performance \| Akanksha Shreya \| <date>" | |

Missing transaction amounts are **NULL, not zero** (flagged in `is_amount_missing`), so totals and averages are not biased.
Total transaction spend is 3,095,911,173 AED (740 transactions have no amount and are excluded from it).

## 4. If something looks wrong
The project files are text (TMDL + `report.json`), so a problem can be fixed in the generator and re-run. If Desktop reports a
visual error, open the visual's field wells and re-drag the fields, then Save as as above.
