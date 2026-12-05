# Presight - Data Governance Document

**Author:** Akanksha Shreya
**Scope:** projects, employees, transactions, employees_salary_history
**Status:** v2 - revised after panel feedback (conflicting permissions and classifications resolved; reasoning made explicit). Regulatory periods below (labour claims: 2 years from the end of employment; Corporate Tax records: 7 years after the tax period; VAT records: 5 years) and the 10-year salary-history policy margin are to be confirmed by Legal / Compliance before adoption.

---

## Section 1 - Data Inventory

| Dataset | Source system | Format | Update frequency | Volume estimate | Daily growth |
|---|---|---|---|---|---|
| projects | Project Management System | CSV | Daily batch | ~500 rows | ~1-3/day |
| employees | HRIS | CSV | Daily batch | ~1,000 rows | Low, ~0-2/day |
| transactions | Finance/Procurement system | JSON | Near real-time | ~50,000 rows | ~100-300/day |
| employees_salary_history | HRIS payroll module | CSV | Event-triggered | ~1,800 rows | Low, ~5-10/day |

The platform event stream (`events_stream/*.jsonl`, ~100,000 events) is a fifth, operational dataset used by Spark and Kafka. It carries `user_id` (an employee identifier) and is governed as **Personal (pseudonymous)** with the same access and retention rules as `employees`; it is shown in the lineage but is not one of the four datasets this document classifies column by column.

---

## Section 2 - Data Classification

Levels: **Public** (shareable externally), **Internal** (internal use, no regulatory requirement), **Confidential** (restricted business data), **Personal (PII)** (identifies or relates to a person; regulation applies).

Rules applied consistently across all four datasets (the first version contradicted itself here):

1. **An employee identifier is personal data.** `employee_id` is a pseudonymous identifier - it cannot identify someone on its own, but anyone with the HR master table can re-identify it, so GDPR (Art. 4(5) pseudonymisation) and UAE PDPL still apply. Every column that carries an employee ID (`manager_id`, `project_manager_id`, `approved_by`) is therefore classified the same way. (Earlier, `approved_by` was PII while `employee_id` was Internal for the same value.)
2. **Salary is personal AND confidential**, wherever it appears (`employees.salary`, `previous_salary`, `new_salary`). Earlier, `employees.salary` was only "Confidential" while the same figure in salary history was "PII + Confidential".
3. No column in these four datasets is **Public**.

### projects
| Column | Classification | Regulation | Notes |
|---|---|---|---|
| project_id, project_name | Internal | - | |
| department, status, priority, region | Internal | - | |
| start_date, end_date, duration_days | Internal | - | |
| budget, actual_cost, budget_variance, budget_utilisation_pct | Confidential | - | Financial data |
| project_manager_id | Personal (pseudonymous ID) | GDPR, UAE PDPL | Rule 1 |
| risk_level, is_over_budget, status_category | Internal | - | Derived |

### employees
| Column | Classification | Regulation | Notes |
|---|---|---|---|
| employee_id, manager_id | Personal (pseudonymous ID) | GDPR, UAE PDPL | Rule 1 |
| full_name | Personal PII | GDPR, UAE PDPL | Direct identifier |
| email | Personal PII | GDPR, UAE PDPL | Direct identifier |
| hire_date, years_experience | Personal PII | GDPR, UAE PDPL | Employment data about an identifiable person |
| salary | Personal PII + Confidential | GDPR, UAE PDPL | Rule 2 |
| department, role, level, region, status | Internal | - | Business attributes (become personal when combined with a name - access is controlled at table level) |
| *_was_missing / *_was_invalid / salary_anomaly | Internal | - | ETL data-quality flags |

### transactions
| Column | Classification | Regulation | Notes |
|---|---|---|---|
| transaction_id, invoice_ref | Internal | - | |
| project_id, vendor_id, vendor_name, category | Internal | - | |
| amount, amount_aed, currency, is_amount_missing | Confidential | - | Financial data |
| transaction_date, payment_status | Internal | - | |
| approved_by, approver_name | Personal (pseudonymous ID) / Personal PII | GDPR, UAE PDPL | Rule 1; approver_name is a direct identifier |
| notes | Confidential | - | Free text; may contain sensitive commentary |

### employees_salary_history
| Column | Classification | Regulation | Notes |
|---|---|---|---|
| employee_id | Personal (pseudonymous ID) | GDPR, UAE PDPL | Rule 1 |
| previous_salary, new_salary | Personal PII + Confidential | GDPR, UAE PDPL | Rule 2 |
| previous_role, new_role, previous_level, new_level | Personal PII | GDPR, UAE PDPL | Career history of an identifiable person |
| effective_date | Personal PII | GDPR, UAE PDPL | Date of an employment event |
| change_type, change_reason | Confidential | GDPR, UAE PDPL | Can reveal performance or disciplinary context |

---

## Section 3 - Data Ownership

| Dataset | Data Owner | Data Steward | Access approver |
|---|---|---|---|
| projects | Head of PMO | Senior Data Engineer | PMO Director |
| employees | Head of HR | HR Systems Administrator | Head of HR |
| transactions | Head of Finance | Finance Data Analyst | Finance Director |
| employees_salary_history | Head of HR | Payroll Lead | Head of HR **and** Head of Finance (both must approve) |

**Owner vs Steward, in my own words.** The Data Owner is the *accountable* business role: they decide who may use the data and what it may be used for, and they answer for misuse. The Data Steward is the *responsible* day-to-day role: they keep the data accurate, run the access list the Owner approved, apply retention, and raise quality issues. The Owner sets the rules; the Steward operates them; neither is the same as the Data Engineer, who builds the pipelines but owns no data.

---

## Section 4 - Retention Policy

| Dataset | Retention period | Justification (business need + regulation) | Disposal method | Enforced by |
|---|---|---|---|---|
| projects | 7 years after project closure | Business: year-on-year budget and delivery analysis. Regulation: carries financial figures that support accounting records (Corporate Tax records are kept 7 years after the tax period; see transactions) | Archive after 2 years, delete after 7 | Senior Data Engineer (Steward) |
| employees | Employment + 7 years after termination | Business: rehire, references, disputes. Regulation: payroll and employment records that support Corporate Tax filings are kept 7 years after the tax period, which is longer than the UAE labour-claim window (2 years from the end of employment, 2024 amendment), so 7 years covers both; PDPL storage-limitation means no longer than needed, so identifiers are anonymised at the end | Anonymise identifiers (name, email, ID) after the window; keep non-identifying aggregates | HR Systems Administrator |
| transactions | 7 years from transaction date | Business: audit, vendor disputes. Regulation: UAE tax record-keeping - Corporate Tax records are kept 7 years after the tax period and VAT records 5 years; the longer one governs, so 7 | Archive after 2 years, delete after 7 | Finance Data Analyst |
| employees_salary_history | **10 years after termination** | See below | Archive to restricted storage after 2 years; **joint HR + Finance sign-off** before any deletion | Payroll Lead, with Head of Finance |

**Why the periods differ - the principle.** Retention = the *longest* applicable legal or business need, no longer, because PDPL and GDPR both limit storage to what is necessary. So each period traces to one driver: transactions and projects follow financial record-keeping (Corporate Tax: 7 years after the tax period; VAT: 5; the longer governs); employees follow payroll record-keeping aligned to the same 7-year tax period, which also outlasts the 2-year labour-claim window; salary history is deliberately longer (10), a policy margin set above both statutory windows, not a statutory figure.

**Special consideration - employees_salary_history.csv.** It carries a longer period than other employee data because pay history can be asked for years after someone leaves: (1) labour law - salary history is the core evidence for end-of-service gratuity calculations and wage disputes, but UAE labour claims must be filed within 2 years of the end of employment (2024 amendment), so the labour window alone does not justify 10 years; (2) tax and audit - payroll records support Corporate Tax (kept 7 years after the tax period), and historical compensation can be requested in FTA or external audits that look back several years. Ten years after termination is therefore a **deliberate policy margin** above both the 2-year labour window and the 7-year tax period, not a legal minimum. I would review it annually with Legal because a long period must itself be justified under PDPL storage limitation. After 2 years the data moves to restricted archive storage so the *exposure* shrinks even though the *period* is long. Deletion needs HR and Finance together because neither alone owns both the labour and the tax obligation.

**Status of the figures.** The statutory periods quoted in this section (labour claims: 2 years from the end of employment; Corporate Tax records: 7 years after the tax period; VAT records: 5 years) are **to be confirmed by Legal** before this policy is signed off. The 10-year salary-history period is a policy margin and is also **to be confirmed by Legal**.

---

## Section 5 - Access Control

Access levels: `None`, `Read`, `Read + Write`, `Full (including delete)`. Superscripts explain the restriction behind a level; the table itself uses only the four allowed levels (the first version mixed in free text such as "Read, excl salary", which is how the contradictions crept in).

| Persona | Projects | Employees | Transactions | Salary History |
|---|---|---|---|---|
| Data Engineer | Read + Write | Read ¹ | Read + Write | None ² |
| BI Analyst | Read | Read ¹ | Read | None |
| Finance Team | Read | None | Read + Write | None ³ |
| HR Team | None | Read + Write ⁴ | None | Read + Write ⁴ |
| Executive | Read | Read ¹ | Read | None ³ |

¹ **Masked view**: salary, email, hire_date and years_experience are excluded; identifiers pseudonymised outside production. Only HR sees the unmasked table.
² **Human** data engineers have no interactive access. The warehouse SCD2 load needs salary history, so it runs under a dedicated service account approved by the Head of HR **and** Head of Finance (the dataset's approvers); its use is logged.
³ **No table access.** Finance and Executives receive compensation *insight* only through HR-approved aggregated reports (a report is not access to the table - the first version listed "None, aggregated reports only", which contradicted itself).
⁴ **Write, never delete.** Salary history is append-only (a change is a new row), and employee records are corrected, not erased. Nobody holds `Full (including delete)` on either dataset: deletion happens only through the retention process in Section 4 (anonymisation / joint-sign-off disposal), executed by the Steward's service account. This resolves the earlier conflict where HR had "Full incl delete" on salary history while Section 4 required joint sign-off.

**Why these levels (least privilege - each persona gets the minimum its job needs):**
- *Data Engineer* writes projects and transactions because the pipelines load them; reads only the masked employee view because pipelines need keys, not salaries.
- *BI Analyst* reads for reporting and has no write path - dashboards must not alter source data.
- *Finance Team* owns transactions (so Read + Write) and has no operational reason to see individual employees; payroll cost reaches them as an approved aggregate.
- *HR Team* is the only persona that works with compensation, so it is the only one with salary history, with logging and quarterly access review.
- *Executive* gets oversight (read) of projects and transactions and the masked employee view, nothing more.
- *Cross-check:* every cell above agrees with Section 3 (approvers), Section 2 (anything PII/confidential is masked or None) and Section 4 (no one can delete outside the retention process).

---

## Section 6 - Data Lineage

```mermaid
flowchart LR
    subgraph Sources["Source Systems"]
        S1[Project Mgmt System]
        S2[HRIS]
        S3[Finance/Procurement]
        S4[HRIS Payroll Module]
        S5[Platform event stream]
    end
    subgraph Raw["Raw Datasets"]
        R1[projects.csv]
        R2[employees.csv]
        R3[transactions.json]
        R4[employees_salary_history.csv]
        R5[events_2025_*.jsonl]
    end
    G1{{"DQ gate 1 - RAW<br/>completeness, uniqueness,<br/>referential integrity BLOCK"}}
    T1["Transform / clean<br/>(etl_pipeline.py)<br/>flags, no silent zero-fill"]
    G2{{"DQ gate 2 - CLEAN<br/>all 6 check types BLOCK"}}
    subgraph Clean["Cleaned Datasets"]
        C1[projects_clean.csv]
        C2[employees_clean.csv]
        C3[transactions_clean.csv]
        C4[employees_salary_history_clean.csv]
    end
    subgraph Warehouse["Star Schema Warehouse (DuckDB)"]
        W1[(dim_project)]
        W2[(dim_employee SCD2)]
        W3[(dim_vendor)]
        W4[(dim_date)]
        W5[(fact_transactions)]
        W6[(bridge_employee_project)]
    end
    subgraph Reporting["Reporting Layer"]
        B1[SQL business queries]
        B2[Dashboard]
        B3["Spark aggregations (UTC)"]
        B4[Kafka: January stream]
    end
    AF[Airflow presight_etl_pipeline<br/>06:00 Asia/Dubai]

    S1 --> R1
    S2 --> R2
    S3 --> R3
    S4 --> R4
    S5 --> R5
    R1 --> G1
    R2 --> G1
    R3 --> G1
    R4 --> G1
    G1 -->|pass| T1
    T1 --> G2
    G2 -->|pass| C1
    G2 -->|pass| C2
    G2 -->|pass| C3
    G2 -->|pass| C4
    G1 -. fail: run stops, reports only .-> X[No outputs written]
    G2 -. fail: run stops .-> X
    C1 --> W1
    C4 --> W2
    C2 --> W2
    C3 --> W3
    C3 --> W5
    C3 --> W4
    C1 --> W6
    R5 --> W6
    W1 --> B1
    W2 --> B1
    W3 --> B1
    W4 --> B1
    W5 --> B1
    W6 --> B1
    B1 --> B2
    R5 --> B3
    R5 --> B4
    AF -. orchestrates .-> G1
    AF -. orchestrates .-> T1
```

**Where transformations happen:** raw to clean (type casting, null handling with explicit flags, derived columns, enrichment joins), and clean to warehouse (SCD2 versioning with same-day-change collapsing, surrogate keys, bridge population). **Where quality checks are applied:** *twice*, from one config (`dq_config.yaml`). Gate 1 runs on the raw extract and blocks only on structural failures (missing key columns, duplicate keys, orphan keys) while profiling everything else; gate 2 runs on the cleaned data and blocks on everything the cleaning step is supposed to have fixed. A blocking failure stops the pipeline before any output is written. The same checks run in the standalone script, the Docker image and the Airflow DAG because there is only one implementation.
