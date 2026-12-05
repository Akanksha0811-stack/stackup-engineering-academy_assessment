# DQ gate proof

_Generated 2026-12-05 19:51 by `04_infrastructure/dq_gate_demo.py`. Each row corrupts a copy of the source data and runs the real pipeline against it. **Expected: the pipeline stops (exit 2) at the stated stage and writes no clean data.**_

| Scenario | What was corrupted | Runner | Exit | Stopped at | Blocked by | Clean data written | Result |
|---|---|---|---|---|---|---|---|
| baseline_good_data | Untouched datasets | python | 0 | - | - | yes | PASS |
| duplicate_primary_key | projects.project_id duplicated | python | 2 | raw | projects.uniqueness, transactions.referential_integrity | none | PASS |
| orphan_foreign_key | a transaction references a project that does not exist | python | 2 | raw | transactions.referential_integrity | none | PASS |
| key_column_mostly_missing | 40% of transactions.amount missing (completeness 59% < 80% on a key column) | python | 2 | raw | transactions.completeness | none | PASS |
| negative_amount | a transaction amount of -50 (passes the raw gate, caught at the clean gate) | python | 2 | clean | transactions.consistency, transactions.validity_numeric | none | PASS |
| project_start_after_end | a project whose start_date is after its end_date | python | 2 | clean | projects.consistency, projects.validity_date | none | PASS |
| history_orphan_employee | salary history row for an employee that does not exist | python | 2 | raw | employees_salary_history.referential_integrity | none | PASS |
| history_broken_salary_chain | a salary change that does not start from the previous salary | python | 2 | clean | employees_salary_history.consistency | none | PASS |
| history_hire_row_with_previous_salary | a 'Hire' record that claims a previous salary | python | 2 | clean | employees_salary_history.consistency, employees_salary_history.custom_rules | none | PASS |
| duplicate_primary_key_in_docker | projects.project_id duplicated (inside the container) | docker | 2 | raw | projects.uniqueness, transactions.referential_integrity | none | PASS |

**Overall: ALL PASS** (10 of 10 scenarios behaved as expected).

Why two stages: the **raw** gate only blocks on structural problems (duplicate keys, orphan keys, a key column below 80% complete) so a bad extract never reaches the transform. Value problems (a negative amount, start after end) are legitimate things the cleaning step may fix, so they are checked on the **clean** data, where anything still wrong blocks the write.
