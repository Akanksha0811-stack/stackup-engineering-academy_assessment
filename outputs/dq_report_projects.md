# Data Quality Report — projects (clean stage)
_Generated 2026-12-05T19:19:34_

**Checks run:** 9 | **Passed:** 8 | **Failed:** 1 | **Gate:** PASSED

| Check | Status | Blocking | Details |
|---|---|---|---|
| completeness | ✅ PASS | no | OK |
| uniqueness | ✅ PASS | no | project_id: 500 unique / 500 total |
| validity_numeric | ✅ PASS | no | budget: within [0, 10000000]; actual_cost: within [0, 10000000] |
| validity_date | ✅ PASS | no | start_date: 0 invalid, 0 future-dated; end_date: 0 invalid, 0 future-dated |
| consistency | ✅ PASS | no | start_date<=end_date: 0 violations; budget>=0: 0 violations; actual_cost>=0: 0 violations |
| referential_integrity | ✅ PASS | no | project_manager_id->employees.employee_id: 0 orphaned |
| allowed_values | ✅ PASS | no | status: all values allowed; priority: all values allowed |
| distribution | ✅ PASS | no | project_manager_id: 'EMP0273' is 1.0% of rows |
| outlier | ⚠️ FAIL | no | actual_cost: 11 values beyond 3.0 std dev |

**Completeness by column:** project_id=1.0, project_name=1.0, department=1.0, status=1.0, start_date=0.87, end_date=0.428, budget=1.0, actual_cost=1.0, project_manager_id=1.0, priority=1.0, region=1.0, budget_variance=0.88, is_over_budget=1.0, duration_days=0.428, budget_was_missing=1.0, actual_cost_was_missing=1.0, status_category=1.0, budget_utilisation_pct=0.88, risk_level=1.0
