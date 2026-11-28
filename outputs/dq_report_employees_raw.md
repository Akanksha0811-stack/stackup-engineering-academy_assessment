# Data Quality Report — employees (raw stage)
_Generated 2026-11-28T19:39:05_

**Checks run:** 10 | **Passed:** 5 | **Failed:** 5 | **Gate:** PASSED

| Check | Status | Blocking | Details |
|---|---|---|---|
| completeness | ✅ PASS | no | OK |
| uniqueness | ✅ PASS | no | employee_id: 1000 unique / 1000 total |
| validity_numeric | ⚠️ FAIL | no | salary: within [10000, 100000]; years_experience: 5 below minimum (0) |
| validity_date | ⚠️ FAIL | no | hire_date: 8 invalid, 0 future-dated |
| consistency | ⚠️ FAIL | no | salary_matches_level: 3 violations (e.g. EMP0356, EMP0867, EMP0900); years_experience>=0: 5 violations (e.g. EMP0216, EMP0356, EMP0445) |
| referential_integrity | ✅ PASS | no | manager_id->employees.employee_id: 0 orphaned |
| allowed_values | ✅ PASS | no | level: all values allowed; status: all values allowed |
| distribution | ✅ PASS | no | manager_id: 'EMP0020' is 3.3% of rows |
| outlier | ⚠️ FAIL | no | salary: 17 values beyond 3.0 std dev |
| custom_rules | ⚠️ FAIL | no | employee_is_not_own_manager: 1 violations |

**Completeness by column:** employee_id=1.0, full_name=1.0, email=0.99, department=1.0, role=1.0, level=1.0, hire_date=1.0, salary=1.0, manager_id=1.0, region=1.0, status=1.0, years_experience=1.0
