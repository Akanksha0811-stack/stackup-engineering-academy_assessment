# Data Quality Report — employees (clean stage)
_Generated 2026-12-05T15:54:09_

**Checks run:** 10 | **Passed:** 9 | **Failed:** 1 | **Gate:** PASSED

| Check | Status | Blocking | Details |
|---|---|---|---|
| completeness | ✅ PASS | no | OK |
| uniqueness | ✅ PASS | no | employee_id: 1000 unique / 1000 total |
| validity_numeric | ✅ PASS | no | salary: within [10000, 100000]; years_experience: within [0, 50] |
| validity_date | ✅ PASS | no | hire_date: 0 invalid, 0 future-dated |
| consistency | ✅ PASS | no | salary_matches_level (3 already flagged in salary_anomaly): 0 violations; years_experience>=0: 0 violations |
| referential_integrity | ✅ PASS | no | manager_id->employees.employee_id: 0 orphaned |
| allowed_values | ✅ PASS | no | level: all values allowed; status: all values allowed |
| distribution | ✅ PASS | no | manager_id: 'EMP0020' is 3.3% of rows |
| outlier | ⚠️ FAIL | no | salary: 17 values beyond 3.0 std dev |
| custom_rules | ✅ PASS | no | employee_is_not_own_manager: 0 violations |

**Completeness by column:** employee_id=1.0, full_name=1.0, email=1.0, department=1.0, role=1.0, level=1.0, hire_date=0.992, salary=1.0, manager_id=0.999, region=1.0, status=1.0, years_experience=0.995, email_was_missing=1.0, hire_date_was_invalid=1.0, years_experience_was_invalid=1.0, manager_id_was_invalid=1.0, salary_anomaly=1.0
