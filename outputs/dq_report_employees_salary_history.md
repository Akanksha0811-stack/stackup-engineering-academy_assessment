# Data Quality Report — employees_salary_history (clean stage)
_Generated 2026-12-05T18:48:05_

**Checks run:** 11 | **Passed:** 8 | **Failed:** 3 | **Gate:** PASSED

| Check | Status | Blocking | Details |
|---|---|---|---|
| completeness | ✅ PASS | no | OK |
| uniqueness | ✅ PASS | no | employee_id, effective_date, new_salary: 1826 unique / 1826 total |
| validity_numeric | ✅ PASS | no | previous_salary: within [1000, 100000]; new_salary: within [1000, 100000] |
| validity_date | ✅ PASS | no | effective_date: 0 invalid, 0 future-dated |
| consistency | ✅ PASS | no | previous_salary_continues_from_earlier_new_salary: 0 violations; new_salary>=0: 0 violations |
| referential_integrity | ✅ PASS | no | employee_id->employees.employee_id: 0 orphaned |
| allowed_values | ✅ PASS | no | change_type: all values allowed; new_level: all values allowed; previous_level: all values allowed |
| distribution | ✅ PASS | no | employee_id: 'EMP0026' is 0.3% of rows |
| outlier | ⚠️ FAIL | no | new_salary: 22 values beyond 3.0 std dev |
| duplicate_keys | ⚠️ FAIL | no | employee_id + effective_date: 2 rows share a key (e.g. EMP0084, EMP0084) |
| custom_rules | ⚠️ FAIL | no | hire_rows_have_no_previous_salary: 0 violations; non_hire_rows_have_previous_salary: 0 violations; junior_salary_implausibly_high: 2 violations |

**Completeness by column:** employee_id=1.0, previous_salary=0.6747, new_salary=1.0, previous_role=0.6747, new_role=1.0, previous_level=0.6747, new_level=1.0, effective_date=1.0, change_type=1.0, change_reason=1.0, is_same_day_change=1.0
