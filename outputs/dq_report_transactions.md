# Data Quality Report — transactions (clean stage)
_Generated 2026-11-28T20:22:31_

**Checks run:** 11 | **Passed:** 8 | **Failed:** 3 | **Gate:** PASSED

| Check | Status | Blocking | Details |
|---|---|---|---|
| completeness | ✅ PASS | no | OK |
| uniqueness | ✅ PASS | no | transaction_id: 50000 unique / 50000 total |
| validity_numeric | ✅ PASS | no | amount: within [0, 10000000] |
| validity_date | ✅ PASS | no | transaction_date: 0 invalid, 0 future-dated |
| consistency | ✅ PASS | no | amount>=0: 0 violations |
| referential_integrity | ✅ PASS | no | project_id->projects.project_id: 0 orphaned; approved_by->employees.employee_id: 0 orphaned |
| allowed_values | ✅ PASS | no | payment_status: all values allowed; currency: all values allowed |
| distribution | ✅ PASS | no | vendor_id: 'VND031' is 4.2% of rows; approved_by: 'EMP0077' is 0.3% of rows |
| freshness | ⚠️ FAIL | no | max transaction_date=2026-08-04, age=116d (limit 30d) |
| outlier | ⚠️ FAIL | no | amount: 1593 values beyond 3.0 std dev |
| custom_rules | ⚠️ FAIL | no | paid_transactions_must_have_approver: 1827 violations |

**Completeness by column:** transaction_id=1.0, project_id=1.0, vendor_id=1.0, vendor_name=1.0, category=1.0, amount=0.9852, currency=1.0, transaction_date=1.0, approved_by=0.9511, payment_status=1.0, invoice_ref=1.0, notes=0.785, is_amount_missing=1.0, project_name=1.0, department=1.0, approver_name=0.9511, is_approved=1.0, amount_aed=0.9852, transaction_year_month=1.0
