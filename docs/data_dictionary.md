# Data Dictionary — Gold Layer Tables

All tables reside in the `portfolio_health.gold` schema.

---

## fact_patients

One row per patient admission — the central fact table for all healthcare BI reporting. Sourced from `silver.patients_clean`.

| Column | Type | Description |
|---|---|---|
| patient_name | STRING | Patient identifier (synthetic name) |
| age | INT | Patient age in years |
| gender | STRING | Male / Female |
| blood_type | STRING | A+ / A- / B+ / B- / O+ / O- / AB+ / AB- |
| medical_condition | STRING | Primary diagnosis: Cancer / Diabetes / Obesity / Hypertension / Arthritis / Asthma |
| admission_date | DATE | Date of admission |
| discharge_date | DATE | Date of discharge |
| los_days | INT | Length of stay (discharge - admission, days) |
| admission_year | INT | Year of admission |
| admission_month | INT | Month number (1–12) |
| doctor | STRING | Attending physician |
| hospital | STRING | Facility name |
| insurance_provider | STRING | Aetna / Blue Cross / Cigna / Medicare / UnitedHealthcare |
| billing_amount | DOUBLE | Total billing amount (USD) |
| room_number | INT | Room number |
| admission_type | STRING | Emergency / Elective / Urgent |
| medication | STRING | Primary medication: Aspirin / Ibuprofen / Lipitor / Paracetamol / Penicillin |
| test_results | STRING | Normal / Abnormal / Inconclusive |
| age_band | STRING | Under 20 / 20s / 30s / 40s / 50s / 60s / 70s+ |
| los_band | STRING | 1-3d / 4-7d / 8-14d / 15-21d / 22+d |
| billing_band | STRING | Low / Mid / High / Top (within medical condition) |
| billing_percentile | DOUBLE | Billing rank across all patients (0–100) |
| abnormal_result_flag | BOOLEAN | True = Abnormal test result |

---

## readmission_risk_scores

Per-patient readmission risk score (0–100) derived from 7 weighted clinical risk factors.

| Column | Type | Description |
|---|---|---|
| patient_name | STRING | Patient name |
| age | INT | Patient age |
| gender | STRING | Gender |
| medical_condition | STRING | Primary diagnosis |
| admission_type | STRING | Emergency / Elective / Urgent |
| insurance_provider | STRING | Insurance carrier |
| medication | STRING | Primary medication |
| los_days | INT | Length of stay in days |
| billing_amount | DOUBLE | Billing amount |
| readmission_risk_score | DOUBLE | Normalized score 0–100 (higher = more at risk) |
| raw_score | INT | Raw sum of factor points (max 113) |
| risk_band | STRING | Low / Medium / High / Critical |
| abnormal_result_flag | BOOLEAN | Actual outcome — used for model validation |
| score_long_stay | INT | 30 pts if LOS > 21 days |
| score_abnormal | INT | 25 pts if test_results = 'Abnormal' |
| score_emergency | INT | 20 pts if admission_type = 'Emergency' |
| score_high_billing | INT | 15 pts if billing_band = 'Top' |
| score_senior | INT | 10 pts if age >= 65 |
| score_mid_stay | INT | 8 pts if LOS 15–21 days |
| score_inconclusive | INT | 5 pts if test_results = 'Inconclusive' |

**Risk band validation (actual abnormal test result rates):**
| Band | Score Range | Abnormal Rate |
|------|-------------|---------------|
| Low | 0–24 | 0.0% |
| Medium | 25–49 | 15.2% |
| High | 50–74 | 56.8% |
| Critical | 75–100 | 100.0% |

---

## agg_kpi_summary

Single-row KPI summary for HTML report header cards.

| Column | Type | Description |
|---|---|---|
| total_admissions | LONG | 55,500 |
| avg_billing_amount | DOUBLE | $25,539 |
| total_billing | DOUBLE | $1.42B |
| avg_los_days | DOUBLE | 15.5 days |
| abnormal_result_rate | DOUBLE | 33.6% |
| conditions | LONG | 6 |
| insurance_providers | LONG | 5 |
| hospitals | LONG | ~50 |
| medications | LONG | 5 |

---

## agg_by_condition

Billing & LOS by medical condition.

| Column | Type | Description |
|---|---|---|
| medical_condition | STRING | Primary diagnosis |
| admissions | LONG | Total admissions |
| avg_billing | DOUBLE | Average billing amount |
| min_billing | DOUBLE | Minimum billing |
| max_billing | DOUBLE | Maximum billing |
| avg_los | DOUBLE | Average length of stay (days) |
| abnormal_rate | DOUBLE | % abnormal test results |

---

## agg_by_los_band

Admission volumes by Length of Stay band.

| Column | Type | Description |
|---|---|---|
| los_band | STRING | 1-3d / 4-7d / 8-14d / 15-21d / 22+d |
| sort_order | INT | 1–5 for ordered display |
| admissions | LONG | Total admissions in band |
| avg_billing | DOUBLE | Avg billing in band |
| avg_los | DOUBLE | Avg LOS in days |
| abnormal_rate | DOUBLE | % abnormal results |

---

## agg_by_insurance

Billing by insurance provider.

| Column | Type | Description |
|---|---|---|
| insurance_provider | STRING | Insurance carrier |
| admissions | LONG | Total admissions |
| avg_billing | DOUBLE | Average billing |
| total_billing | DOUBLE | Total billing amount |
| avg_los | DOUBLE | Average LOS |
| abnormal_rate | DOUBLE | % abnormal results |

---

## agg_by_admission_type

Emergency / Elective / Urgent breakdown.

| Column | Type | Description |
|---|---|---|
| admission_type | STRING | Emergency / Elective / Urgent |
| admissions | LONG | Total admissions |
| avg_billing | DOUBLE | Average billing |
| avg_los | DOUBLE | Average LOS |
| abnormal_rate | DOUBLE | % abnormal results |

---

## agg_by_medication

Top medications and outcomes.

| Column | Type | Description |
|---|---|---|
| medication | STRING | Medication name |
| prescriptions | LONG | Total prescriptions |
| avg_billing | DOUBLE | Average billing |
| avg_los | DOUBLE | Average LOS |
| abnormal_rate | DOUBLE | % abnormal results |

---

## agg_by_age_band

Patient distribution by age group.

| Column | Type | Description |
|---|---|---|
| age_band | STRING | Under 20 / 20s / 30s / 40s / 50s / 60s / 70s+ |
| sort_order | INT | 1–7 for ordered display |
| admissions | LONG | Total admissions |
| avg_age | DOUBLE | Average age |
| avg_billing | DOUBLE | Average billing |
| avg_los | DOUBLE | Average LOS |
| abnormal_rate | DOUBLE | % abnormal results |

---

## agg_billing_benchmarks

Billing statistics per medical condition for benchmarking.

| Column | Type | Description |
|---|---|---|
| medical_condition | STRING | Primary diagnosis |
| admissions | LONG | Total admissions |
| min_billing | DOUBLE | Minimum billing |
| avg_billing | DOUBLE | Average billing |
| median_billing | DOUBLE | Median billing |
| max_billing | DOUBLE | Maximum billing |

---

## agg_risk_by_condition

Risk band distribution per medical condition.

| Column | Type | Description |
|---|---|---|
| medical_condition | STRING | Primary diagnosis |
| risk_band | STRING | Low / Medium / High / Critical |
| patients | LONG | Patients in that band |
| avg_score | DOUBLE | Avg readmission risk score |
| abnormal_rate | DOUBLE | % abnormal test results |

---

## xtab_condition_risk

Cross-tab: medical condition × risk band (for HTML report filtering).

| Column | Type | Description |
|---|---|---|
| medical_condition | STRING | Primary diagnosis |
| risk_band | STRING | Risk band |
| patients | LONG | Patient count |
| avg_score | DOUBLE | Avg risk score |
| avg_billing | DOUBLE | Avg billing |

---

## xtab_insurance_los

Cross-tab: insurance provider × LOS band.

| Column | Type | Description |
|---|---|---|
| insurance_provider | STRING | Insurance carrier |
| los_band | STRING | LOS band |
| admissions | LONG | Admission count |
| avg_billing | DOUBLE | Avg billing |
| avg_los | DOUBLE | Avg LOS |

---

## xtab_admtype_condition

Cross-tab: admission type × medical condition.

| Column | Type | Description |
|---|---|---|
| admission_type | STRING | Emergency / Elective / Urgent |
| medical_condition | STRING | Primary diagnosis |
| admissions | LONG | Admission count |
| avg_billing | DOUBLE | Avg billing |
| avg_los | DOUBLE | Avg LOS |
| abnormal_rate | DOUBLE | % abnormal results |
