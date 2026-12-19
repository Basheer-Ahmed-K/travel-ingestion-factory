# Anomaly model evaluation (2026-12-19 07:00 UTC)

History batches: 132 (files up to 2026-12-16); planted anomalies: 5

| Method | TP | FP | FN | TN | Precision | Recall | F1 |
|---|---|---|---|---|---|---|---|
| robust_z | 5 | 0 | 0 | 127 | 1.0 | 1.0 | 1.0 |
| isolation_forest | 5 | 3 | 0 | 124 | 0.625 | 1.0 | 0.769 |

## Flagged or labelled batches

| Source | File | Planted? | max robust z | score | robust flag | IForest flag | Top feature |
|---|---|---|---|---|---|---|---|
| payments | payments_2026-12-03.parquet | yes | 1354.942 | 100.0 | True | True | avg_amount = 48405.388398 (median 477.173724) |
| booking_updates | booking_updates_2026-12-12.json | yes | 23.483 | 100.0 | True | True | late_rate = 0.348162 (median 0.0) |
| booking_updates | booking_updates_2026-11-27.json | yes | 19.973 | 100.0 | True | True | quarantine_rate = 0.296117 (median 0.0) |
| bookings | bookings_2026-12-09.csv | yes | 13.49 | 100.0 | True | True | duplicate_rate = 0.2 (median 0.0) |
| bookings | bookings_2026-11-20.csv | yes | 8.803 | 88.0 | True | True | rows_total = 82.0 (median 336.5) |
| property_ref | property_ref_2026-11-24.csv | no | 2.375 | 23.8 | False | True | rows_total = 364.0 (median 309.5) |
| property_ref | property_ref_2026-11-28.csv | no | 1.562 | 15.6 | False | True | rows_total = 275.0 (median 311.0) |
| payments | payments_2026-11-29.parquet | no | 0.435 | 4.3 | False | True | avg_amount = 492.561467 (median 477.173724) |
