# Ask the factory: Genie answer accuracy (2026-12-19 09:12 UTC)

Genie space `01f1fb8988d9185c9c4fd554c27438ab`. Each question below is a **paraphrase** of a certified question (the exact wording is not used), asked in a fresh conversation. Genie's result table is checked against the result of the certified SQL in `config/assistant.yml`: PASS means every certified value in the checked columns appears in Genie's result.

**Result: 8 of 8 answers match the certified result.**

| # | Question asked | Certified question | Result | Check | Latency (s) |
|---|---|---|---|---|---|
| 1 | Did any pipeline runs fail, and how many? | How many pipeline runs failed? | PASS | all checked values present | 10.2 |
| 2 | Were any steps retried? Show the step, the source and the error class. | Which steps were retried, and why? | PASS | all checked values present | 28.3 |
| 3 | Count the incidents that are still open, split by priority. | How many open incidents are there by priority? | PASS | all checked values present | 14.4 |
| 4 | Which feed has the highest number of quarantined rows? | Which source has the most quarantined records? | PASS | all checked values present | 14.9 |
| 5 | How much money is at risk per source, counting quarantined and duplicate amounts? | What is the value at risk by source? | PASS | all checked values present | 15.6 |
| 6 | Top 5 destinations by gross booking value | Which five destinations bring the most booking value? | PASS | all checked values present | 16.4 |
| 7 | Break down bookings by payment reconciliation status. | How many bookings are in each payment reconciliation status? | PASS | all checked values present | 14.4 |
| 8 | Is publishing blocked for any business date right now? | Are any Gold dates held back from publishing? | PASS | certified result is empty; Genie also found nothing | 64.5 |

## How the check works

- Values are compared after normalisation: numbers rounded to 2 decimals, text lower-cased.
- Only the `check_columns` of the first `check_rows` certified rows are required; null certified values carry no information and are not required.
- When the certified result is empty, Genie passes with no rows, or with an aggregate whose numeric cells are all zero (for example `count = 0`).
- Genie is non-deterministic, so every run is kept in `assistant_evaluation_runs.jsonl` with the raw Genie and certified rows; the table below lists all runs, including those scored by an earlier, stricter checker.

## Run history

| Run (UTC) | Passed | Not passed (reason) |
|---|---|---|
| 2026-12-19 08:56 UTC | 7 of 8 | held_dates (v1 checker: certified result is empty; Genie returned count = 0, list = []) |
| 2026-12-19 09:04 UTC | 6 of 8 | retries (v1 checker: missing ['<null>']; Genie returned bronze_ingest / booking_updates / TRANSIENT); held_dates (v1 checker: certified result is empty; Genie returned 'NO', count = 0) |
| 2026-12-19 09:12 UTC | 8 of 8 | - |

## Genie answers and generated SQL

### 1. Did any pipeline runs fail, and how many?

- Result: **PASS** (all checked values present)
- Genie answer: **No** pipeline runs failed. There were **4** pipeline runs in total, and **0** pipeline runs had a failed status based on `status` values of `FAILED` or `PARTIAL`.

```sql
SELECT count(*) AS `runs_total`,
       count_if(`status` IN ('FAILED', 'PARTIAL')) AS `runs_failed`
FROM `basheer_k`.`ops`.`pipeline_runs`
```

### 2. Were any steps retried? Show the step, the source and the error class.

- Result: **PASS** (all checked values present)
- Genie answer: **1 step** was retried: **bronze_ingest** for **booking_updates**, with error class **TRANSIENT** on attempt 1, and it then **succeeded after retry** on attempt 2. Across the **2 rows** returned, both entries are for the same step and source, showing the retry recovered successfully.

```sql
SELECT run_id, step_id, source_id, attempt, status, error_class, error_message
FROM basheer_k.ops.step_runs
WHERE status IN ('RETRYING', 'SUCCEEDED_AFTER_RETRY', 'FAILED')
ORDER BY started_at
```

### 3. Count the incidents that are still open, split by priority.

- Result: **PASS** (all checked values present)
- Genie answer: **5 open incidents** are shown across 3 priorities: **P1: 2** open incidents, **P2: 1**, and **P3: 2**. By impact, **P1** is highest at **USD 295,577.95**, followed by **P2** at **USD 199,307.83** and **P3** at **USD 685.84**.

```sql
SELECT `priority`, COUNT(*) AS `open_incidents`, ROUND(SUM(`impact_amount`), 2) AS `impact_usd`
FROM `basheer_k`.`ops`.`incidents`
WHERE `status` = 'OPEN'
  AND `priority` IS NOT NULL
GROUP BY `priority`
ORDER BY `priority`
```

### 4. Which feed has the highest number of quarantined rows?

- Result: **PASS** (all checked values present)
- Genie answer: **66 quarantined rows** is the highest count, and the feed is **booking_updates**. In the visible result, **booking_updates** is the top feed for quarantined rows.

```sql
WITH `quarantine_counts` AS (
  SELECT
    `source_id`,
    COUNT(*) AS `quarantined_rows`
  FROM `basheer_k`.`silver`.`quarantine`
  WHERE `source_id` IS NOT NULL
  GROUP BY `source_id`
), `ranked_sources` AS (
  SELECT
    `source_id`,
    `quarantined_rows`,
    RANK() OVER (ORDER BY `quarantined_rows` DESC) AS `rnk`
  FROM `quarantine_counts`
)
SELECT
  `source_id`,
  `quarantined_rows`
FROM `ranked_sources`
WHERE `rnk` = 1
ORDER BY `source_id`
```

### 5. How much money is at risk per source, counting quarantined and duplicate amounts?

- Result: **PASS** (all checked values present)
- Genie answer: **USD 268,482.75** is at risk for **bookings**, **USD 33,759.17** for **booking_updates**, **USD 3,166.25** for **payments**, and **USD 0.00** for **property_ref**. **Bookings** has by far the highest value at risk, while **property_ref** has **no** money at risk in the data shown.

```sql
SELECT `source_id`, ROUND(SUM(COALESCE(`quarantined_amount`, 0) + COALESCE(`duplicate_amount`, 0)), 2) AS `value_at_risk_usd`
FROM `basheer_k`.`ops`.`batch_metrics`
WHERE `source_id` IS NOT NULL
  AND (`source_file` IS NULL OR `source_file` NOT ILIKE 'replay://%')
GROUP BY `source_id`
ORDER BY `value_at_risk_usd` DESC
```

### 6. Top 5 destinations by gross booking value

- Result: **PASS** (all checked values present)
- Genie answer: 5 destinations are in the top group by gross booking value. Some of the top values are: - **Phuket, Thailand** — **USD 672,699.35** from **1,210** bookings - **Gold Coast, Australia** — **USD 630,508.43** from **1,148** bookings - **Mallorca, Spain** — **USD 548,857.41** from **1,009** bookings - **Paris, France** — **USD 482,618.09** from **877** bookings - **Abu Dhabi, United Arab Emirates** — **USD 380,173.32** from **701** bookings  Across these 5 destinations, higher booking counts align with higher gross booking value.  Would you like to see the top 5 destinations by net booking value in

```sql
WITH destination_totals AS (
  SELECT
    `destination`,
    `country`,
    SUM(`bookings`) AS `bookings`,
    ROUND(SUM(`gross_booking_value`), 2) AS `gross_booking_value_usd`
  FROM `basheer_k`.`gold`.`destination_daily_revenue`
  WHERE `destination` IS NOT NULL
    AND `gross_booking_value` IS NOT NULL
  GROUP BY `destination`, `country`
), ranked_destinations AS (
  SELECT
    `destination`,
    `country`,
    `bookings`,
    `gross_booking_value_usd`,
    RANK() OVER (ORDER BY `gross_booking_value_usd` DESC) AS `rnk`
  FROM destination_totals
)
SELECT
  `destination`,
  `country`,
  `bookings`,
  `gross_booking_value_usd`
FROM ranked_destinations
WHERE `rnk` <= 5
ORDER BY `gross_booking_value_usd` DESC, `destination` ASC, `country` ASC
```

### 7. Break down bookings by payment reconciliation status.

- Result: **PASS** (all checked values present)
- Genie answer: There are **5** payment reconciliation statuses in the data, led by **MATCHED** with **5,110 bookings** worth **USD 2,807,253.33**.  Some of the status breakdowns are: - **MATCHED** — **5,110 bookings**, **USD 2,807,253.33** - **CANCELLED** — **4,742 bookings**, **USD 2,611,471.71** - **NO_PAYMENT** — **970 bookings**, **USD 538,302.36** - **OVERPAID** — **575 bookings**, **USD 313,693.59** - **UNDERPAID** — **186 bookings**, **USD 102,677.73**  Across these 5 statuses, **MATCHED** and **CANCELLED** account for the vast majority of bookings and booking value.

```sql
SELECT `recon_status`, COUNT(*) AS `bookings`, ROUND(SUM(`booking_value`), 2) AS `booking_value_usd`
FROM `basheer_k`.`gold`.`payment_reconciliation`
WHERE `recon_status` IS NOT NULL
GROUP BY `recon_status`
ORDER BY `bookings` DESC
```

### 8. Is publishing blocked for any business date right now?

- Result: **PASS** (certified result is empty; Genie also found nothing)
- Genie answer: **No** — there are **0** business dates currently marked as **BLOCKED** for publishing in the latest available publish state records. Based on the current state, there are **no held-back Gold publish dates right now**.

```sql
WITH latest_state AS (
  SELECT model_id, business_date, status, reason, run_id, updated_at,
         ROW_NUMBER() OVER (PARTITION BY model_id, business_date ORDER BY updated_at DESC NULLS LAST) AS rn
  FROM basheer_k.ops.gold_publish_state
)
SELECT model_id, business_date, status, reason, run_id, updated_at
FROM latest_state
WHERE rn = 1 AND upper(trim(status)) = 'BLOCKED'
ORDER BY business_date
```

