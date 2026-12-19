# Architecture – Travel Ingestion Factory (DE-017)

## 1. Context

```mermaid
flowchart LR
  subgraph Sources["Inbound feeds (synthetic, derived from Databricks' approved Wanderbricks dataset)"]
    S1["bookings_*.csv<br/>CRM / ERP export"]
    S2["booking_updates_*.json<br/>partner event feed (NDJSON)"]
    S3["payments_*.parquet<br/>payment gateway settlement"]
    S4["property_ref_*.csv<br/>MDM reference extract"]
  end
  S1 & S2 & S3 & S4 --> L["UC Volume<br/>basheer_k.landing.inbox/&lt;source&gt;/"]
  M[("config/sources.yml · config/actions.yml<br/>contracts · rules · tolerances · SLAs · criticality · owners")] --> E
  L --> E["Generic engine (src/factory)<br/>metadata → SQL"]
  E -->|COPY INTO · idempotent per file| B["Bronze<br/>raw strings + _source_file · _business_date · _batch_id · _ingest_ts"]
  B -->|type · validate · dedupe · classify| ST["silver.stg_&lt;source&gt;<br/>one disposition per row"]
  ST -->|MERGE by key + sequence| SV["Silver current state"]
  ST -->|failed quarantine rules| Q["silver.quarantine<br/>reasons + raw payload"]
  ST --> LG["ops.record_ledger<br/>every row, every disposition"]
  SV -->|REPLACE WHERE touched dates<br/>dependency gate| G["Gold<br/>destination_daily_revenue · payment_reconciliation"]
  E --> O[("ops: pipeline_runs · step_runs · run_log · batch_metrics · dq_results · gold_publish_state")]
  O --> A["Anomaly scoring<br/>robust z (median/MAD) + IsolationForest"]
  A --> I["Incidents<br/>rules + risk score P1/P2/P3 + bounded evidence"]
  I --> AI["ai_query → Claude Sonnet 5.5<br/>validated, grounding-checked explanation"]
  I & G & O --> D["AI/BI dashboard"]
  I --> APP["Streamlit Databricks App<br/>evidence → dry run → named approval → audit"]
  APP -->|allow-listed actions only| E
  U["Business user"] -->|plain-English question| ASK["Ask the factory (iteration 2)<br/>app tab + dashboard Ask Genie"]
  ASK -->|on-behalf-of user, read-only| GS["Genie space<br/>from config/assistant.yml"]
  GS -->|generated SQL| O & G & Q
```

## 2. One run, step by step

```mermaid
sequenceDiagram
  participant J as Job / CLI
  participant R as FactoryRunner
  participant DB as Databricks SQL (warehouse or spark.sql)
  J->>R: run(mode, as_of, inject_transient?)
  R->>DB: lock check + pipeline_runs RUNNING
  R->>DB: sync metadata → ops.source_registry / dq_rule_registry
  loop every source in metadata order
    R->>DB: COPY INTO bronze (retry TRANSIENT only, max 3, backoff)
    R->>DB: DESCRIBE bronze → schema drift / missing contract columns
    R->>DB: CREATE stage (typed, rules, dispositions) → MERGE silver / quarantine / ledger
    R->>DB: batch_metrics + dq_results (row conservation) → commit batch
    R->>DB: freshness check vs SLA
  end
  R->>DB: Gold: affected dates (+ held dates) → dependency gate → REPLACE WHERE → reconcile Gold vs Silver
  R->>DB: anomaly scores → incidents (risk, evidence) → ai_query explanations
  R->>DB: run_log / step_runs flushed, pipeline_runs closed with status + summary
```

## 3. Layer responsibilities

| Layer | Responsibility | Key guarantees |
|---|---|---|
| Landing (UC Volume) | Controlled file exchange, one folder per source | Files are never modified; corrections arrive as new files |
| Bronze | Raw evidence: every delivered record as received (strings for CSV/JSON) + file lineage columns | Append-only; `COPY INTO` loads each file exactly once; `mergeSchema` keeps new source columns (drift is retained, not lost) |
| Stage | Typing (`try_cast`), metadata rules, contract-derived checks, duplicate/replay/late detection | Every Bronze row gets exactly one disposition |
| Silver | Validated current state per business key | `MERGE` guarded by the sequence column → late/out-of-order events never overwrite newer state; re-running is a no-op |
| Quarantine | Records failing quarantine rules, with rule ids and the raw payload | Append-only (`MERGE … WHEN NOT MATCHED`), status changes are audited |
| Gold | Business outputs | Rebuilt only for touched dates (`REPLACE WHERE`), dates without their reference extract are held (dependency gate) and released automatically |
| Ops | Run status, step attempts, structured log, DQ results, batch metrics, ledger, incidents, approvals | Everything needed to explain a run is queryable in Delta |

## 4. Error taxonomy and handling

| Class | Example | Automatic handling | Human handling |
|---|---|---|---|
| TRANSIENT | 503 from gateway, connection reset after commit, concurrent append | Retry with exponential backoff (max 3); safe because every write is idempotent | none unless retries are exhausted |
| SOURCE_DATA | invalid values, duplicate batch resend, late file (freshness) | Quarantine / suppress duplicates / flag lateness; never retried | Replay with an allow-listed correction, notify the owner |
| SCHEMA_DRIFT | partner feed v2 adds `channel`, `cancellation_reason` | Columns retained in Bronze; Silver contract unchanged | `APPROVE_SCHEMA_CHANGE` promotes them |
| DEPENDENCY | reference extract for a date has not landed | Gold dates held, last good version kept, auto-release when it lands | Re-run / escalate |
| UNKNOWN | unexpected error | Fail fast, run status PARTIAL / FAILED | Escalate |

## 5. Intelligence layer

* **Features per delivered file**: row count, quarantine rate, duplicate rate, late rate, average amount, schema-drift rate.
* **Robust z-score** per feature vs. the same source's history (median / MAD with a dispersion floor) → explainable
  ("quarantine_rate 7.0% vs usual 0%, z = 4.7"). Flag at |z| ≥ 3.5; score = 100 × min(1, max|z| / 10).
* **IsolationForest** on the robust-scaled vectors as a multivariate cross-check.
* **Evaluation**: 33 days × 4 sources with 5 planted, labelled anomalies → `docs/evidence/model_evaluation.md`.
* **Risk** = 100 × (0.45·A + 0.35·I + 0.20·C) where A = anomaly score (1.0 for deterministic failures), I = impact ÷
  the source's usual daily value, C = source criticality from metadata. P1 ≥ 70, P2 ≥ 40, else P3.
* **AI explanation**: `ai_query('system.ai.claude-sonnet-5-5', prompt)` with a bounded evidence JSON; output is parsed,
  validated (action allow-list, error-class enum), grounding-checked (cited numbers must appear in the evidence) and
  stored with model, confidence and grounding ratio. The model never generates executable SQL.

## 6. Ask the factory (iteration 2)

Business users ask in plain English ("how many pipeline runs failed?", "what is the value at risk by source?") from
the ops console or the dashboard. A **Databricks Genie space** generated from
[`config/assistant.yml`](../config/assistant.yml) answers from 10 governed tables with the **signed-in user's
permissions** (app user authorization scopes `sql` + `dashboards.genie`), read-only, and every answer shows its SQL.
Eight certified questions carry trusted SQL: they guide Genie, answer deterministically when Genie is unavailable, and
are the ground truth for the paraphrase benchmark (`python tif.py assistant-eval`, latest run 8 of 8). Full design,
guardrails and evaluation: [iteration-2-ask-the-factory.md](iteration-2-ask-the-factory.md).
