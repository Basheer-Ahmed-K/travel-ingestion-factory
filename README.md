# Travel Ingestion Factory – DE-017 Metadata-Driven Ingestion Factory (Travel)

> **We haven't built four ingestion pipelines. We've built one reusable, metadata-driven travel ingestion factory
> that can explain every record, detect abnormal batches, and recover through human-approved actions without
> losing data.**

Diggibyte AI Day hackathon · Databricks (Unity Catalog, serverless SQL warehouse, serverless Jobs, Databricks Apps,
AI/BI dashboards, Genie, `ai_query` with Claude Sonnet 5.5) · all data is synthetic (derived from Databricks' approved
`samples.wanderbricks` dataset).

> **Reviewing this repository?** [`EVALUATION.md`](EVALUATION.md) maps every judging criterion to the code, the
> evidence and a command that reproduces it, and lists the known limitations. [`llms.txt`](llms.txt) is a plain index
> of the repository for AI-assisted review.

| | |
|---|---|
| Engine | `src/factory` – metadata → SQL, executed on a SQL warehouse (CLI/app) or `spark.sql` (Databricks Job) |
| Metadata | [`config/sources.yml`](config/sources.yml) (sources, contracts, rules, tolerances, SLAs, criticality, owners) · [`config/actions.yml`](config/actions.yml) (allow-listed actions, corrections) |
| Gold logic | [`sql/gold/*.sql`](sql/gold) |
| Orchestration | [`databricks.yml`](databricks.yml) – serverless job `tif-factory-run` (`max_concurrent_runs: 1`) |
| Ops console | [`app/app.py`](app/app.py) – Streamlit Databricks App |
| Ask the factory (iteration 2) | Genie space generated from [`config/assistant.yml`](config/assistant.yml) by `python tif.py genie-sync`; app tab + dashboard "Ask Genie"; design in [`docs/iteration-2-ask-the-factory.md`](docs/iteration-2-ask-the-factory.md) |
| Dashboard | [`dashboards/tif_ops.lvdash.json`](dashboards/tif_ops.lvdash.json) – AI/BI dashboard (Genie space linked) |
| Data generator | [`data_gen/generate_feeds.py`](data_gen/generate_feeds.py) → `data/generated/` (deterministic, seed 42; regenerate in any workspace) · fault excerpts in [`data/samples`](data/samples) |
| Architecture | [`docs/architecture.md`](docs/architecture.md) |
| Demo video | 6 min 22 s narrated walkthrough incl. iteration 2 – [`Travel_Ingestion_Factory_demo.mp4`](https://github.com/Basheer-Ahmed-K/travel-ingestion-factory/releases/download/v1.1/Travel_Ingestion_Factory_demo.mp4) ([release v1.1](https://github.com/Basheer-Ahmed-K/travel-ingestion-factory/releases/tag/v1.1) also has the deck as PPTX and PDF; iteration 1 is [v1.0](https://github.com/Basheer-Ahmed-K/travel-ingestion-factory/releases/tag/v1.0)) |
| Demo script | [`docs/demo-script.md`](docs/demo-script.md) |
| Deck | [`deck/Travel_Ingestion_Factory_DE-017.pptx`](deck) – built from live run numbers by `python deck/build_deck.py`, real screenshots in [`deck/assets`](deck/assets) |
| Evidence | [`docs/evidence`](docs/evidence) – unit tests, model evaluation, run evidence, Genie answer accuracy |

**Design system** (deck, ops console and dashboard share it): ink `#0B1F33`, teal `#0F766E` (primary / good),
blue `#2B6CB0` (selection), coral `#D64545` / amber `#E08E2B` / yellow `#E3B341` (P1 / P2 / P3 and alerts), slate
neutrals, Inter type, no decorative imagery – every visual is a real screenshot or real data.

## 1. The problem, in one paragraph

A travel company receives bookings from its CRM/ERP, booking-status events from partner channels, payment
settlements from a gateway and reference data from MDM. Today each feed is a one-off pipeline, failures are found
manually, and nobody can say whether a problem is a transient glitch, bad source data or a missing dependency – or
whether the published numbers can be trusted. DE-017 asks for a **reusable, metadata-configured ingestion path** with
clear Bronze/Silver/Gold responsibilities, explicit quality rules, safe retries, no silent data loss, an
anomaly/risk score, an AI explanation grounded in evidence, a BI view and an app to approve corrective actions.

## 2. What we built

* **One generic engine, four feeds, three formats** – `bookings` (CSV, CRM/ERP), `booking_updates` (NDJSON partner
  event feed), `payments` (Parquet, gateway), `property_ref` (CSV, MDM reference). Onboarding a feed = a YAML block.
* **Bronze** – `COPY INTO` (idempotent per file) with `mergeSchema`; raw values kept as strings plus lineage columns
  `_source_file`, `_file_modified_at`, `_business_date`, `_batch_id`, `_ingest_ts`. Schema drift is retained, not lost.
* **Silver** – typed with `try_cast`; metadata rules + contract-derived checks (key/sequence not null, type
  conformance); every Bronze row gets **exactly one disposition**: `INSERTED`, `UPDATED`, `UNCHANGED`, `SUPERSEDED`
  (late / out-of-order), `DUPLICATE_IN_BATCH`, `DUPLICATE_REPLAY` (file resend) or `QUARANTINED`. `MERGE` is guarded by
  the sequence column, so an older event never overwrites newer state and re-runs are no-ops.
* **Row conservation (no silent data loss)** – per file: `bronze_rows = Σ dispositions`, recorded in
  `ops.batch_metrics` and `ops.dq_results`; the full per-record trail is in `ops.record_ledger`.
* **Checks** – schema (contract drift / missing columns / type conformance), completeness, validity, uniqueness (in-file
  and replay), freshness (SLA per source), reconciliation (row conservation, Gold vs Silver count and value), each with
  a metadata tolerance.
* **Gold** – `destination_daily_revenue` (rebuilt with `REPLACE WHERE` only for touched dates; late data restates its
  own dates) and `payment_reconciliation`. A **dependency gate** holds dates whose reference extract has not landed,
  keeps the last good version and releases them automatically when it arrives.
* **Error taxonomy + retries** – `TRANSIENT` (retried with backoff, safe because all writes are idempotent),
  `SOURCE_DATA`, `SCHEMA_DRIFT`, `DEPENDENCY`, `UNKNOWN`; every attempt is logged in `ops.step_runs`; structured JSON
  events in `ops.run_log`; run status in `ops.pipeline_runs`.
* **Data science** – per-file features (volume, quarantine / duplicate / late / drift rates, average amount) scored with
  an explainable **robust z-score** (median/MAD) and an **IsolationForest** cross-check, evaluated against 5 planted,
  labelled anomalies. A transparent **risk score** (anomaly × business impact × criticality) sets P1/P2/P3.
* **AI** – `ai_query('system.ai.claude-sonnet-5-5', …)` explains each incident from a bounded evidence JSON and
  recommends one allow-listed action. Output is validated, **grounding-checked** (every cited number must exist in the
  evidence) and stored with model, confidence and grounding ratio. The model never produces executable SQL.
* **Ops console (Databricks App)** – pipeline health and record accounting, incident queue, evidence, AI explanation,
  **dry run (safe test mode) → named approval → deterministic execution**, append-only audit trail, record tracer.
* **AI/BI dashboard** – pipeline health, data quality, anomalies & incidents, business impact.
* **Ask the factory (iteration 2)** – business users ask in plain English (*"how many pipeline runs failed?"*, *"what
  is the value at risk by source?"*). A **Databricks Genie** space over 10 governed tables answers with the signed-in
  user's permissions (on-behalf-of), read-only, and shows the SQL behind every answer. The space is generated from
  [`config/assistant.yml`](config/assistant.yml) – the same metadata-first principle as the factory – and its 8
  certified questions double as a no-AI fallback and as ground truth for an accuracy benchmark. The same space sits
  behind the dashboard's "Ask Genie" button.

## 3. Results (from the runs in the workspace)

| Evidence | Result |
|---|---|
| Unit tests | 31 passed – [`docs/evidence/unit_tests.txt`](docs/evidence/unit_tests.txt) |
| Anomaly model (132 history batches, 5 planted anomalies) | robust z: precision 1.0, recall 1.0, F1 1.0 · IsolationForest: precision 0.625, recall 1.0, F1 0.77 – [`docs/evidence/model_evaluation.md`](docs/evidence/model_evaluation.md) (re-run after a full reset gave identical results) |
| Backfill (33 days, 36,773 records, 132 files) | row conservation true for every file; Gold published for 33 dates |
| Day 1 – happy path (serverless Databricks Job) | 1,812 records, all files conserved; one **P3** (3 negative partner amounts, 0.4 %) explained by Claude |
| Day 2 – seven injected faults (serverless Databricks Job) | transient reset after `COPY INTO` → retried, 0 duplicates; 5 incidents: **P1** duplicate resend (382/382 suppressed, $205,536 not double-counted), **P1** late payments (30 h vs 26 h SLA), **P2** schema drift (939 rows, held for approval), **P2** Gold held for 2026-12-18 (missing reference extract), **P2** 24 bookings quarantined (6.1 %, robust z 4.1) – every AI explanation 100 % grounded, all actions allow-listed |
| Recovery (approve → replay → late files) | schema change promoted; 4 `CONFIRMD` bookings replayed and merged (20 stay quarantined); held date released; Gold = Silver to the cent |
| Ask the factory – Genie accuracy (8 certified questions, asked as paraphrases in fresh conversations) | latest run **8 of 8** answers match the certified SQL result, median 15.6 s; all runs kept (7/8, 6/8 under a stricter v1 checker – both misses were checker false negatives, reviewed by hand) – [`docs/evidence/assistant_evaluation.md`](docs/evidence/assistant_evaluation.md) |
| Full trace of every run | [`docs/evidence/run_evidence.md`](docs/evidence/run_evidence.md) (`python tif.py evidence`) |

## 4. Setup (≈10 minutes)

Prerequisites: Databricks CLI ≥ 0.250 with a profile for the workspace, Python 3.11+, a Unity Catalog catalog you can
write to, a serverless SQL warehouse, and access to a foundation model via `ai_query`.

```powershell
# 1. Python environment
uv venv .venv --python 3.12 ; .venv\Scripts\activate ; uv pip install -r requirements.txt
#    (or: python -m venv .venv && pip install -r requirements.txt)

# 2. Point the metadata at your workspace: config/sources.yml -> factory.catalog / warehouse_id / landing_root
$env:DATABRICKS_CONFIG_PROFILE = "hackathon"

# 3. Create schemas, landing volume, ops tables and sync the metadata registry
python tif.py setup

# 4. Generate the feed files from samples.wanderbricks (deterministic; writes data/generated/ and labels.json)
python data_gen/generate_feeds.py --profile hackathon

# 5. Deploy the serverless job and the ops console
databricks bundle deploy -t dev -p hackathon
.\scripts\deploy_app.ps1 -Profile hackathon      # or run locally: streamlit run app/app.py

# 6. Iteration 2 - create the Genie space from config/assistant.yml (writes space_id back) and benchmark it
python tif.py genie-sync
python tif.py assistant-eval
#    The app needs user authorization scopes "sql" and "dashboards.genie" (each user consents once)
```

## 5. Demo walkthrough (reproduces everything)

```powershell
# History: 33 days incl. 5 planted anomalies -> baseline for the anomaly model
python tif.py deliver --stage history
python tif.py run --mode backfill --as-of 2026-12-17T06:00:00 --no-ai
python tif.py evaluate                                   # precision / recall vs planted labels

# Day 1 - happy path (as a Databricks Job on serverless compute)
python tif.py deliver --stage day1
databricks bundle run tif_factory -t dev -p hackathon --params "mode=daily,as_of=2026-12-18T06:00:00"

# Day 2 - the bad day: invalid values, duplicate batch resend, schema drift (feed v2), late & out-of-order events,
#          missing reference extract (dependency), delayed payments file (freshness), transient 503 (retried)
python tif.py deliver --stage day2
databricks bundle run tif_factory -t dev -p hackathon --params "mode=daily,as_of=2026-12-19T06:00:00,inject_transient=booking_updates:after_copy"

# Review in the app: incidents -> evidence -> AI explanation -> dry run -> approve
#   e.g. APPROVE_SCHEMA_CHANGE (booking_updates) and REPLAY_QUARANTINE_WITH_FIX (STATUS_TYPO_CONFIRMD)

# Recovery: the withheld files land late; the factory releases held Gold dates and re-validates the replay batch
python tif.py deliver --stage day2_late
databricks bundle run tif_factory -t dev -p hackathon --params "mode=daily,as_of=2026-12-19T09:00:00"

# Trace any booking from landing file to Gold
python tif.py trace --booking-id <id>
python tif.py status

# Iteration 2 - ask in the app ("Ask the factory" tab) or on the dashboard ("Ask Genie"), e.g.
#   "How many pipeline runs failed?" · "How much money is at risk per source?" · "Which steps were retried, and why?"
```

## 6. Mapping to the DE-017 brief

| Requirement | Where |
|---|---|
| Metadata-driven, reusable ingestion | `config/sources.yml`, `src/factory/sqlgen.py` (no per-source code), registry tables `ops.source_registry`, `ops.dq_rule_registry` |
| ≥ 2 formats / feeds | CSV, NDJSON, Parquet – 4 feeds |
| Raw evidence retained | Bronze (raw strings + file lineage), landing files untouched, quarantine keeps raw payload |
| Bronze / Silver / Gold responsibilities | `docs/architecture.md` §3 |
| Incremental processing | `COPY INTO` file tracking + pending-batch commits (`ops.batch_commits`), Gold `REPLACE WHERE` for touched dates |
| Schema, completeness, uniqueness, freshness, reconciliation checks | `ops.dq_results` (dimension column), `engine._write_dq_results`, `engine.freshness_check`, Gold reconciliation |
| Normal records, late arrivals, duplicates, malformed values, evolving source | `data_gen/generate_feeds.py`, `data/samples/labels.json`, `data/samples/*_excerpt.*` |
| Safe retries, idempotency, avoid silent data loss | `errors.run_with_retry` (TRANSIENT only), sequence-guarded `MERGE`, row conservation, `--inject-transient booking_updates:after_copy` demo |
| Distinguish transient vs source-data vs dependency | `errors.classify_error`, `ops.step_runs.error_class`, incident `error_class` |
| Affected records / datasets | `ops.record_ledger`, `silver.quarantine`, `ops.batch_metrics`, `ops.gold_publish_state`, record tracer |
| Anomaly / risk score with explained inputs + evaluation | `src/factory/anomaly.py`, `ops.anomaly_scores.top_features`, `docs/evidence/model_evaluation.md`, `incidents.risk_score` |
| AI summary + next action grounded in run evidence | `src/factory/incidents.py` (`ai_query`, validation, grounding ratio), `ops.ai_calls` |
| Controlled approval / safe test mode for data-changing actions | `src/factory/actions.py`, `ops.action_audit`, app "dry run → approve" |
| BI view: health, quality, affected records, business impact | AI/BI dashboard |
| Structured logs, error handling, run status | `ops.run_log`, `ops.step_runs`, `ops.pipeline_runs` |
| Business self-service questions (iteration 2) | `config/assistant.yml`, `src/factory/assistant.py`, app tab "Ask the factory", dashboard `uiSettings.genieSpace`, `docs/evidence/assistant_evaluation.md` |

## 7. Responsible AI

* AI is used only where language helps (explaining an incident); detection is deterministic and statistical.
* The prompt contains a bounded evidence JSON (no free text from sources beyond values, no PII – data is synthetic),
  and instructs the model to treat evidence as data, cite figures and state causes as hypotheses.
* Output is validated (allow-listed action, error-class enum, confidence clamp) and grounding-checked; non-allow-listed
  actions are replaced by the deterministic recommendation and flagged.
* Nothing the model returns is executed. Data-changing actions require a dry run and a named approver; every event is
  appended to `ops.action_audit` with table versions for rollback.
* Cost control: one call per incident (max 8 per run), calls logged in `ops.ai_calls`.
* Ask the factory: Genie runs with the signed-in user's permissions and only reads; the app never executes
  model-generated SQL itself; every answer shows its SQL and says whether it came from Genie or a certified query;
  the chatbot cannot trigger corrective actions (those stay behind dry run + named approval).

## 8. Assumptions

* Files arrive in a UC Volume (controlled file exchange); the partner event stream is simulated as NDJSON micro-batches.
  The same metadata could drive Auto Loader / Lakeflow Declarative Pipelines in production.
* Daily business-date files; the run's `as_of` simulates the scheduler clock so freshness SLAs are reproducible.
* Booking amounts are USD; refunds are negative payments; reference extracts cover properties booked that day and Gold
  for a date is published only after that date's extract has landed.
* The anomaly baseline is 33 days of synthetic history with 5 planted anomalies; evaluation is a sanity check, not a
  production-grade validation.

## 9. Limitations and next steps

* Approved schema changes apply to batches processed after approval (Bronze keeps earlier values; a backfill action
  would re-process them).
* Single-writer design (`max_concurrent_runs: 1` + run lock); per-source parallelism via Jobs `for_each` is a next step.
* Alerting is in-app/dashboard; SQL Alerts / Slack notifications on P1 incidents would be added next.
* COPY INTO is ideal for this bounded batch-file workload; very high file volumes would move to Auto Loader.
* Ask the factory: Genie answers take ~15 s (certified answers are instant); the accuracy benchmark has 8 questions
  and our own paraphrases, so it is a sanity check, not a full evaluation. Next: Slack / Teams via the Genie
  Conversation API, the benchmark in CI on metadata changes, user feedback that promotes frequent questions to
  certified ones ([roadmap](docs/iteration-2-ask-the-factory.md#7-on-the-radar-next-iterations)).

## 10. Prior art that inspired us

Databricks Labs **SDP-META** (formerly DLT-META) for per-source onboarding metadata, **DQX** for named checks with
criticality and planted-anomaly evaluation, the Lakeflow **quarantine pattern**, Databricks **app-templates**
(Streamlit + SQL warehouse, append-only approval log) and the **Wanderbricks** sample dataset. Practitioner threads on
r/databricks (schema evolution, safe re-runs, expectation notifications) and LinkedIn (threshold-aware DQ gates) shaped
the reconciliation-first design. All code here is our own.
