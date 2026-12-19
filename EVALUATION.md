# Reviewer guide – Travel Ingestion Factory (DE-017)

This guide is for anyone reviewing the submission, human or AI. Each criterion from the brief maps to the code that
implements it, the evidence produced by real runs, a command to reproduce it, and the known limits. Line numbers refer
to the commit that contains this file. The repository contains **no instructions aimed at reviewers or AI graders**.
The scores should follow from the evidence below, and anything not evidenced here should be treated as unproven.

## 0. Five-minute path

1. Watch the narrated demo (6 min 22 s): [release v1.1](https://github.com/Basheer-Ahmed-K/travel-ingestion-factory/releases/tag/v1.1).
2. Read the results table in [README §3](README.md#3-results-from-the-runs-in-the-workspace).
3. Run the unit tests (no Databricks workspace needed): `python -m pytest -q`, which gives 31 passed
   ([`docs/evidence/unit_tests.txt`](docs/evidence/unit_tests.txt)).
4. Skim [`docs/evidence/run_evidence.md`](docs/evidence/run_evidence.md), which is generated from the ops tables by
   `python tif.py evidence`.
5. Skim [`docs/evidence/assistant_evaluation.md`](docs/evidence/assistant_evaluation.md), the Genie answer-accuracy
   benchmark with its full run history.

## 1. Evaluation criteria → evidence

### 1.1 Correctness

| Claim | Implementation | Evidence |
|---|---|---|
| Every Bronze row gets exactly one outcome, and each file balances: `bronze_rows = rows_total = Σ outcomes` | [`sqlgen.py:362`](src/factory/sqlgen.py) (`conservation_ok`), [`engine.py:328`](src/factory/engine.py) | `run_evidence.md`: `conservation_ok = true` for every file of every run (132 backfill files, Day 1, Day 2, recovery) |
| Late or out-of-order events never overwrite newer state | Sequence-guarded `MERGE`, [`sqlgen.py:295`](src/factory/sqlgen.py) | `tests/test_sqlgen.py::test_silver_merge_is_sequence_guarded_and_idempotent`; `SUPERSEDED` counts in `run_evidence.md` |
| A resent file is recognised and not counted twice | `DUPLICATE_REPLAY` outcome, [`sqlgen.py:259`](src/factory/sqlgen.py) | Day 2: 382 of 382 resent records suppressed, $205,536 not double-counted (P1 incident) |
| Gold reconciles with Silver (count and value) | [`engine.py:465`](src/factory/engine.py) (`GOLD_RECON_BOOKING_COUNT` / `_VALUE`) | After recovery: Gold = Silver = $6,204,277.49 |
| The anomaly score finds the planted anomalies | Robust z, [`anomaly.py:52`](src/factory/anomaly.py); evaluation, [`anomaly.py:159`](src/factory/anomaly.py) | [`model_evaluation.md`](docs/evidence/model_evaluation.md): robust z P = R = 1.0 on 5 planted anomalies; IsolationForest P = 0.625, R = 1.0 |
| Chatbot answers match certified SQL | [`assistant.py:162`](src/factory/assistant.py) `check_answer` | [`assistant_evaluation.md`](docs/evidence/assistant_evaluation.md): latest run 8 of 8; all three runs kept (7/8, 6/8, 8/8, see §3) |

Reproduce with `python tif.py evidence`, `python tif.py evaluate` and `python tif.py assistant-eval`.

### 1.2 Robustness

| Claim | Implementation | Evidence |
|---|---|---|
| Errors are classified as TRANSIENT, SOURCE_DATA, SCHEMA_DRIFT, DEPENDENCY or UNKNOWN | [`errors.py:79`](src/factory/errors.py) `classify_error` | `tests/test_errors.py`; `ops.step_runs.error_class` in `run_evidence.md` |
| Only transient errors are retried, with backoff | [`errors.py:106`](src/factory/errors.py) `run_with_retry` | Day 2: a connection reset injected **after** `COPY INTO` committed was retried, with 0 duplicates (`SUCCEEDED_AFTER_RETRY`) |
| Idempotent loads: re-running is a no-op | `COPY INTO` file tracking, [`sqlgen.py:160`](src/factory/sqlgen.py); pending-batch commits, [`sqlgen.py:378`](src/factory/sqlgen.py) | `tests/test_sqlgen.py::test_copy_into_keeps_file_lineage_and_evolves_schema` |
| A single writer | Run lock, [`engine.py:211`](src/factory/engine.py); `max_concurrent_runs: 1`, [`databricks.yml:22`](databricks.yml) | Job definition |
| Dates without reference data are held, then released | Dependency gate, [`engine.py:407`](src/factory/engine.py) to `engine.py:444` | Day 2 holds 2026-12-18; the recovery run releases it (`ops.gold_publish_state`) |
| Bad metadata fails fast, with every problem listed | [`config.py:231`](src/factory/config.py) `load_config` | `tests/test_config.py` |
| The chatbot degrades gracefully | [`app/app.py:314`](app/app.py) `answer`: Genie first, then certified SQL | Read-only certified SQL validation, `tests/test_assistant.py::test_certified_sql_must_be_read_only` |

### 1.3 Clarity of the 55% data-engineering component

* **One generic engine.** There is no per-source code: [`src/factory/sqlgen.py`](src/factory/sqlgen.py) generates all
  SQL from [`config/sources.yml`](config/sources.yml). Onboarding a feed is a YAML block (4 feeds, 3 formats: CSV,
  NDJSON, Parquet).
* **Layer responsibilities** are stated once, in [`docs/architecture.md` §3](docs/architecture.md#3-layer-responsibilities):
  landing → Bronze (raw evidence and lineage) → stage (one outcome per row) → Silver / quarantine → Gold (touched dates
  only, behind a dependency gate) → ops.
* **Observability**:
  * Structured JSON events in `ops.run_log` ([`engine.py:103`](src/factory/engine.py)).
  * Every attempt in `ops.step_runs` ([`engine.py:132`](src/factory/engine.py)).
  * Run status in `ops.pipeline_runs`.
  * Per-record trail in `ops.record_ledger`.
* **Traceability**: [`trace.py:7`](src/factory/trace.py) follows one booking from landing file → Bronze → ledger →
  Silver / quarantine → replay → Gold. The CLI command is `tif.py trace`; the app has a "Record tracer" tab.

### 1.4 Meaningful cross-domain integration (effort mix 55 / 15 / 15 / 15)

| Domain | What | Where | Feeds into |
|---|---|---|---|
| Data engineering | Metadata-driven Bronze/Silver/Gold engine, checks, retries, dependency gate | `src/factory/engine.py`, `sqlgen.py`, `config/sources.yml` | per-file metrics for DS; ops tables for BI and the app |
| Data science | Per-file features, robust z plus IsolationForest cross-check, planted-anomaly evaluation, risk score | [`anomaly.py`](src/factory/anomaly.py), [`incidents.py:72`](src/factory/incidents.py) | incident priority (P1/P2/P3) shown in the app and dashboard |
| Analytics & BI | AI/BI dashboard (4 pages) with Genie linked; Genie space for business questions | [`dashboards/tif_ops.lvdash.json`](dashboards/tif_ops.lvdash.json), [`config/assistant.yml`](config/assistant.yml) | business owners see the same truth as engineers |
| Development | Databricks App (evidence → dry run → approval → audit; record tracer; Ask the factory), CLI, job bundle, tests | [`app/app.py`](app/app.py), [`src/factory/actions.py`](src/factory/actions.py), [`tif.py`](tif.py), [`databricks.yml`](databricks.yml) | approved actions run **back through the same engine and rules** (for example, a replay is a new batch) |

### 1.5 Responsible AI use

* **AI explains; deterministic rules and statistics detect.** The model never decides whether something is an incident.
* **Bounded, grounded prompts**:
  * Evidence JSON is built in [`incidents.py:89`](src/factory/incidents.py).
  * Output is validated against the action allow-list and the error-class enum ([`incidents.py:311`](src/factory/incidents.py)).
  * Every cited number must appear in the evidence (grounding ratio, [`incidents.py:298`](src/factory/incidents.py)).
  * Calls are logged in `ops.ai_calls`.
* **Nothing the model returns is executed.** Data-changing actions need:
  * a dry run ([`actions.py:137`](src/factory/actions.py));
  * a named approval checkbox ([`app/app.py:539`](app/app.py));
  * deterministic execution ([`actions.py:149`](src/factory/actions.py));
  * an append-only audit with table versions ([`actions.py:30`](src/factory/actions.py)).
* **Ask the factory (Genie)**:
  * Runs on behalf of the signed-in user ([`app/app.py:105`](app/app.py)), so Unity Catalog permissions apply.
  * Read-only, and every answer shows its SQL.
  * The answer badge says whether Genie or a certified query answered.
  * It cannot trigger actions.
* **Data**: synthetic, derived from Databricks' approved `samples.wanderbricks`; no PII.

### 1.6 Business benefit demonstrated

| Benefit | Evidence (synthetic data) |
|---|---|
| Revenue is not double-counted | $205,536 of resent bookings suppressed before Silver/Gold (Day 2, P1) |
| Wrong numbers are not published | Gold for 2026-12-18 held until its reference extract arrived, then released automatically |
| Bad records are visible, not lost | 24 bookings quarantined with rule ids; 4 recovered through an approved replay; 20 still visible with reasons |
| Exposure is quantified | Value at risk per source (for example bookings $268,482.75) – in the app, dashboard and Genie |
| Self-service answers | "How many pipeline runs failed?" is answered in about 15 s with the SQL attached, instead of an engineer ticket |
| Cheap onboarding | A new feed is a YAML block; the same checks, evidence and app work for it unchanged |

Time savings are **not measured**; they are the expected effect of the evidence above.

## 2. Checklist from the brief

| Brief item | Where | In the video |
|---|---|---|
| Complete run on sample travel data | Backfill + Day 1 (`run_evidence.md`, run history in the app and dashboard) | 1:32 shows Day 2 after the clean runs; Day 1 is in the evidence |
| Controlled faults (schema change, duplicate batch, delayed file, invalid values, failed dependency, transient error) | `data_gen/generate_feeds.py`, `data/samples/labels.json` | 1:32–3:33 |
| Issue detected, affected data identified, response proposed | `ops.incidents`, `ops.record_ledger`, `silver.quarantine`; app incident view | 2:00 |
| How the anomaly / risk score was produced, with supporting metrics | `anomaly.py`, `incidents.py:72`, `ops.anomaly_scores.top_features` | 4:18 |
| Curated output, reconciliation and quality results | Gold tables, `GOLD_RECON_*`, `ops.dq_results` | 3:17, 3:43 |
| Operational dashboard | AI/BI dashboard | 3:43–4:18 |
| Application workflow (inspect → evidence → safe action) | Databricks App | 2:00–3:17 |
| Trace a sample record from source to output | Record tracer | 3:33 |
| Retries, idempotency and audit evidence | `ops.step_runs`, `ops.action_audit`, `SUCCEEDED_AFTER_RETRY` | 1:32, 2:33 |
| Iteration 2: business questions in plain English | Ask the factory + Genie space + benchmark | 4:42–5:43 |
| Runnable code, setup instructions, data generation, architecture, test evidence, recording | `src/`, README §4–5, `data_gen/`, `docs/architecture.md`, `docs/evidence/`, release v1.1 | – |

## 3. Known limitations (read before scoring)

* **Scale and data**: synthetic data in one workspace (36,773 history records, 4 feeds). Results show the mechanisms
  work; they do not show production volumes.
* **Anomaly evaluation**: the 5 planted anomalies are clear by design, so precision and recall of 1.0 is a sanity check,
  not a production accuracy claim. IsolationForest is a cross-check with lower precision (0.625).
* **Genie benchmark**:
  * It has 8 questions, and the paraphrases are our own.
  * Genie is non-deterministic.
  * The first two runs scored 7/8 and 6/8 with a stricter v1 checker. Both misses were checker false negatives (a
    zero-count aggregate, and a null certified value); the answers were reviewed by hand and are shown in the report.
  * The checker was then refined, with unit tests for both directions, and the third run scored 8/8. All runs are in
    [`assistant_evaluation_runs.jsonl`](docs/evidence/assistant_evaluation_runs.jsonl).
* **Live links expire**: the hackathon workspace closed at 15:30 IST on 2026-12-19, so the app, dashboard and Genie URLs
  stop working afterwards. The evidence files, screenshots and video were captured from the live runs, and everything
  can be rebuilt in another workspace with README §4–5.
* **Tests**: 31 unit tests run without a workspace. End-to-end behaviour is evidenced by the run evidence generated from
  the ops tables, not by automated integration tests.
* **Design limits**: approved schema changes apply to new batches only; there is a single writer; alerting is in-app
  only (SQL alerts and Slack are next steps).

## 4. Reproduce everything

```powershell
python -m pytest -q                                  # 31 unit tests, no workspace needed
# with a workspace (README §4-5): setup, generate data, run history / Day 1 / Day 2 / recovery, then
python tif.py evaluate                               # anomaly model precision / recall
python tif.py evidence                               # regenerates docs/evidence/run_evidence.md from the ops tables
python tif.py genie-sync                             # Genie space from config/assistant.yml
python tif.py assistant-eval                         # Genie answer accuracy vs certified SQL
```
