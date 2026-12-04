# Automated Retraining — Design Draft v1 (2026-12-02)

Status: **DRAFT v2 — phases A and B built (2026-12-02), C/D not started.** v2: no label delay/overlap checks, holdout anchored on the spine's latest record (default 28 days), operator-chosen promotion metric. Follows the UI refresh on branch `ui-refresh` (Models view, asset strip).

**Decisions (Ben, 2026-12-02):**
- Retraining lives in its own **Automation** section (sixth segment of the project asset strip).
- Only **winning models** get automated. Most specs are experiments and are never retrained.
- An automation reuses the winning spec's features and parameters. Its spine is **derived from the original
  spine with an adjusted time window** (linked, not copied: fixes to the original SQL flow through).
- **Promotion is manual by default**, with an **auto-promote option** (challenger must beat champion by a margin).
- **Online endpoints:** per automation, **auto-update on promotion or manual**.
- Champion vs challenger is compared on a **shared, time-based holdout**.

**Phase C decisions (Ben, 2026-12-04):**
1. A retrain is **registered in UC only if it beats the champion** on the operator's promotion metric. Losing
   retrains are kept in the automation's run history (scores, window) but never become UC versions.
2. Training window defaults to **all history before the holdout**, with a selectable period (preset rolling
   windows such as 90 / 180 / 365 days, or a custom number of days).
3. An automation is created **only from a registered version** (the "Automate retraining" action in Models) and
   reuses that version's **features and hyperparameters**.
4. Default schedule **weekly**, using the batch-scoring schedule picker (daily / weekly / custom cron).

**Open:** "same hyperparameters" — recommended: freeze the champion run's *effective* parameters (including
the tree count CV/early stopping chose, e.g. 45 for cc_fraud v10) and disable early stopping, so the 28-day
holdout is never used for model selection. Alternative: keep the spec's settings and re-pick the tree count on a
validation slice carved from the training window. Prerequisite either way: runs must record the parameters they
actually used (today only MLflow has them; `app.run.parameters` is empty).

## Core approach

An automation is a **scheduled Databricks job** (created by the app, run as the app SP, like batch scoring),
so it runs whether or not the app is up.

**Assumption (Ben, 2026-12-02):** all spine rows are correctly labelled, so no label-delay handling and no
leakage/overlap checks. The windows are anchored on the **latest record in the spine** (`max_ts`), not on the
current date: the newest data can lag the run date (e.g. by ~30 days) and the holdout must still contain rows.

Each run:

```
            ◄──────────── training window (W days) ───────────►◄──── holdout (H days, default 28) ────►
time ───────┼──────────────────────────────────────────────────┼──────────────────────────────────────┼─────── … ──► run date
      max_ts−H−W                                          max_ts−H                                 max_ts
                                                                                    (latest record in the spine)

max_ts   = SELECT max(<timestamp_column>) FROM (<original spine SQL>)
spine    = SELECT * FROM (<original spine SQL>) s
           WHERE s.<timestamp_column> >= max_ts − H − W          (W unset = use all history)

1. train challenger on rows in [max_ts−H−W, max_ts−H)     (same spec: features, params, task)
2. register challenger as a new UC version, alias @challenger
3. score challenger AND current @champion on the holdout [max_ts−H, max_ts]  via fe.score_batch (point-in-time)
4. record both models' holdout metrics on the run; if auto-promote is on and the challenger beats the champion
   on the operator's chosen metric by ≥ margin, move @champion to the challenger
5. if promoted and the endpoint policy is auto-update: publish features + update the serving endpoint
```

Wrapping the original SQL works because every spine already records its `timestamp_column`, so no SQL editing is needed.

### Holdout

- Both models are scored on **the same rows** (the last H days of the spine), so the comparison is like-for-like.
- Default **H = 28 days**; configurable per automation.
- v1 registers **the model that was evaluated** (trained without the holdout). Refitting on the full window after
  a win would ship a model nobody scored; possible later as an option.

### Promotion metric

The **operator chooses the metric** when setting up an automation (no implicit default). The choices are the
metrics the training notebook logs for the spec's task: classification `auc`, `accuracy`, `f1`;
regression `rmse`, `r2`. Each has a known direction (`rmse` lower is better, the rest higher), so the margin is
always "better by at least X". All metrics are recorded on every run, so the choice can be changed later and
past comparisons re-read.

## Data model (Lakebase)

```sql
CREATE TABLE app.automation (
  id BIGSERIAL PRIMARY KEY,
  project_id BIGINT NOT NULL REFERENCES app.project(id) ON DELETE CASCADE,
  training_spec_id BIGINT NOT NULL REFERENCES app.training_spec(id),   -- the winning recipe
  name VARCHAR(255) NOT NULL,
  window_days INT,                     -- W (null = all history before the holdout)
  holdout_days INT NOT NULL DEFAULT 28, -- H, anchored on the spine's latest record
  cron_expression TEXT NOT NULL, timezone_id TEXT NOT NULL DEFAULT 'UTC',
  promotion VARCHAR(16) NOT NULL DEFAULT 'manual',   -- manual | auto
  promotion_metric VARCHAR(32) NOT NULL,             -- operator's choice: auc | accuracy | f1 | rmse | r2
  auto_promote_margin DOUBLE PRECISION,              -- "better by at least", in the metric's own direction
  deployment_id BIGINT REFERENCES app.deployment(id) ON DELETE SET NULL,  -- endpoint to keep current (optional)
  endpoint_policy VARCHAR(16) NOT NULL DEFAULT 'manual',  -- manual | auto_update
  job_id BIGINT,                        -- Databricks job
  created_at TIMESTAMPTZ DEFAULT now()
);

ALTER TABLE app.run
  ADD COLUMN trigger VARCHAR(16) NOT NULL DEFAULT 'experiment',   -- experiment | automation
  ADD COLUMN automation_id BIGINT REFERENCES app.automation(id) ON DELETE SET NULL,
  ADD COLUMN train_start TIMESTAMPTZ, ADD COLUMN train_end TIMESTAMPTZ,
  ADD COLUMN holdout_start TIMESTAMPTZ, ADD COLUMN holdout_end TIMESTAMPTZ,
  ADD COLUMN comparison JSONB;   -- {metric, challenger: {...all metrics}, champion: {...}, champion_version, promoted}
```

Existing runs default to `trigger = 'experiment'`, which is what lets the UI fold experiment clutter without touching
retrain history.

## Job + sync

- New notebook `notebooks/retrain.py` runs steps 1–5. Training reuses `train_standard.py`'s logic with a new
  `split_method = 'time_window'` (explicit train/holdout boundaries instead of the current latest-N% temporal split).
  That split is also useful for experiments.
- The job ends with `dbutils.notebook.exit(json)` carrying scores, versions and the window. The app **syncs** job runs
  for each automation (on page load and on its existing status polling) and creates the run rows with `trigger = 'automation'`,
  so retrains appear in the app even if it was down when they ran.
- Auto-promote and endpoint auto-update happen **inside the job** (MLflow alias set; endpoint update reuses the
  `materialize_serving.py` path), so they don't depend on the app.

## UI

- **Asset strip:** sixth segment *Automation*, for example "1 active, next run Mon 06:00".
- **Models:** UC versions only, with lineage (spine, spec, training window, experiment vs automation). A pending
  challenger shows next to the champion with both holdout scores and a **Promote** button (manual policy).
  "Automate retraining" action on the champion row creates an automation pre-filled from its spec.
- **Automation section:** one card per automation: recipe, training window/holdout, promotion metric, schedule, promotion and
  endpoint policy, last few runs with challenger vs champion scores and outcome (promoted / kept champion / failed).
- **Training specs:** experimentation space; latest run per spec, older runs folded; "automated" marker on specs
  that feed an automation.

## Phasing

| Phase | What | Depends on |
|---|---|---|
| A | Models view = UC versions with lineage; specs show latest run (older folded); `trigger` + window columns on runs | nothing (UI + small schema change) |
| B | `time_window` split in `train_standard.py` (explicit boundaries), selectable on specs | A for the columns |
| C | `app.automation`, `retrain.py` job, run sync, Automation section | B |
| D | Champion vs challenger on shared holdout, manual promote, auto-promote option, endpoint policy | C |

## Open questions

1. **Endpoint auto-update from a job**: needs the job's SP to have serving and online-store permissions;
   verify before building D (same permissions the app SP has today).
2. **Holdout too small**: if the last 28 days of a spine have very few rows (or only one class), the comparison is
   meaningless. Proposed: skip promotion and mark the run "holdout too small" below a minimum row count (and when a
   classification holdout lacks one of the classes).
