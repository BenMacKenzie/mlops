# Automated Retraining — Design Draft v1 (2026-12-02)

Status: **DRAFT — not built.** Follows the UI refresh on branch `ui-refresh` (Models view, asset strip).

**Decisions (Ben, 2026-12-02):**
- Retraining lives in its own **Automation** section (sixth segment of the project asset strip).
- Only **winning models** get automated. Most specs are experiments and are never retrained.
- An automation reuses the winning spec's features and parameters. Its spine is **derived from the original
  spine with an adjusted time window** (linked, not copied: fixes to the original SQL flow through).
- **Promotion is manual by default**, with an **auto-promote option** (challenger must beat champion by a margin).
- **Online endpoints:** per automation, **auto-update on promotion or manual**.
- Champion vs challenger is compared on a **shared, time-based holdout**.

## Core approach

An automation is a **scheduled Databricks job** (created by the app, run as the app SP, like batch scoring),
so it runs whether or not the app is up. Each run, at run time `T`:

```
            ◄──────────── training window (W days) ───────────►◄── holdout (H days) ──►◄ label delay (L) ►
time ───────┼──────────────────────────────────────────────────┼───────────────────────┼─────────────────┼──►
        T−L−H−W                                              T−L−H                    T−L                T

spine(T) = SELECT * FROM (<original spine SQL>) s
           WHERE s.<timestamp_column> >= T−L−H−W AND s.<timestamp_column> < T−L

1. train challenger on rows in [T−L−H−W, T−L−H)        (same spec: features, params, task)
2. register challenger as a new UC version, alias @challenger
3. score challenger AND current @champion on the holdout [T−L−H, T−L)  via fe.score_batch (point-in-time)
4. record both scores on the run; promote if auto-promote is on and challenger wins by ≥ margin
5. if promoted and the endpoint policy is auto-update: publish features + update the serving endpoint
```

Wrapping the original SQL works because every spine already records its `timestamp_column`, so no SQL editing is needed.

### Why a label delay (L)

Recent observations often don't have their final label yet (fraud is confirmed days or weeks later, and
chargebacks arrive late). Training or evaluating on them treats "not yet labelled" as "negative" and biases
both models. The window therefore ends at `T − L`, where L is set per automation (default 0).

### Holdout fairness

- Both models are scored on **the same rows**, so the comparison is like-for-like (unlike CV vs held-out today).
- **Leakage check:** if the champion's training window overlaps the new holdout, it has seen some of those rows
  and gets an unfair advantage. That bias is conservative (makes promotion harder), but the UI should say so.
  Default `H ≤ retrain interval` keeps the overlap at zero for a champion produced by the previous automated run.
  The run records `champion_overlap_days` and the UI flags it when > 0.
- v1 registers **the model that was evaluated** (trained without the holdout). Refitting on the full window after
  a win would ship a model nobody scored; possible later as an option.

## Data model (Lakebase)

```sql
CREATE TABLE app.automation (
  id BIGSERIAL PRIMARY KEY,
  project_id BIGINT NOT NULL REFERENCES app.project(id) ON DELETE CASCADE,
  training_spec_id BIGINT NOT NULL REFERENCES app.training_spec(id),   -- the winning recipe
  name VARCHAR(255) NOT NULL,
  window_days INT NOT NULL,            -- W
  holdout_days INT NOT NULL,           -- H
  label_delay_days INT NOT NULL DEFAULT 0,  -- L
  cron_expression TEXT NOT NULL, timezone_id TEXT NOT NULL DEFAULT 'UTC',
  promotion VARCHAR(16) NOT NULL DEFAULT 'manual',   -- manual | auto
  auto_promote_margin DOUBLE PRECISION,              -- e.g. 0.005 AUC (lower-is-better metrics handled by metric direction)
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
  ADD COLUMN comparison JSONB;   -- {metric, challenger, champion, champion_version, champion_overlap_days, promoted}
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
  challenger shows next to the champion with both holdout scores, a **Promote** button (manual policy) and the
  overlap warning when relevant. "Automate retraining" action on the champion row creates an automation pre-filled from its spec.
- **Automation section:** one card per automation: recipe, window/holdout/label delay, schedule, promotion and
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

1. **Label delay default** per project: is 0 right for the demos, and what's realistic for fraud (weeks)?
2. **Default holdout length**: tie to the retrain interval (H = interval) or a fixed 14 days?
3. **Metric for promotion**: the spec's headline metric (AUC/RMSE), or let the automation choose?
4. **Endpoint auto-update from a job**: needs the job's SP to have serving and online-store permissions;
   verify before building D (same permissions the app SP has today).
