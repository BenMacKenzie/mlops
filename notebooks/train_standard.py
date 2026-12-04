# MAGIC %pip install mlflow catboost
# MAGIC dbutils.library.restartPython()
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # Training Notebook — Standard Train/Eval
# MAGIC App-managed notebook: EOL → features → create_training_set → split → train → eval → fe.log_model()
# MAGIC Split strategy: train_eval (train on one split, evaluate on the other)

# COMMAND ----------

dbutils.widgets.text("eol_sql", "")
dbutils.widgets.text("label_column", "")
dbutils.widgets.text("entity_columns_json", "[]")
dbutils.widgets.text("feature_entries_json", "[]")
dbutils.widgets.text("excluded_features_json", "[]")
dbutils.widgets.text("task_type", "classification")
dbutils.widgets.text("split_method", "random")
dbutils.widgets.text("split_config_json", '{"eval_pct": 20, "seed": 42}')
dbutils.widgets.text("parameters_json", "{}")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("experiment_name", "")
dbutils.widgets.text("training_table_name", "")
dbutils.widgets.text("eval_table_name", "")
dbutils.widgets.text("timeseries_column", "")

# COMMAND ----------

import json
import os
import tempfile

eol_sql = dbutils.widgets.get("eol_sql")
label_column = dbutils.widgets.get("label_column")
entity_columns = json.loads(dbutils.widgets.get("entity_columns_json"))
feature_entries_raw = json.loads(dbutils.widgets.get("feature_entries_json"))
excluded_features = json.loads(dbutils.widgets.get("excluded_features_json"))
task_type = dbutils.widgets.get("task_type")
split_method = dbutils.widgets.get("split_method")
split_config = json.loads(dbutils.widgets.get("split_config_json"))
user_params = json.loads(dbutils.widgets.get("parameters_json"))
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
experiment_name = dbutils.widgets.get("experiment_name")
training_table_name = dbutils.widgets.get("training_table_name")
eval_table_name = dbutils.widgets.get("eval_table_name")
timeseries_column = dbutils.widgets.get("timeseries_column")

eval_pct = split_config.get("eval_pct", 20) / 100.0
seed = split_config.get("seed", 42)
# time_window: hold out the last `holdout_days` of the spine (anchored on its LATEST record, not today:
# the newest data can lag the run date), train on what came before (optionally only `window_days` of it).
holdout_days = int(split_config.get("holdout_days") or 28)
window_days = int(split_config["window_days"]) if split_config.get("window_days") else None

if split_method == "time_window":
    print(f"Task type: {task_type}, Split: time_window (holdout last {holdout_days}d, "
          f"train window {f'{window_days}d' if window_days else 'all history'})")
else:
    print(f"Task type: {task_type}, Split: {split_method} (eval {eval_pct*100}%)")

# COMMAND ----------

import mlflow
from mlflow.models import infer_signature

user = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
EXP_NAME = f"/Users/{user}/{experiment_name}"

if mlflow.get_experiment_by_name(EXP_NAME) is None:
    mlflow.create_experiment(name=EXP_NAME)
mlflow.set_experiment(EXP_NAME)

tmpdir = tempfile.mkdtemp()
os.environ["TMPDIR"] = tmpdir

# COMMAND ----------

# MAGIC %md
# MAGIC #### Step 1: Execute EOL SQL → create_training_set → load

# COMMAND ----------

# Declarative Features (Feature View API) — same entry schema + builder as train_cv.py.
from datetime import timedelta
from databricks.feature_engineering import FeatureEngineeringClient
from databricks.feature_engineering.entities import (
    DeltaTableSource, ColumnSelection, AggregationFunction,
    TumblingWindow, SlidingWindow, RollingWindow,
)
from databricks.ml_features.entities.data_source import FeatureViewSource
from databricks.ml_features.entities.transformation import CustomUDF
from databricks.ml_features.entities.function import AGGREGATION_FUNCTION_BY_SHORTHAND

fe = FeatureEngineeringClient()

if not timeseries_column:
    raise ValueError("timeseries_column (the EOL observation timestamp) is required for the Feature View API")

def _parse_duration(s):
    s = (s or "").strip()
    if not s:
        raise ValueError("window_duration is empty")
    if s[-1] == "d":
        return timedelta(days=int(s[:-1]))
    if s[-1] == "h":
        return timedelta(hours=int(s[:-1]))
    if s[-1] == "m":
        return timedelta(minutes=int(s[:-1]))
    return timedelta(days=int(s))

def _window(w):
    dur = _parse_duration(w["window_duration"])
    if w["type"] == "tumbling":
        return TumblingWindow(window_duration=dur)
    if w["type"] == "sliding":
        if not w.get("slide_duration"):
            raise ValueError("Sliding window has no slide_duration — edit the feature and set a slide (e.g. 1d)")
        return SlidingWindow(window_duration=dur, slide_duration=_parse_duration(w["slide_duration"]))
    if w["type"] == "continuous":
        return RollingWindow(window_duration=dur)
    raise ValueError(f"Unknown window type: {w['type']}")

def _full(name):
    return f"{catalog}.{schema}.{name}"

def _fn_sig(fn):
    """Comparable definition of a feature function. The window TYPE is added explicitly — a time
    window's yaml dict holds only its duration, so tumbling vs rolling would otherwise compare equal."""
    try:
        d = fn._to_yaml_dict()
    except Exception:  # noqa: BLE001
        d = repr(fn)
    tw = getattr(fn, "time_window", None)
    return (type(fn).__name__, json.dumps(d, sort_keys=True, default=str), type(tw).__name__ if tw is not None else None)

def _create(name, **kwargs):
    try:
        return fe.create_feature(catalog_name=catalog, schema_name=schema, name=name, **kwargs)
    except Exception as e:  # noqa: BLE001
        if "ALREADY" in str(e).upper() or "EXIST" in str(e).upper():
            # Reuse only if the existing UC feature has the SAME definition — names are shared across
            # specs, so e.g. a rolling entry named like an existing tumbling feature must not silently
            # train on the tumbling one.
            existing = fe.get_feature(full_name=_full(name))
            if "function" in kwargs:
                want, have = _fn_sig(kwargs["function"]), _fn_sig(existing.function)
                if want != have:
                    raise ValueError(f"Feature {_full(name)} already exists with a different definition "
                                     f"(existing {have}, requested {want}). Rename this feature entry "
                                     f"(e.g. include the window type).")
            return existing
        raise

def _delta(table, **extra):
    p = table.split(".")
    return DeltaTableSource(catalog_name=p[0] if len(p) == 3 else catalog,
                            schema_name=p[1] if len(p) == 3 else schema,
                            table_name=p[-1], **extra)

by_name = {}
for entry in feature_entries_raw:
    t = entry["type"]
    if t == "column_selection":
        by_name[entry["name"]] = _create(
            entry["name"], source=_delta(entry["source_table"]),
            function=ColumnSelection(column=entry["column"]),
            entity=entry["entity"], timeseries_column=timeseries_column)
    elif t == "aggregation":
        op_cls = AGGREGATION_FUNCTION_BY_SHORTHAND.get(entry["function"])
        if op_cls is None:
            raise ValueError(f"Unsupported aggregation function '{entry['function']}'")
        extra = {"filter_condition": entry["filter_condition"]} if entry.get("filter_condition") else {}
        by_name[entry["name"]] = _create(
            entry["name"], source=_delta(entry["source_table"], **extra),
            function=AggregationFunction(operator=op_cls(input=entry["input"]), time_window=_window(entry["window"])),
            entity=entry["entity"], timeseries_column=timeseries_column)

for entry in feature_entries_raw:
    if entry["type"] != "custom_udf":
        continue
    upstreams = [by_name[v] for v in entry["bindings"].values()]
    full_bindings = {param: _full(v) for param, v in entry["bindings"].items()}
    by_name[entry["name"]] = _create(
        entry["name"], source=FeatureViewSource(features=upstreams),
        function=CustomUDF(entry["function_name"], input_bindings=full_bindings))

features = [by_name[e["name"]] for e in feature_entries_raw if e.get("include", True)]

exclude = list(entity_columns) if entity_columns else []
if timeseries_column and timeseries_column not in exclude:
    exclude.append(timeseries_column)
for col in excluded_features:
    if col not in exclude:
        exclude.append(col)

eol_df = spark.sql(eol_sql)

training_set = fe.create_training_set(
    df=eol_df,
    features=features,
    label=label_column,
    exclude_columns=exclude,
)

# `training_set` (observation keys excluded) is only handed to fe.log_model for its feature spec, so
# the logged model / serving contract is unchanged. The DATA comes from a sibling training set that
# keeps the keys (entity + timestamp): persisted tables then trace back to the spine and the split can
# hash on them. Keys are dropped again before fitting.
key_columns = [c for c in exclude if c not in excluded_features]
data_set = fe.create_training_set(
    df=eol_df,
    features=features,
    label=label_column,
    exclude_columns=[c for c in exclude if c not in key_columns],
)

full_df = data_set.load_df()
print(f"Full dataset: {full_df.count()} rows, {len(full_df.columns)} columns")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Step 2: Split into train/eval

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Deterministic split: rank every row by a seeded hash of its observation keys. full_df is lazy and
# is recomputed by every Spark action, so a sample/subtract split can overlap or drop rows between the
# two table writes; a key hash gives the same, disjoint, exhaustive assignment on every recompute.
key_cols = [c for c in list(entity_columns) + [timeseries_column] if c and c in full_df.columns] or full_df.columns
row_hash = F.xxhash64(*[F.col(c) for c in key_cols], F.lit(seed))

# Window boundaries (time_window only); reported back to the app on exit.
train_start = train_end = holdout_start = holdout_end = None

if split_method == "time_window":
    from datetime import timedelta
    if not timeseries_column or timeseries_column not in full_df.columns:
        raise ValueError("Time-window split needs the spine's timestamp column, "
                         f"but '{timeseries_column}' is not in the training data.")
    ts = F.col(timeseries_column).cast("timestamp")
    holdout_end = full_df.agg(F.max(ts)).first()[0]          # latest record in the spine
    if holdout_end is None:
        raise ValueError("The spine returned no rows with a timestamp, so there is nothing to split.")
    holdout_start = holdout_end - timedelta(days=holdout_days)
    train_end = holdout_start
    train_start = train_end - timedelta(days=window_days) if window_days else None
    # Literal boundaries (not recomputed per action), so both table writes see the same split.
    eval_df = full_df.where(ts >= F.lit(holdout_start))
    train_cond = ts < F.lit(train_end)
    if train_start is not None:
        train_cond = train_cond & (ts >= F.lit(train_start))
    train_df = full_df.where(train_cond)
    print(f"Holdout: {holdout_start} .. {holdout_end}; train: {train_start or 'start of data'} .. {train_end} (exclusive)")
else:
    if split_method == "temporal" and timeseries_column in full_df.columns:
        # Latest observations go to eval (no future leakage); the hash breaks timestamp ties.
        split_window = Window.orderBy(F.col(timeseries_column), row_hash)
    else:
        # Random split stratified on the label: rank within each class so proportions are preserved.
        split_window = Window.partitionBy(label_column).orderBy(row_hash)
    assigned = full_df.withColumn("_rank", F.percent_rank().over(split_window))
    train_df = assigned.where(F.col("_rank") < 1 - eval_pct).drop("_rank")
    eval_df = assigned.where(F.col("_rank") >= 1 - eval_pct).drop("_rank")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Step 3: Write tables to UC

# COMMAND ----------

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

train_df.write.mode("overwrite").saveAsTable(training_table_name)
eval_df.write.mode("overwrite").saveAsTable(eval_table_name)
# Train/evaluate from the persisted tables so they are exactly what the model saw.
train_df = spark.table(training_table_name)
eval_df = spark.table(eval_table_name)
train_count, eval_count = train_df.count(), eval_df.count()
print(f"Written: {training_table_name} ({train_count}), {eval_table_name} ({eval_count})")

if split_method == "time_window":
    # Fail early with a reason the app can show, rather than a cryptic error inside model fitting/scoring.
    if eval_count == 0:
        raise ValueError(f"The holdout (last {holdout_days} days of the spine) has no rows.")
    if train_count == 0:
        raise ValueError(f"No training rows before the holdout start ({holdout_start}). "
                         "Shorten the holdout or widen the training window.")
    if task_type == "classification":
        eval_classes = eval_df.select(label_column).distinct().count()
        if eval_classes < 2:
            raise ValueError(f"The holdout (last {holdout_days} days) contains only one class of '{label_column}', "
                             "so AUC can't be computed. Use a longer holdout.")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Step 4: Train model

# COMMAND ----------

import catboost
from catboost import Pool, CatBoostClassifier, CatBoostRegressor

# No dropna (see train_cv.py): CatBoost handles missing numerics; keep every persisted row.
pdf_train_all = train_df.toPandas()

# Early stopping needs a validation set. For random/temporal splits it is the eval set (as before). For
# time_window the eval set is the holdout that champion vs challenger are compared on, so early stopping must
# NOT see it: use the most recent 10% of the training window instead, and touch the holdout only for scoring.
stop_pdf = None
if split_method == "time_window":
    pdf_train_all = pdf_train_all.sort_values(timeseries_column, kind="mergesort").reset_index(drop=True)
    n_stop = max(1, int(round(len(pdf_train_all) * 0.10)))
    if len(pdf_train_all) - n_stop < 1:
        raise ValueError(f"Only {len(pdf_train_all)} training rows before the holdout: too few to train and early-stop.")
    stop_pdf = pdf_train_all.iloc[-n_stop:].drop(columns=key_columns, errors="ignore")
    pdf_train_all = pdf_train_all.iloc[:-n_stop]
    print(f"Early stopping on the latest {n_stop} training rows; fitting on {len(pdf_train_all)}")

pdf_train = pdf_train_all.drop(columns=key_columns, errors="ignore")
y_train = pdf_train.pop(label_column)
X_train = pdf_train

pdf_eval = eval_df.toPandas().drop(columns=key_columns, errors="ignore")
y_eval = pdf_eval.pop(label_column)
X_eval = pdf_eval

if stop_pdf is not None:
    y_stop = stop_pdf.pop(label_column)
    X_stop = stop_pdf

# Categorical = string/object columns only (see train_cv.py: a numeric column trained as a
# CatBoost cat_feature breaks serving when the feature store returns it as a float).
cat_features = [col for col in X_train.columns if X_train.dtypes[col] == 'object']
for c in cat_features:  # missing → "" to match the serving wrapper (astype(str) alone gives "nan")
    X_train[c] = X_train[c].fillna("").astype(str)
    X_eval[c] = X_eval[c].fillna("").astype(str)
    if stop_pdf is not None:
        X_stop[c] = X_stop[c].fillna("").astype(str)

if task_type == "regression":
    base_params = {'loss_function': 'RMSE', 'eval_metric': 'RMSE'}
else:
    base_params = {'loss_function': 'Logloss', 'eval_metric': 'AUC'}

params = {
    **base_params,
    'cat_features': cat_features,
    'early_stopping_rounds': 10,
    'random_seed': 42,
    'verbose': False,
    'train_dir': tmpdir,
    **user_params,
}

if stop_pdf is not None:
    # AUC is undefined on a single-class slice; early-stop on Logloss then (selection only, not the reported score).
    if task_type != "regression" and y_stop.nunique() < 2 and 'eval_metric' not in user_params:
        params['eval_metric'] = 'Logloss'
    eval_pool = Pool(X_stop, y_stop, cat_features=cat_features)   # early stopping only
else:
    eval_pool = Pool(X_eval, y_eval, cat_features=cat_features)

if task_type == "regression":
    model = CatBoostRegressor(**params)
else:
    model = CatBoostClassifier(**params)

model.fit(X_train, y_train, cat_features=cat_features, eval_set=eval_pool, use_best_model=True)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Step 5: Evaluate + log with feature specs

# COMMAND ----------

eval_metrics = {}
if task_type == "regression":
    from sklearn.metrics import mean_squared_error, r2_score
    preds = model.predict(X_eval)
    eval_metrics["eval_rmse"] = float(mean_squared_error(y_eval, preds) ** 0.5)
    eval_metrics["eval_r2"] = float(r2_score(y_eval, preds))
else:
    from sklearn.metrics import roc_auc_score, accuracy_score, f1_score
    preds_proba = model.predict_proba(X_eval)[:, 1]
    preds = model.predict(X_eval)
    eval_metrics["eval_auc"] = float(roc_auc_score(y_eval, preds_proba))
    eval_metrics["eval_accuracy"] = float(accuracy_score(y_eval, preds))
    eval_metrics["eval_f1"] = float(f1_score(y_eval, preds))

print(f"Eval metrics: {eval_metrics}")

# Reindex-by-name wrapper so serving (which reconstructs the frame in a different column order)
# aligns with CatBoost's positional cat_features. See train_cv.py.
import mlflow.pyfunc

class ReorderModel(mlflow.pyfunc.PythonModel):
    def __init__(self, model, feature_order, cat_cols):
        self.model = model
        self.feature_order = list(feature_order)
        self.cat_cols = list(cat_cols)
    def predict(self, context, model_input, params=None):
        pdf = model_input.copy()
        for c in self.feature_order:
            if c not in pdf.columns:
                pdf[c] = None
        pdf = pdf[self.feature_order]
        for c in self.cat_cols:
            pdf[c] = pdf[c].astype("string").fillna("")
        try:
            return self.model.predict(pdf)
        except Exception as e:
            # fe serving wraps this in a RawModelException that swallows the inner cause
            # (surfaces as "Error ''"). Re-raise with the real error + the frame shape so the
            # served-model logs show what the online-resolved frame actually looks like.
            raise RuntimeError(
                "ReorderModel.predict failed: " + repr(e)
                + " | feature_order=" + repr(self.feature_order)
                + " | cat_cols=" + repr(self.cat_cols)
                + " | input_columns=" + repr(list(model_input.columns))
                + " | reindexed_columns=" + repr(list(pdf.columns))
                + " | dtypes=" + repr({c: str(t) for c, t in pdf.dtypes.items()})
            ) from e

with mlflow.start_run() as run:
    mlflow.log_metrics(eval_metrics)
    mlflow.log_params({k: str(v) for k, v in params.items()})
    split_tags = {"split_method": split_method, "train_count": str(train_count), "eval_count": str(eval_count)}
    if split_method == "time_window":
        split_tags.update({
            "holdout_days": str(holdout_days), "window_days": str(window_days or "all"),
            "train_start": str(train_start or ""), "train_end": str(train_end),
            "holdout_start": str(holdout_start), "holdout_end": str(holdout_end),
        })
    mlflow.set_tags(split_tags)

    # Do NOT pass input_example here. fe.log_model deliberately strips the input schema
    # from the RAW (inner) model's signature — the feature store feeds it the RESOLVED
    # feature frame, not the spine. Passing input_example=<spine> makes mlflow.pyfunc.save_model
    # infer a spine input signature and attach it to the raw model, which then rejects the
    # resolved frame at serving (RawModelException, swallowed as "Error ''"). The caller-facing
    # spine schema still comes from the training_set feature spec, and the app's test UI reads
    # it from the endpoint OpenAPI — so dropping input_example costs nothing.
    fe.log_model(
        model=ReorderModel(model, list(X_train.columns), cat_features),
        artifact_path="model",
        flavor=mlflow.pyfunc,
        training_set=training_set,
    )
    print(f"Model logged. Run ID: {run.info.run_id}")

# COMMAND ----------

_result = {
    "status": "SUCCESS",
    "mlflow_run_id": run.info.run_id,
    "metrics": eval_metrics,
    "training_table": training_table_name,
    "eval_table": eval_table_name,
    "train_count": train_count,
    "eval_count": eval_count,
    # time_window split boundaries (null for other split methods)
    "train_start": train_start.isoformat() if train_start else None,
    "train_end": train_end.isoformat() if train_end else None,
    "holdout_start": holdout_start.isoformat() if holdout_start else None,
    "holdout_end": holdout_end.isoformat() if holdout_end else None,
}
# In a multi-task job (automated retraining) the next task reads this via task values.
try:
    dbutils.jobs.taskValues.set(key="result", value=json.dumps(_result))
except Exception as e:  # not running as a job task
    print(f"(task values not set: {e})")
dbutils.notebook.exit(json.dumps(_result))
