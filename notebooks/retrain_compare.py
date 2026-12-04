# MAGIC %pip install mlflow catboost
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Automated retraining: champion vs challenger
# MAGIC
# MAGIC Second task of an automation job (see `automation-design.md`). The `train` task has already run
# MAGIC `train_standard.py` with a time-window split, so the challenger is logged to MLflow and the holdout
# MAGIC (the last `holdout_days` before the spine's newest record) is persisted as its eval table.
# MAGIC
# MAGIC This task scores the **challenger and the current `@champion` on the same holdout rows**, using each
# MAGIC model's underlying CatBoost probabilities (the served wrapper returns class labels, so AUC must come
# MAGIC from the raw model). The challenger is **registered only if it beats the champion** on the operator's
# MAGIC metric by at least the margin; `@champion` moves only when promotion is `auto`.

# COMMAND ----------

dbutils.widgets.text("model_name", "")          # catalog.schema.model
dbutils.widgets.text("task_type", "classification")
dbutils.widgets.text("label_column", "")
dbutils.widgets.text("promotion_metric", "auc")  # auc | accuracy | f1 | rmse | r2
dbutils.widgets.text("promotion_margin", "0")
dbutils.widgets.text("promotion", "manual")      # manual | auto
dbutils.widgets.text("train_task_key", "train")

# COMMAND ----------

import json
import os

import mlflow
import pandas as pd
from mlflow.tracking import MlflowClient

mlflow.set_registry_uri("databricks-uc")
client = MlflowClient()

model_name = dbutils.widgets.get("model_name")
task_type = dbutils.widgets.get("task_type")
label_column = dbutils.widgets.get("label_column")
metric = dbutils.widgets.get("promotion_metric").lower()
margin = float(dbutils.widgets.get("promotion_margin") or 0)
promotion = dbutils.widgets.get("promotion")
train = json.loads(dbutils.jobs.taskValues.get(taskKey=dbutils.widgets.get("train_task_key"), key="result"))

HIGHER_IS_BETTER = {"auc": True, "accuracy": True, "f1": True, "r2": True, "rmse": False}
if metric not in HIGHER_IS_BETTER:
    raise ValueError(f"Unknown promotion metric '{metric}'")
print(f"Challenger run {train['mlflow_run_id']}; holdout {train['holdout_start']} .. {train['holdout_end']} "
      f"({train['eval_count']} rows); promote on {metric} by >= {margin} ({promotion})")

# COMMAND ----------

def raw_python_model(uri):
    """The app's ReorderModel inside an FE-packaged model: data/feature_store/raw_model in the model dir."""
    packaged = mlflow.pyfunc.load_model(uri)
    raw_dir = os.path.join(packaged._model_impl.path, "data", "feature_store", "raw_model")
    py = mlflow.pyfunc.load_model(raw_dir).unwrap_python_model()
    if not hasattr(py, "model") or not hasattr(py, "feature_order"):
        raise ValueError(f"{uri} was not trained by this app (no ReorderModel inside)")
    return py

def score(py, pdf):
    """Same preprocessing as ReorderModel.predict, but returns probabilities for classifiers."""
    X = pdf.copy()
    for c in py.feature_order:
        if c not in X.columns:
            X[c] = None
    X = X[py.feature_order]
    for c in getattr(py, "cat_cols", []):
        X[c] = X[c].astype("string").fillna("")
    if task_type == "regression":
        return {"pred": py.model.predict(X)}
    return {"proba": py.model.predict_proba(X)[:, 1], "pred": py.model.predict(X)}

def metrics_for(out, y):
    if task_type == "regression":
        from sklearn.metrics import mean_squared_error, r2_score
        return {"rmse": float(mean_squared_error(y, out["pred"]) ** 0.5), "r2": float(r2_score(y, out["pred"]))}
    from sklearn.metrics import roc_auc_score, accuracy_score, f1_score
    return {"auc": float(roc_auc_score(y, out["proba"])),
            "accuracy": float(accuracy_score(y, out["pred"])),
            "f1": float(f1_score(y, out["pred"]))}

holdout = spark.table(train["eval_table"]).toPandas()
y = holdout[label_column]

challenger_uri = f"runs:/{train['mlflow_run_id']}/model"
challenger = metrics_for(score(raw_python_model(challenger_uri), holdout), y)
print(f"Challenger on holdout: {challenger}")

# COMMAND ----------

champion_version, champion, champion_error = None, None, None
try:
    champion_version = int(client.get_model_version_by_alias(model_name, "champion").version)
except Exception as e:
    print(f"No @champion on {model_name} ({e}); the challenger wins by default")
if champion_version is not None:
    try:
        champion = metrics_for(score(raw_python_model(f"models:/{model_name}@champion"), holdout), y)
        print(f"Champion v{champion_version} on holdout: {champion}")
    except Exception as e:
        champion_error = repr(e)[:500]
        print(f"Couldn't score champion v{champion_version}: {champion_error}")

if champion_version is None:
    wins, delta = True, None
elif champion is None:
    wins, delta = False, None   # can't compare fairly → don't register (registration needs a win)
else:
    delta = (challenger[metric] - champion[metric]) if HIGHER_IS_BETTER[metric] else (champion[metric] - challenger[metric])
    wins = delta > 0 and delta >= margin

registered_version, promoted = None, False
if wins:
    mv = mlflow.register_model(challenger_uri, model_name)
    registered_version = int(mv.version)
    client.set_registered_model_alias(model_name, "challenger", registered_version)
    if promotion == "auto":
        client.set_registered_model_alias(model_name, "champion", registered_version)
        promoted = True
    outcome = "promoted" if promoted else "registered"
else:
    outcome = "not_comparable" if champion_version is not None and champion is None else "kept_champion"

comparison = {
    "metric": metric, "margin": margin, "higher_is_better": HIGHER_IS_BETTER[metric],
    "challenger": challenger,
    "champion": {"version": champion_version, "metrics": champion, "error": champion_error} if champion_version is not None else None,
    "delta": delta, "outcome": outcome,
    "registered_version": registered_version, "promoted": promoted,
    "holdout_rows": int(len(holdout)),
}
print(json.dumps(comparison, indent=1))
dbutils.notebook.exit(json.dumps({"status": "SUCCESS", "train": train, "comparison": comparison}))
