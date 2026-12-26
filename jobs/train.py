"""Task 4 (train): 3 MLflow runs (KMeans baseline, RandomForest, GBT), temporal split,
save the best supervised model, score the history, publish Gold alerts and client risk."""
import json

import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

import common as c
from features import FEATURES

spark = c.get_spark("train")
data = (c.read(spark, "gold/features_ml").filter("source = 'batch' AND suspect IS NOT NULL")
        .withColumn("label", F.col("suspect").cast("double")))

# Temporal split: months 1-9 train, month 10 validation (to pick the threshold), months 11-12 test
first = data.agg(F.min("date_transaction")).first()[0]
data = data.withColumn("mois_num", F.months_between("date_transaction", F.lit(first)))
train = data.filter("mois_num < 9").cache()
valid = data.filter("mois_num >= 9 AND mois_num < 10").cache()
test = data.filter("mois_num >= 10").cache()

pos = train.filter("label = 1").count()
total = train.count()
train = train.withColumn("weight", F.when(F.col("label") == 1, (total - pos) / pos).otherwise(1.0))
assembler = VectorAssembler(inputCols=FEATURES, outputCol="raw_features")


def counts(df, threshold):
    r = df.select((F.col("score") >= threshold).alias("p"), (F.col("label") == 1).alias("y"),
                  "montant_eur").agg(
        F.sum((F.col("p") & F.col("y")).cast("int")).alias("tp"),
        F.sum((F.col("p") & ~F.col("y")).cast("int")).alias("fp"),
        F.sum((~F.col("p") & F.col("y")).cast("int")).alias("fn"),
        F.sum((~F.col("p") & ~F.col("y")).cast("int")).alias("tn"),
        F.round(F.sum(F.when(F.col("p") & F.col("y"), F.col("montant_eur")).otherwise(0)), 2).alias("montant_tp")).first()
    precision = r.tp / (r.tp + r.fp) if r.tp + r.fp else 0.0
    recall = r.tp / (r.tp + r.fn) if r.tp + r.fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    # F2 weights recall twice: missing a suspect costs more than a false alarm
    f2 = 5 * precision * recall / (4 * precision + recall) if precision + recall else 0.0
    # MCC uses all four cells and stays honest when one class is rare
    denom = float((r.tp + r.fp) * (r.tp + r.fn) * (r.tn + r.fp) * (r.tn + r.fn)) ** 0.5
    mcc = float(r.tp * r.tn - r.fp * r.fn) / denom if denom else 0.0
    # confusion matrix counts and the amount caught (cost avoided), logged to MLflow
    return {"precision": precision, "recall": recall, "f1": f1, "f2": f2, "mcc": mcc,
            "montant_tp": float(r.montant_tp or 0.0),
            "tp": int(r.tp), "fp": int(r.fp), "fn": int(r.fn), "tn": int(r.tn)}


def evaluate(scored_valid, scored_test):
    grid = [q / 100 for q in range(5, 100)]   # 0.05 .. 0.99: the optimum must not sit on the boundary
    scored_valid = scored_valid.cache()
    best_t = max(grid, key=lambda t: counts(scored_valid, t)["f1"])
    metrics = counts(scored_test, best_t)
    with_vec = scored_test.withColumn("raw", F.col("score"))
    for name, metric in [("auc", "areaUnderROC"), ("pr_auc", "areaUnderPR")]:
        metrics[name] = BinaryClassificationEvaluator(rawPredictionCol="raw", metricName=metric).evaluate(with_vec)
    # model selection uses VALIDATION PR-AUC only: the test months stay untouched
    valid_pr = BinaryClassificationEvaluator(
        rawPredictionCol="raw", metricName="areaUnderPR").evaluate(
        scored_valid.withColumn("raw", F.col("score")))
    scored_valid.unpersist()
    return best_t, metrics, valid_pr


def supervised_score(model, df):
    return model.transform(df).withColumn("score", vector_to_array("probability")[1])


def kmeans_score(model, df):
    """Unsupervised baseline: score = distance to the nearest centre, rescaled to 0-1."""
    centers = model.stages[-1].clusterCenters()
    out = model.transform(df).withColumn("v", vector_to_array("features"))
    dists = []
    for center in centers:
        dists.append(F.sqrt(sum(F.pow(F.col("v")[i] - float(x), 2) for i, x in enumerate(center))))
    d = F.least(*dists)
    return out.withColumn("score", d / (d + F.lit(5.0)))


runs = {
    "kmeans_baseline": (Pipeline(stages=[assembler, StandardScaler(inputCol="raw_features", outputCol="features", withMean=True),
                                         KMeans(k=8, seed=42)]), {"k": 8}, kmeans_score),
    "random_forest": (Pipeline(stages=[assembler, RandomForestClassifier(
        featuresCol="raw_features", weightCol="weight", numTrees=50, maxDepth=8, seed=42)]),
        {"numTrees": 50, "maxDepth": 8}, supervised_score),
    "gbt": (Pipeline(stages=[assembler, GBTClassifier(
        featuresCol="raw_features", weightCol="weight", maxIter=30, maxDepth=5, seed=42)]),
        {"maxIter": 30, "maxDepth": 5}, supervised_score),
}

mlflow.set_experiment("aml-detection")
best = None
for name, (pipeline, params, scorer) in runs.items():
    with mlflow.start_run(run_name=name):
        model = pipeline.fit(train)
        threshold, metrics, valid_pr = evaluate(scorer(model, valid), scorer(model, test))
        mlflow.log_params({**params, "threshold": threshold, "train_rows": total, "features": ",".join(FEATURES)})
        mlflow.log_metric("valid_pr_auc", valid_pr)
        mlflow.log_metrics(metrics)
        if name != "kmeans_baseline":
            importances = dict(zip(FEATURES, model.stages[-1].featureImportances.toArray().tolist()))
            mlflow.log_dict(importances, "feature_importances.json")
        print(name, "threshold", threshold, {k: round(v, 3) for k, v in metrics.items()},
              "| valid PR-AUC", round(valid_pr, 4))
        if name != "kmeans_baseline" and (best is None or valid_pr > best[0]):
            best = (valid_pr, name, model, threshold)

_, name, model, threshold = best
model.write().overwrite().save(c.path("models/aml"))
with open(c.path("models/aml_threshold.json"), "w") as f:
    json.dump({"model": name, "threshold": threshold}, f)
print("kept:", name)

# Score the history and publish Gold
scored = supervised_score(model, c.read(spark, "gold/features_ml").filter("source = 'batch'")).cache()
alerts = scored.filter(F.col("score") >= threshold).select(
    "id_transaction", "source", "date_transaction", "compte_hash",
    "montant_eur", "pays_dest", c.motif_expr().alias("motif"), "score",
    F.current_timestamp().alias("created_at"))
c.overwrite(alerts, "gold/alertes_batch")
scored_all = supervised_score(model, c.read(spark, "gold/features_ml")).cache()
risk = (scored_all.groupBy("client_hash").agg(
    F.count("*").alias("nb_tx"),
    F.sum((F.col("score") >= threshold).cast("int")).alias("nb_alertes"),
    F.round(F.sum(F.when(F.col("score") >= threshold, F.col("montant_eur")).otherwise(0)), 2).alias("montant_suspect"),
    F.max("score").alias("score_max")))
c.overwrite(risk, "gold/risque_client")

c.mysql_execute("DELETE FROM alertes WHERE source = 'batch'")
c.to_mysql(alerts, "alertes", verb="REPLACE")
c.mysql_execute("DELETE FROM risque_client")
c.to_mysql(risk.orderBy(F.desc("montant_suspect")).limit(500), "risque_client")
spark.stop()
