"""External benchmark: our GBT approach on IBM AMLWorld HI-Small (Annexe C du rapport).

Same feature engineering as jobs/features.py (Spark SQL windows over the past only)
and same GBT settings/threshold selection as jobs/train.py, adapted to the IBM schema:
    Timestamp -> date_transaction, Account(+From Bank) -> sender, Account(+To Bank) -> dest,
    Amount Paid -> montant (raw, mixed currencies: no FX rates in the dataset),
    Payment Format -> canal, Is Laundering -> label.
Dropped features (not computable here): nb_pays_30j, pays_risque (no country),
age_compte_jours (no account opening date).

Usage (inside the airflow/jobs container, data read-only at /data/raw):
    python ibm_benchmark.py [chemin_csv] [chemin_resultats.json]
Writes a small JSON summary (results.json in the repo); the raw CSV stays out of git.
"""
import json
import os
import re
import sys
from datetime import datetime, timezone

from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

SRC = sys.argv[1] if len(sys.argv) > 1 else "/data/raw/external/HI-Small_Trans.csv"
OUT = sys.argv[2] if len(sys.argv) > 2 else "/tmp/ibm_benchmark_results.json"
FEATURES = ["montant", "ratio_moy_30j", "nb_24h", "nb_10min",
            "montant_rond", "sous_seuil", "aller_retour"]

spark = (SparkSession.builder.appName("ibm-benchmark").master("local[4]")
         .config("spark.driver.memory", "3g")
         .config("spark.sql.shuffle.partitions", "200")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = spark.read.option("header", False).csv(SRC)
names = ["ts_raw", "from_bank_raw", "account_from", "to_bank_raw", "account_to",
         "amount_received", "receiving_currency", "amount_paid", "payment_currency",
         "payment_format", "is_laundering"]
print("raw columns:", raw.columns, flush=True)
df = raw.withColumnsRenamed(dict(zip(raw.columns, names))).filter(F.col("ts_raw") != "Timestamp")

typed = df.select(
    F.to_timestamp("ts_raw", "yyyy/MM/dd HH:mm").alias("date_transaction"),
    F.concat(F.col("from_bank_raw").cast("int").cast("string"), F.lit("_"),
             F.col("account_from")).alias("sender_key"),
    F.concat(F.col("to_bank_raw").cast("int").cast("string"), F.lit("_"),
             F.col("account_to")).alias("dest_key"),
    F.col("amount_paid").cast("double").alias("montant"),
    F.col("payment_currency").alias("devise"),
    F.col("payment_format").alias("format_paiement"),
    F.col("is_laundering").cast("int").alias("label"),
)
dropped_ts = typed.filter(F.col("date_transaction").isNull()).count()
data = typed.filter(F.col("date_transaction").isNotNull() & F.col("montant").isNotNull())

stats_row = data.agg(
    F.count("*").alias("n"),
    F.sum("label").alias("n_pos"),
    F.min("date_transaction").alias("t_min"),
    F.max("date_transaction").alias("t_max"),
    F.countDistinct("sender_key").alias("n_senders"),
    F.countDistinct("dest_key").alias("n_dests"),
    F.sum((F.col("sender_key") == F.col("dest_key")).cast("int")).alias("n_self_loops"),
).first()
daily = [{"jour": str(r.jour.date()), "n": r.n, "laundering": int(r.n_pos)}
         for r in data.groupBy(F.date_trunc("day", "date_transaction").alias("jour"))
         .agg(F.count("*").alias("n"), F.sum("label").alias("n_pos")).orderBy("jour").collect()]
currencies = [r.asDict() for r in data.groupBy("devise").count().orderBy(F.desc("count")).limit(10).collect()]
formats = [r.asDict() for r in data.groupBy("format_paiement").count().orderBy(F.desc("count")).limit(10).collect()]

# Laundering pattern attempts (descriptive): BEGIN lines + transaction lines per typology
patterns_path = SRC.replace("Trans.csv", "Patterns.txt")
pattern_stats = {}
if os.path.exists(patterns_path):
    current = None
    with open(patterns_path, encoding="utf-8", errors="ignore") as fh:
        for line in fh:
            line = line.strip()
            m = re.match(r"BEGIN LAUNDERING ATTEMPT - ([A-Z][A-Z\-]*)", line)
            if m:
                current = m.group(1).strip()
                pattern_stats.setdefault(current, {"attempts": 0, "transactions": 0})
                pattern_stats[current]["attempts"] += 1
            elif current and "," in line:
                pattern_stats[current]["transactions"] += 1

data.createOrReplaceTempView("tx")
sql = """
WITH base AS (
  SELECT *, unix_timestamp(date_transaction) AS ts FROM tx
),
win AS (
  SELECT *,
    avg(montant) OVER (PARTITION BY sender_key ORDER BY ts
      RANGE BETWEEN 2592000 PRECEDING AND 1 PRECEDING) AS moy_30j,
    count(*) OVER (PARTITION BY sender_key ORDER BY ts
      RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW) AS nb_24h,
    count(*) OVER (PARTITION BY sender_key ORDER BY ts
      RANGE BETWEEN 600 PRECEDING AND CURRENT ROW) AS nb_10min
  FROM base
),
retour AS (
  SELECT DISTINCT a.date_transaction AS dtr, a.sender_key AS sdr, a.dest_key AS ddr, a.montant AS mnt
  FROM base a JOIN base b
    ON a.sender_key = b.dest_key AND a.dest_key = b.sender_key
   AND abs(a.montant - b.montant) < 1
   AND b.ts < a.ts AND a.ts - b.ts <= 604800
)
SELECT w.date_transaction, w.sender_key, w.dest_key, w.montant, w.devise, w.format_paiement, w.label,
  coalesce(w.montant / w.moy_30j, 1.0) AS ratio_moy_30j,
  w.nb_24h, w.nb_10min,
  CAST(w.montant >= 1000 AND w.montant % 1000 = 0 AS INT) AS montant_rond,
  CAST(w.montant >= 9000 AND w.montant < 10000 AS INT) AS sous_seuil,
  CAST(r.dtr IS NOT NULL AS INT) AS aller_retour
FROM win w LEFT JOIN retour r
  ON r.dtr = w.date_transaction AND r.sdr = w.sender_key AND r.ddr = w.dest_key AND r.mnt = w.montant
"""
feat = spark.sql(sql)
# Temporal split by timestamp QUANTILES (70 %/85 % of rows): a duration-based cut
# is meaningless here — normal activity stops on 09-10 and only laundering-pattern
# tails (1,108 rows over 09-11..18) remain after that (documented IBM artifact).
qs = data.select(F.unix_timestamp("date_transaction").alias("ts")).approxQuantile("ts", [0.70, 0.85], 0.001)
c1 = F.to_timestamp(F.lit(int(qs[0])))
c2 = F.to_timestamp(F.lit(int(qs[1])))
train = feat.filter(F.col("date_transaction") < c1).cache()
valid = feat.filter((F.col("date_transaction") >= c1) & (F.col("date_transaction") < c2)).cache()
test = feat.filter(F.col("date_transaction") >= c2).cache()
splits = {}
for nm, d in [("train", train), ("valid", valid), ("test", test)]:
    r = d.agg(F.count("*").alias("n"), F.sum("label").alias("n_pos")).first()
    splits[nm] = {"n": r.n, "n_pos": int(r.n_pos)}
pos = splits["train"]["n_pos"]
total = splits["train"]["n"]
train = train.withColumn("weight", F.when(F.col("label") == 1, (total - pos) / pos).otherwise(1.0))

assembler = VectorAssembler(inputCols=FEATURES, outputCol="raw_features")
gbt = GBTClassifier(featuresCol="raw_features", weightCol="weight",
                    maxIter=30, maxDepth=5, seed=42).fit(assembler.transform(train))


def scored(df):
    out = gbt.transform(assembler.transform(df))
    return out.withColumn("score", vector_to_array("probability")[1]).select("label", "score").cache()


def counts(df, threshold):
    r = df.agg(
        F.sum(((F.col("score") >= threshold) & (F.col("label") == 1)).cast("int")).alias("tp"),
        F.sum(((F.col("score") >= threshold) & (F.col("label") == 0)).cast("int")).alias("fp"),
        F.sum(((F.col("score") < threshold) & (F.col("label") == 1)).cast("int")).alias("fn"),
    ).first()
    p = r.tp / (r.tp + r.fp) if r.tp + r.fp else 0.0
    rc = r.tp / (r.tp + r.fn) if r.tp + r.fn else 0.0
    f1 = 2 * p * rc / (p + rc) if p + rc else 0.0
    return {"precision": p, "recall": rc, "f1": f1, "tp": int(r.tp), "fp": int(r.fp), "fn": int(r.fn)}


sv, st = scored(valid), scored(test)
grid = [q / 100 for q in range(5, 100, 5)]
best_t = max(grid, key=lambda t: counts(sv, t)["f1"])
metrics = counts(st, best_t)
for nm, metric in [("auc", "areaUnderROC"), ("pr_auc", "areaUnderPR")]:
    metrics[nm] = BinaryClassificationEvaluator(
        rawPredictionCol="score", labelCol="label", metricName=metric).evaluate(st)
metrics["threshold"] = best_t
metrics["alert_rate_test"] = (metrics["tp"] + metrics["fp"]) / splits["test"]["n"]
metrics["prevalence_test"] = splits["test"]["n_pos"] / splits["test"]["n"]
importances = dict(zip(FEATURES, [round(float(x), 4) for x in gbt.featureImportances.toArray()]))

results = {
    "generated_at_utc": datetime.now(timezone.utc).isoformat(),
    "source_file": os.path.basename(SRC),
    "dataset": "IBM AMLWorld HI-Small (NeurIPS 2023 ; miroir HuggingFace OsamaMIT/IBM-AML-HI-Small)",
    "rows": int(stats_row.n), "dropped_bad_timestamp": int(dropped_ts),
    "laundering": int(stats_row.n_pos), "laundering_rate": int(stats_row.n_pos) / int(stats_row.n),
    "period": [str(stats_row.t_min), str(stats_row.t_max)],
    "distinct_senders": int(stats_row.n_senders), "distinct_dests": int(stats_row.n_dests),
    "self_loops_sender_eq_dest": int(stats_row.n_self_loops),
    "top_currencies": currencies, "top_formats": formats,
    "pattern_attempts": pattern_stats,
    "features_used": FEATURES,
    "features_dropped": ["nb_pays_30j", "pays_risque", "age_compte_jours"],
    "split_method": "quantiles temporels 70/85 % des lignes (par date) ; queues de motifs 09-11..18 incluses dans le test",
    "daily_counts": daily,
    "splits_temporal_70_15_15": splits,
    "gbt_params": {"maxIter": 30, "maxDepth": 5, "seed": 42, "class_weight_pos": (total - pos) / pos},
    "metrics_test": metrics,
    "feature_importances": importances,
}
os.makedirs(os.path.dirname(os.path.abspath(OUT)), exist_ok=True)
with open(OUT, "w", encoding="utf-8") as fh:
    json.dump(results, fh, ensure_ascii=False, indent=1)
print(json.dumps(results, ensure_ascii=False))
spark.stop()
