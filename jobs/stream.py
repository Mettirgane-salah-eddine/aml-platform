"""Speed path: Kafka (Debezium) -> Bronze -> Silver -> score -> alerts."""
import json
import os
from datetime import timedelta

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

import common as c
from features import build_features

AFTER = ("id_transaction LONG, date_transaction LONG, id_compte_source STRING, id_compte_dest STRING, "
         "montant DOUBLE, devise STRING, pays_source STRING, pays_dest STRING, canal STRING, statut STRING")
SCHEMA = f"op STRING, ts_ms LONG, after STRUCT<{AFTER}>"


def load_model():
    if not os.path.exists(c.path("models/aml_threshold.json")):
        return None, None
    with open(c.path("models/aml_threshold.json")) as f:
        threshold = json.load(f)["threshold"]
    return PipelineModel.load(c.path("models/aml")), threshold


def parse(spark, raw):
    """Debezium JSON -> raw columns -> Silver format. Only inserts ('c') and snapshot rows ('r')."""
    rows = (raw.select(F.from_json("value", SCHEMA).alias("e"))
            .filter("e.op IN ('c', 'r')").select("e.after.*")
            .withColumn("date_transaction", F.timestamp_millis("date_transaction"))   # DATETIME(3) = epoch ms
            .withColumn("suspect", F.lit(None).cast("int"))
            .withColumn("source", F.lit("stream")))
    return c.to_silver(spark, rows)


def cleanup_spark_tmp():
    # kept for compatibility with the __main__ entry point; the actual
    # session-wide cleanup runs inside common.get_spark()
    c.cleanup_spark_tmp()


def existing_ids(spark, name):
    if not c.exists(spark, name):
        return set()
    return {r.id_transaction for r in c.read(spark, name).select("id_transaction").collect()}


def process(raw, batch_id):
    spark = raw.sparkSession
    # deletes are never copied into the lake (right to be forgotten)
    raw = raw.filter("get_json_object(value, '$.op') IN ('c', 'r')").cache()
    n_events = raw.count()
    if n_events == 0:
        # heartbeat: a metrics row every trigger proves the stream is alive (vs flatline = dead)
        c.mysql_execute("INSERT INTO stream_metrics (ts, nb_events, nb_alerts) VALUES (UTC_TIMESTAMP(), 0, 0)")
        print(f"batch {batch_id}: heartbeat (idling)", flush=True)
        spark.catalog.clearCache()
        return
    c.append(raw, "bronze/tx_stream")

    new = parse(spark, raw).filter(c.valid_rows()).cache()
    # dedup-aware metric: only transactions actually inserted into Silver count
    # (replays after a restart must not recount already-known events/alerts)
    nb_events = len({r.id_transaction for r in new.select("id_transaction").collect()}
                    - existing_ids(spark, "silver/tx_stream"))
    c.insert_new(spark, new, "silver/tx_stream")

    n_alerts = 0
    model, threshold = load_model()
    if model is None:
        print("MODEL ABSENT — scoring disabled (run train.py first; "
              "these transactions are checkpointed and will NOT be rescored)", flush=True)
    first = new.agg(F.min("date_transaction")).first()[0]
    if model is not None and first is not None:
        # 31 days of history for the accounts in this micro-batch, then the SAME features as training
        keys = new.select(F.col("compte_hash").alias("k")).union(new.select("compte_dest_hash")).distinct()
        history = (c.read_silver(spark)
                   .filter(F.col("date_transaction") >= F.lit(first - timedelta(days=31)))
                   .join(F.broadcast(keys), (F.col("compte_hash") == F.col("k")), "left_semi"))
        feats = build_features(spark, history).join(new.select("id_transaction"), "id_transaction", "left_semi")
        alerts = (model.transform(feats)
                  .withColumn("score", vector_to_array("probability")[1])
                  .filter(F.col("score") >= threshold)
                  .select("id_transaction", "source", "date_transaction", "compte_hash",
                          "montant_eur", "pays_dest", c.motif_expr().alias("motif"), "score",
                          F.current_timestamp().alias("created_at"))
                  .cache())
        alert_ids = {r.id_transaction for r in alerts.select("id_transaction").collect()}
        n_alerts = len(alert_ids - existing_ids(spark, "gold/alertes_stream"))
        if alerts.count():
            c.insert_new(spark, alerts, "gold/alertes_stream")
            c.to_mysql(alerts, "alertes", verb="REPLACE")
    c.mysql_execute("INSERT INTO stream_metrics (ts, nb_events, nb_alerts) VALUES (UTC_TIMESTAMP(), %s, %s)",
                    [(nb_events, n_alerts)])
    print(f"batch {batch_id}: {n_events} events, {n_alerts} alerts", flush=True)
    spark.catalog.clearCache()


if __name__ == "__main__":
    cleanup_spark_tmp()
    spark = c.get_spark("stream", kafka=True)
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", "kafka:9092")
              .option("subscribe", "aml.banque.transactions")
              .option("startingOffsets", "earliest")
              .option("failOnDataLoss", "false")
              .load()
              .selectExpr("CAST(value AS STRING) AS value", "timestamp AS kafka_ts")
              .filter("value IS NOT NULL")
              .withColumn("ingestion_ts", F.current_timestamp())
              .withColumn("source", F.lit("stream")))
    (source.writeStream.foreachBatch(process)
     .option("checkpointLocation", c.path("checkpoints/stream"))
     .trigger(processingTime="30 seconds")
     .start().awaitTermination())
