"""Shared helpers: Spark session, Delta reads/writes, parsing, pseudonymisation, MySQL."""
import glob
import os
import shutil
import time

import pymysql
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LAKE = os.getenv("LAKE", "/data/lake")
RAW = os.getenv("RAW", "/data/raw")
RATES_TO_EUR = {"EUR": 1.0, "USD": 0.92, "GBP": 1.17, "MAD": 0.092}   # fixed demo rates
HIGH_RISK = ["IR", "KP", "MM"]      # FATF "call for action" list, 30 October 2026


def path(name):
    return f"{LAKE}/{name}"


def _newest_mtime(root):
    """Newest file mtime, falling back to the directory's own mtime when empty
    (an empty dir is a just-created session dir, not an old one)."""
    newest = os.path.getmtime(root)
    for dirpath, _dirs, files in os.walk(root):
        for f in files:
            try:
                newest = max(newest, os.path.getmtime(os.path.join(dirpath, f)))
            except OSError:
                pass
    return newest


def cleanup_spark_tmp():
    """Spark leaves per-session dirs (spark-*, blockmgr-*) in spark.local.dir forever.
    Purge only dirs whose newest content is 7 days old: a live session can be idle
    for hours (the stream waits for Kafka), so short cutoffs once deleted dirs
    under a running BlockManager (NoSuchFileException). Empty dirs count as fresh."""
    local_dir = os.getenv("SPARK_LOCAL_DIR", "/data/lake/spark-tmp")
    os.makedirs(local_dir, exist_ok=True)
    cutoff = time.time() - 7 * 86400
    removed = 0
    for pattern in ("spark-*", "blockmgr-*"):
        for d in glob.glob(os.path.join(local_dir, pattern)):
            try:
                if _newest_mtime(d) < cutoff:
                    shutil.rmtree(d, ignore_errors=True)
                    removed += 1
            except OSError:
                pass
    if removed:
        print(f"spark tmp cleanup: removed {removed} idle dirs in {local_dir}", flush=True)


def get_spark(app, kafka=False):
    cleanup_spark_tmp()
    from delta import configure_spark_with_delta_pip
    builder = (SparkSession.builder.appName(app).master("local[2]")
               .config("spark.driver.memory", os.getenv("SPARK_MEM", "2g"))
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.local.dir", os.getenv("SPARK_LOCAL_DIR", "/data/lake/spark-tmp"))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    extra = ["org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"] if kafka else []
    return configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()


# ---- Delta helpers (every Delta call goes through here) ----
def exists(spark, name):
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, path(name))


def read(spark, name):
    return spark.read.format("delta").load(path(name))


def append(df, name):
    df.write.format("delta").mode("append").save(path(name))


def overwrite(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path(name))


def insert_new(spark, df, name, key="id_transaction"):
    """Insert only rows whose key is not there yet (safe to run twice)."""
    from delta.tables import DeltaTable
    if not exists(spark, name):
        append(df, name)
        return
    (DeltaTable.forPath(spark, path(name)).alias("t")
     .merge(df.alias("s"), f"t.{key} = s.{key}")
     .whenNotMatchedInsertAll().execute())


# ---- Transformations shared by batch and stream ----
def pseudonymise(col):
    return F.sha2(F.concat(F.lit(os.environ["HASH_SALT"]), F.col(col)), 256)


def to_silver(spark, df):
    """Typed, deduplicated, pseudonymised. `df` has the raw column names."""
    accounts = spark.read.option("header", True).csv(f"{RAW}/comptes.csv")
    rates = F.create_map(*[F.lit(x) for pair in RATES_TO_EUR.items() for x in pair])
    typed = (df.withColumn("id_transaction", F.col("id_transaction").cast("long"))
             .withColumn("date_transaction", F.col("date_transaction").cast("timestamp"))
             .withColumn("montant", F.col("montant").cast("double"))
             .dropDuplicates(["id_transaction"]))
    return (typed.join(accounts, typed.id_compte_source == accounts.id_compte, "left")
            .select("id_transaction", "date_transaction",
                    pseudonymise("id_compte_source").alias("compte_hash"),
                    pseudonymise("id_compte_dest").alias("compte_dest_hash"),
                    pseudonymise("id_client").alias("client_hash"),
                    F.to_date("date_ouverture").alias("date_ouverture"),
                    "montant", "devise",
                    F.round(F.col("montant") * rates[F.col("devise")], 2).alias("montant_eur"),
                    "pays_source", "pays_dest", "canal", "statut",
                    F.col("suspect").cast("int").alias("suspect"), "source"))


def valid_rows():
    return (F.col("id_transaction").isNotNull() & F.col("date_transaction").isNotNull()
            & (F.col("montant") > 0) & F.col("devise").isin(*RATES_TO_EUR))


def motif_expr():
    """Human-readable motive for an alert, derived from the feature columns.
    First match wins, ordered by specificity: FATF country, structuring,
    burst, round trip, unusual amount, round amount, fallback."""
    return (F.when(F.col("pays_risque") == 1, "Pays à risque")
            .when(F.col("sous_seuil") == 1, "Structuration")
            .when(F.col("nb_10min") >= 5, "Vélocité")
            .when(F.col("aller_retour") == 1, "Aller-retour")
            .when(F.col("ratio_moy_30j") >= 3, "Montant inhabituel")
            .when(F.col("montant_rond") == 1, "Montant rond")
            .otherwise("Profil à risque"))


def read_silver(spark):
    """Lambda reconciliation: batch and stream tables, one row per id, batch wins."""
    df = None
    for name in ["silver/tx_batch", "silver/tx_stream"]:
        if exists(spark, name):
            part = read(spark, name)
            df = part if df is None else df.unionByName(part)
    if df is None:
        raise RuntimeError("Silver is empty: run bronze_batch.py then silver.py")
    return df.orderBy("source").dropDuplicates(["id_transaction"])


# ---- MySQL serving database (read by Superset and Grafana) ----
def mysql_execute(sql, rows=None):
    conn = pymysql.connect(host="mysql", user="app", password=os.environ["APP_PASSWORD"],
                           database="aml_serving", autocommit=True)
    try:
        with conn.cursor() as cur:
            if rows is None:
                cur.execute(sql)
            elif rows:
                cur.executemany(sql, rows)
    finally:
        conn.close()


def to_mysql(df, table, verb="INSERT"):
    """Small result sets only (aggregates and alerts)."""
    cols = df.columns
    rows = [tuple(r) for r in df.collect()]
    marks = ",".join(["%s"] * len(cols))
    mysql_execute(f"{verb} INTO {table} ({','.join(cols)}) VALUES ({marks})", rows)
