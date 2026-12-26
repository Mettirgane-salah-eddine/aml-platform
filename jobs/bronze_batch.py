"""Task 1 (ingest): raw CSV -> Bronze, unchanged, + ingestion timestamp and source."""
from pyspark.sql import functions as F

import common as c

spark = c.get_spark("bronze_batch")
FILE = "historique_transactions.csv"

already = (c.exists(spark, "bronze/tx_batch")
           and c.read(spark, "bronze/tx_batch").filter(F.col("fichier") == FILE).limit(1).count() > 0)
if already:
    print(f"{FILE} already ingested, nothing to do")
else:
    df = (spark.read.option("header", True).csv(f"{c.RAW}/{FILE}")      # everything stays a string
          .withColumn("ingestion_ts", F.current_timestamp())
          .withColumn("source", F.lit("batch"))
          .withColumn("fichier", F.lit(FILE)))
    c.append(df, "bronze/tx_batch")
    print("bronze rows:", df.count())
spark.stop()
