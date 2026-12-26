"""Task 3 (aggregate): Silver -> Gold features_ml + analytical cube (Spark SQL CUBE)."""
from pyspark.sql import functions as F

import common as c
from features import FEATURES, build_features

spark = c.get_spark("gold")
silver = c.read_silver(spark)

features = build_features(spark, silver).select(
    "id_transaction", "date_transaction", "compte_hash", "client_hash", "pays_dest",
    "source", "suspect", *FEATURES)
c.overwrite(features, "gold/features_ml")

silver.createOrReplaceTempView("silver")
cube = spark.sql("""
  SELECT CASE WHEN grouping(mois)=1      THEN 'ALL' ELSE mois END      AS mois,
         CASE WHEN grouping(pays_dest)=1 THEN 'ALL' ELSE pays_dest END AS pays_dest,
         CASE WHEN grouping(canal)=1     THEN 'ALL' ELSE canal END     AS canal,
         CASE WHEN grouping(source)=1    THEN 'ALL' ELSE source END    AS source,
         count(*) AS nb_tx, round(sum(montant_eur), 2) AS volume_eur
  FROM (SELECT date_format(date_transaction, 'yyyy-MM') AS mois, * FROM silver)
  GROUP BY CUBE (mois, pays_dest, canal, source)
""")
cube = cube.withColumn("built_at", F.current_timestamp())
c.overwrite(cube, "gold/volume_pays")
c.mysql_execute("DELETE FROM volume_pays")
c.to_mysql(cube, "volume_pays")
print("features rows:", features.count(), "| cube rows:", cube.count())
spark.stop()
