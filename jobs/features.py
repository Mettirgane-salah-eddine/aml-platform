"""Feature engineering with Spark SQL windows. Used by BOTH training and streaming.
Every window looks only at the past (and the current row), so there is no leakage."""
import common as c

FEATURES = ["montant_eur", "ratio_moy_30j", "nb_24h", "nb_10min", "nb_pays_30j", "pays_risque",
            "montant_rond", "sous_seuil", "age_compte_jours", "aller_retour"]

HIGH = ",".join(f"'{x}'" for x in c.HIGH_RISK)

SQL = f"""
WITH base AS (
  SELECT *, unix_timestamp(date_transaction) AS ts FROM tx
),
win AS (
  SELECT *,
    avg(montant_eur) OVER (PARTITION BY compte_hash ORDER BY ts RANGE BETWEEN 2592000 PRECEDING AND 1 PRECEDING) AS moy_30j,
    count(*)         OVER (PARTITION BY compte_hash ORDER BY ts RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW) AS nb_24h,
    count(*)         OVER (PARTITION BY compte_hash ORDER BY ts RANGE BETWEEN 600 PRECEDING AND CURRENT ROW) AS nb_10min,
    size(collect_set(pays_dest) OVER (PARTITION BY compte_hash ORDER BY ts RANGE BETWEEN 2592000 PRECEDING AND CURRENT ROW)) AS nb_pays_30j
  FROM base
),
retour AS (   -- same amount went the other way during the previous 7 days
  SELECT DISTINCT a.id_transaction
  FROM base a JOIN base b
    ON a.compte_hash = b.compte_dest_hash AND a.compte_dest_hash = b.compte_hash
   AND abs(a.montant_eur - b.montant_eur) < 1
   AND b.ts < a.ts AND a.ts - b.ts <= 604800
)
SELECT w.*,
  coalesce(w.montant_eur / w.moy_30j, 1.0)                           AS ratio_moy_30j,
  CAST(w.pays_dest IN ({HIGH}) AS INT)                               AS pays_risque,
  CAST(w.montant_eur >= 1000 AND w.montant % 1000 = 0 AS INT)        AS montant_rond,
  CAST(w.montant_eur >= 9000 AND w.montant_eur < 10000 AS INT)       AS sous_seuil,
  coalesce(datediff(w.date_transaction, w.date_ouverture), 0)        AS age_compte_jours,
  CAST(r.id_transaction IS NOT NULL AS INT)                          AS aller_retour
FROM win w LEFT JOIN retour r ON w.id_transaction = r.id_transaction
"""


def build_features(spark, silver_df):
    silver_df.createOrReplaceTempView("tx")
    return spark.sql(SQL)
