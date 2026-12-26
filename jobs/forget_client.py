"""Right to be forgotten:  python forget_client.py CL0000042
Erases the analytical copies only. Stop the producer and the stream first."""
import os
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

import common as c

client = sys.argv[1]
spark = c.get_spark("forget")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
accounts = [r.id_compte for r in spark.read.option("header", True).csv(f"{c.RAW}/comptes.csv")
            .filter(F.col("id_client") == client).collect()]
if not accounts:
    sys.exit("unknown client")


def h(value):
    return spark.range(1).select(F.sha2(F.lit(os.environ["HASH_SALT"] + value), 256)).first()[0]


client_hash, hashes = h(client), [h(a) for a in accounts]


def purge(name, condition):
    if c.exists(spark, name):
        table = DeltaTable.forPath(spark, c.path(name))
        table.delete(condition)
        table.vacuum(0)     # without this, old versions still hold the data
        print("purged", name)


purge("bronze/tx_batch", F.col("id_compte_source").isin(accounts) | F.col("id_compte_dest").isin(accounts))
purge("bronze/tx_stream", F.col("value").rlike("|".join(accounts)))
for name in ["silver/tx_batch", "silver/tx_stream", "quarantine/tx_batch"]:
    purge(name, F.col("compte_hash").isin(hashes) | F.col("compte_dest_hash").isin(hashes))
for name in ["gold/features_ml", "gold/alertes_batch", "gold/alertes_stream"]:
    purge(name, F.col("compte_hash").isin(hashes))
purge("gold/risque_client", F.col("client_hash") == client_hash)

marks = ",".join(["%s"] * len(hashes))
c.mysql_execute(f"DELETE FROM alertes WHERE compte_hash IN ({marks})", [tuple(hashes)])
c.mysql_execute("DELETE FROM risque_client WHERE client_hash = %s", [(client_hash,)])
print("Analytical copies erased. banque.transactions is NOT touched: it is the bank's system of record, "
      "and Moroccan law 43-05 (art. 7) requires keeping transaction records for 10 years. "
      "Still to do by hand: the CSV files in data/ ; Kafka messages expire after 72 h.")
spark.stop()
