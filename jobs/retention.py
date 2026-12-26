"""Retention: Bronze 30 days, Silver 13 months, Gold 26 months (accumulating tables).
The MySQL serving DB follows the same windows so pseudonymised alerts and metrics
do not live forever. `risque_client` and `volume_pays` are fully overwritten every
night, so they need no purge rule. Stop the stream first."""
from delta.tables import DeltaTable

import common as c

RULES = {
    "bronze/tx_batch": "ingestion_ts < current_timestamp() - INTERVAL 30 DAYS",
    "bronze/tx_stream": "ingestion_ts < current_timestamp() - INTERVAL 30 DAYS",
    "silver/tx_batch": "date_transaction < add_months(current_date(), -13)",
    "silver/tx_stream": "date_transaction < add_months(current_date(), -13)",
    # null dates (the rows that failed validation) must not escape retention
    "quarantine/tx_batch": "date_transaction IS NULL OR date_transaction < add_months(current_date(), -13)",
    "gold/features_ml": "date_transaction < add_months(current_date(), -26)",
    "gold/alertes_batch": "date_transaction < add_months(current_date(), -26)",
    "gold/alertes_stream": "date_transaction < add_months(current_date(), -26)",
}

spark = c.get_spark("retention")
for name, condition in RULES.items():
    if c.exists(spark, name):
        table = DeltaTable.forPath(spark, c.path(name))
        table.delete(condition)
        try:
            spark.sql(f"OPTIMIZE delta.`{c.path(name)}`")   # merge small files BEFORE vacuum
        except Exception as e:
            print("optimize skipped:", name, e)
        table.vacuum()      # physically removes old files after Delta's default 7 days
        print("applied:", name)

# serving database: same windows (Grafana/Superset must not keep personal data forever)
c.mysql_execute("DELETE FROM alertes WHERE source = 'stream' AND created_at < NOW() - INTERVAL 26 MONTH")
c.mysql_execute("DELETE FROM stream_metrics WHERE ts < NOW() - INTERVAL 30 DAY")
print("applied: aml_serving retention")
spark.stop()
