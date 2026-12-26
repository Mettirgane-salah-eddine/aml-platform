"""Task 2 (clean): Bronze -> quality checks -> Silver. Bad rows go to quarantine."""
import sys

from pyspark.sql import functions as F

import common as c
from quality import validate

spark = c.get_spark("silver")
silver = c.to_silver(spark, c.read(spark, "bronze/tx_batch")).cache()

if not validate(silver):
    sys.exit("Quality gate failed: see quality_report.json")

ok = F.coalesce(c.valid_rows(), F.lit(False))
c.overwrite(silver.filter(~ok), "quarantine/tx_batch")
c.insert_new(spark, silver.filter(ok), "silver/tx_batch")
print("silver rows:", silver.filter(ok).count(), "| quarantined:", silver.filter(~ok).count())
spark.stop()
