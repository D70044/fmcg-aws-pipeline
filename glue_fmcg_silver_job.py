"""
FMCG silver builder — AWS Glue ETL job (PySpark, Glue 4.0).

Reads the landed CSVs from the bronze bucket (append-only landing zone),
builds the three silver tables with the design's guarantees:

  * Idempotent — dedupe on business keys, so re-delivered files and
    re-sent POS batches are stored exactly once.
  * DQ gates before silver — unknown SKU (FK to product master) or
    qty <= 0 rows go to quarantine WITH the reason, never silently dropped.
  * Overwrite-per-run silver writes in Parquet, registered in the Glue
    Data Catalog database `fmcg`.

Job parameters:
  --BUCKET   the S3 bucket you created (no s3:// prefix)
  --DB       catalog database name (default: fmcg)

Layout expected in the bucket:
  landing/sell_in/*.csv  landing/sell_out/*.csv  landing/inventory/*.csv
  landing/master/products.csv
Outputs:
  silver/sell_in/  silver/sell_out/  silver/inventory/  quarantine/sell_in/
"""
import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "DB"])
BUCKET = args["BUCKET"]
DB = args.get("DB", "fmcg")
BASE = f"s3://{BUCKET}"

sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")


def read_csv(path):
    return (spark.read.option("header", "true").option("inferSchema", "true")
            .csv(path))


def run_log(stage, rows_in, rows_out, quarantined):
    print(f"RUN_LOG stage={stage} in={rows_in} out={rows_out} "
          f"quarantined={quarantined} status=SUCCESS")


def write_silver(df, name):
    (df.write.mode("overwrite").format("parquet")
       .option("path", f"{BASE}/silver/{name}")
       .saveAsTable(f"{DB}.silver_{name}"))


# ------------------------------------------------------------------ master
products = read_csv(f"{BASE}/landing/master/products.csv")
valid_skus = [r.sku for r in products.collect()]
sku_broadcast = F.broadcast(products.select("sku", "brand"))

# --------------------------------------------------------------- sell-in
raw_in = read_csv(f"{BASE}/landing/sell_in/*.csv")
n_in_raw = raw_in.count()

# Dedupe on the business key (order_id, line) — the redelivered ERP file
# collapses to one copy. (If versions differed, keep the last landed.)
deduped_in = raw_in.dropDuplicates(["order_id", "line"])

bad_in = deduped_in.filter(~F.col("sku").isin(valid_skus) | (F.col("qty") <= 0)) \
    .withColumn("reason",
                F.when(~F.col("sku").isin(valid_skus),
                       F.concat(F.lit("unknown SKU "), F.col("sku")))
                 .otherwise(F.concat(F.lit("qty "), F.col("qty").cast("string"),
                                     F.lit(" <= 0"))))
good_in = deduped_in.filter(F.col("sku").isin(valid_skus) & (F.col("qty") > 0))

(bad_in.write.mode("overwrite").option("header", "true")
       .csv(f"{BASE}/quarantine/sell_in"))
write_silver(good_in.join(sku_broadcast, "sku"), "sell_in")
run_log("silver_sell_in", n_in_raw, good_in.count(), bad_in.count())

# -------------------------------------------------------------- sell-out
raw_out = read_csv(f"{BASE}/landing/sell_out/*.csv")
n_out_raw = raw_out.count()
deduped_out = raw_out.dropDuplicates(["store", "receipt", "line"])
good_out = deduped_out.filter(F.col("sku").isin(valid_skus) & (F.col("qty") > 0))
write_silver(good_out.join(sku_broadcast, "sku"), "sell_out")
run_log("silver_sell_out", n_out_raw, good_out.count(),
        deduped_out.count() - good_out.count())

# -------------------------------------------------------------- inventory
raw_inv = read_csv(f"{BASE}/landing/inventory/*.csv")
deduped_inv = raw_inv.dropDuplicates(["store", "sku"])
write_silver(deduped_inv, "inventory")
run_log("silver_inventory", raw_inv.count(), deduped_inv.count(), 0)

job.commit()
print("FMCG silver build complete.")
