"""
Bronze layer: land the raw Oracle Fusion-style CSV extracts as Parquet, unchanged.

Every column stays text so nothing is lost or silently converted; two audit columns are added
(_source_file, _ingested_at). Each run writes its own run_date partition, so a rerun replaces
only that day and history is kept.

    spark-submit jobs/ingest_bronze.py --run-date 2026-06-30
"""
import argparse
import os

from pyspark.sql import functions as F

from common import LANDING, TABLES, Metrics, path, spark


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-date", required=True)
    a = ap.parse_args()

    m = Metrics("ingest_bronze", a.run_date)
    s = spark("finance-ingest-bronze")
    src = os.path.join(LANDING, a.run_date)
    with m.timed("job"):
        missing = [t for t in TABLES if not os.path.exists(os.path.join(src, f"{t}.csv"))]
        if missing:
            m.event("Finance extract incomplete", f"Missing files for {a.run_date}: {missing}", "error")
            raise SystemExit(f"Missing extracts: {missing}")
        for t in TABLES:
            df = (s.read.option("header", True).option("inferSchema", False)
                  .csv(os.path.join(src, f"{t}.csv"))
                  .withColumn("_source_file", F.lit(f"{t}.csv"))
                  .withColumn("_ingested_at", F.current_timestamp())
                  .withColumn("run_date", F.lit(a.run_date)))
            (df.write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
               .partitionBy("run_date").parquet(path("bronze", t)))
            n = df.count()
            m.gauge("bronze.rows", n, tags=[f"table:{t.lower()}"])
            print(f"bronze {t}: {n:,} rows")
    s.stop()


if __name__ == "__main__":
    main()
