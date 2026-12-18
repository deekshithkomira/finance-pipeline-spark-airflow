"""
Extract from the operational database into the data lake's bronze layer (incremental, over JDBC).

For each table, read only rows whose LAST_UPDATE_DATE is after the last successful watermark and no later
than the end of the run date, then append them to lake/bronze/<table>/run_date=<date>/. The new watermark
is saved only after every table lands, so a failed run is simply re-run and picks up the same window.

Large tables are read in parallel: Spark splits the read into ranges of the primary key.

    spark-submit jobs/extract_oltp.py --run-date 2026-06-30          # incremental
    spark-submit jobs/extract_oltp.py --run-date 2026-06-30 --full   # reset watermarks, reload everything
Connection: OLTP_JDBC_URL (default jdbc:postgresql://localhost:5433/fusion_oltp), OLTP_USER, OLTP_PASSWORD
"""
import argparse
import json
import os
from datetime import date, timedelta

from pyspark.sql import functions as F

from common import LAKE, TABLES, Metrics, path, spark

URL = os.environ.get("OLTP_JDBC_URL", "jdbc:postgresql://localhost:5433/fusion_oltp")
PROPS = {"user": os.environ.get("OLTP_USER", "finance"), "password": os.environ.get("OLTP_PASSWORD", ""),
         "driver": "org.postgresql.Driver", "fetchsize": "20000"}
STATE = os.path.join(LAKE, "_state", "watermarks.json")
EPOCH = "1900-01-01 00:00:00"
# big tables get a parallel read split on this numeric key
SPLIT = {"GL_JE_LINES": "je_header_id", "GL_JE_HEADERS": "je_header_id", "AP_INVOICES_ALL": "invoice_id",
         "RA_CUSTOMER_TRX_ALL": "customer_trx_id", "AR_CASH_RECEIPTS_ALL": "cash_receipt_id",
         "AR_RECEIVABLE_APPLICATIONS_ALL": "receivable_application_id",
         "AP_INVOICE_PAYMENTS_ALL": "invoice_payment_id", "CE_STATEMENT_LINES": "statement_line_id"}


def load_state():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def save_state(state):
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    tmp = STATE + ".tmp"
    json.dump(state, open(tmp, "w"), indent=2)
    os.replace(tmp, STATE)  # atomic: never a half-written watermark file


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-date", required=True)
    ap.add_argument("--full", action="store_true")
    ap.add_argument("--partitions", type=int, default=8)
    a = ap.parse_args()
    m = Metrics("extract_oltp", a.run_date)
    s = spark("finance-extract-oltp")
    state = {} if a.full else load_state()
    upper = f"{date.fromisoformat(a.run_date) + timedelta(days=1)} 00:00:00"
    new_state, total = dict(state), 0

    with m.timed("job"):
        for t in TABLES:
            lo = state.get(t, EPOCH)
            where = f"last_update_date > TIMESTAMP '{lo}' AND last_update_date < TIMESTAMP '{upper}'"
            src = f"(SELECT * FROM fusion.{t.lower()} WHERE {where}) AS src"
            if t in SPLIT:
                key = SPLIT[t]
                b = s.read.jdbc(URL, f"(SELECT MIN({key}) AS lo, MAX({key}) AS hi, COUNT(*) AS n "
                                     f"FROM fusion.{t.lower()} WHERE {where}) AS b", properties=PROPS).first()
                if not b["n"]:
                    df = s.read.jdbc(URL, src, properties=PROPS)
                else:
                    df = s.read.jdbc(URL, src, column=key, lowerBound=int(b["lo"]), upperBound=int(b["hi"]) + 1,
                                     numPartitions=a.partitions, properties=PROPS)
            else:
                df = s.read.jdbc(URL, src, properties=PROPS)

            # bronze keeps everything as text, with Fusion's upper-case column names, like a raw extract file
            df = df.select(*[F.col(c).cast("string").alias(c.upper()) for c in df.columns])
            df = (df.withColumn("_source_file", F.lit(f"jdbc:fusion.{t.lower()}"))
                    .withColumn("_ingested_at", F.current_timestamp())
                    .withColumn("run_date", F.lit(a.run_date)))
            df.cache()
            n = df.count()
            if n:
                hi = df.agg(F.max("LAST_UPDATE_DATE")).first()[0]
                (df.write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
                   .partitionBy("run_date").parquet(path("bronze", t)))
                new_state[t] = str(hi)[:19]
            df.unpersist()
            total += n
            m.gauge("extract.rows", n, tags=[f"table:{t.lower()}", f"mode:{'full' if a.full or t not in state else 'incremental'}"])
            print(f"extract {t:32} {n:>10,} rows  (after {lo})")
        save_state(new_state)
        m.gauge("extract.rows_total", total)
        tx = [v for k, v in new_state.items() if k in SPLIT]  # transactional tables only
        lag_h = (date.fromisoformat(a.run_date) - date.fromisoformat(min(tx)[:10])).days * 24 if tx else 0
        m.gauge("extract.oldest_watermark_lag_hours", lag_h)
    s.stop()


if __name__ == "__main__":
    main()
