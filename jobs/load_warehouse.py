"""
Load the data warehouse (star schema) from the data lake.

1. Build dimensions and facts from silver, and take the close reports from gold.
2. Write each table as Parquet to lake/warehouse_export/ (the files a Redshift COPY would read from S3).
3. Write each table over JDBC into the dw_stage schema.
4. Publish: in ONE database transaction, truncate each dw table and insert from stage, so reports and BI tools
   never see a half-loaded warehouse. A failure rolls everything back to the previous load.
5. Check: row counts in dw equal the DataFrame counts, and posted GL debits equal credits. Any mismatch fails the job.

    spark-submit jobs/load_warehouse.py --as-of 2026-06-30 --run-date 2026-06-30
Connection: DW_JDBC_URL (default jdbc:postgresql://localhost:5433/finance_dw), DW_USER, DW_PASSWORD
"""
import argparse
import os
import re

from pyspark.sql import functions as F

from common import LAKE, Metrics, path, spark

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
URL = os.environ.get("DW_JDBC_URL", "jdbc:postgresql://localhost:5433/finance_dw")
USER, PASSWORD = os.environ.get("DW_USER", "finance"), os.environ.get("DW_PASSWORD", "")
PROPS = {"user": USER, "password": PASSWORD, "driver": "org.postgresql.Driver", "batchsize": "20000"}


def date_key(c):
    return F.date_format(c, "yyyyMMdd").cast("int")


def pg_connect():
    import psycopg2
    m = re.match(r"jdbc:postgresql://([^:/]+):?(\d+)?/(\w+)", URL)
    return psycopg2.connect(host=m.group(1), port=m.group(2) or 5432, dbname=m.group(3), user=USER,
                            password=PASSWORD)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", required=True)
    ap.add_argument("--run-date", required=True)
    a = ap.parse_args()
    m = Metrics("load_warehouse", a.run_date)
    s = spark("finance-load-warehouse")
    t = lambda n: s.read.parquet(path("silver", n))
    g = lambda n: s.read.parquet(path("gold", n))
    as_of = F.to_date(F.lit(a.as_of))

    with m.timed("job"):
        con = pg_connect()
        with con, con.cursor() as cur:
            cur.execute(open(os.path.join(ROOT, "warehouse", "ddl_postgres.sql")).read())

        tables = {}
        tables["dim_date"] = (s.sql("SELECT explode(sequence(DATE '2026-01-01', DATE '2026-12-31')) AS full_date")
            .select(date_key(F.col("full_date")).alias("date_key"), "full_date",
                    F.year("full_date").alias("year"), F.quarter("full_date").alias("quarter"),
                    F.month("full_date").alias("month"), F.date_format("full_date", "MMMM").alias("month_name"),
                    F.concat(F.date_format("full_date", "MMM"), F.lit("-"), F.date_format("full_date", "yy")).alias("period_name"),
                    F.dayofweek("full_date").alias("day_of_week"),
                    F.dayofweek("full_date").isin(1, 7).alias("is_weekend"),
                    (F.last_day("full_date") == F.col("full_date")).alias("is_month_end")))
        ccid = t("GL_CODE_COMBINATIONS")
        tables["dim_account"] = ccid.select(
            F.col("ccid").alias("account_key"), "account", "cost_center", "account_string", "account_desc", "account_type",
            F.when(F.col("account_type") == "A", "Asset").when(F.col("account_type") == "L", "Liability")
             .when(F.col("account_type") == "O", "Equity").when(F.col("account_type") == "R", "Revenue")
             .otherwise("Expense").alias("account_class"),
            "cost_center_name")
        tables["dim_supplier"] = t("POZ_SUPPLIERS").select(
            F.col("vendor_id").alias("supplier_key"), F.col("vendor_name").alias("supplier_name"),
            "payment_method", "enabled_flag", "end_date_active")
        tables["dim_customer"] = t("HZ_CUST_ACCOUNTS").select(
            F.col("customer_id").alias("customer_key"), "customer_name", "customer_class")

        heads = t("GL_JE_HEADERS").select("je_header_id", "je_source", "je_category", F.col("status").alias("journal_status"))
        tables["fact_gl_journal_line"] = (t("GL_JE_LINES").join(F.broadcast(heads), "je_header_id")
            .select("je_header_id", "line_num", F.col("ccid").alias("account_key"), date_key(F.col("effective_date")).alias("date_key"),
                    "period_name", "je_source", "je_category", "journal_status",
                    F.col("dr").alias("debit"), F.col("cr").alias("credit"),
                    (F.col("dr") - F.col("cr")).cast("decimal(18,2)").alias("net_amount"), "reference"))

        pays = (t("AP_INVOICE_PAYMENTS_ALL").where(F.col("accounting_date") <= as_of).groupBy("invoice_id")
                .agg(F.sum("amount").alias("paid_amount"), F.max("accounting_date").alias("last_payment_date")))
        tables["fact_ap_invoice"] = (t("AP_INVOICES_ALL").where(F.col("gl_date") <= as_of).join(pays, "invoice_id", "left")
            .fillna(0, ["paid_amount"])
            .select("invoice_id", "invoice_num", F.col("vendor_id").alias("supplier_key"),
                    date_key(F.col("invoice_date")).alias("invoice_date_key"), date_key(F.col("gl_date")).alias("gl_date_key"),
                    date_key(F.col("due_date")).alias("due_date_key"), "invoice_amount",
                    F.col("paid_amount").cast("decimal(18,2)").alias("paid_amount"),
                    (F.col("invoice_amount") - F.col("paid_amount")).cast("decimal(18,2)").alias("open_amount"),
                    "last_payment_date",
                    F.when(F.col("paid_amount") >= F.col("invoice_amount"),
                           F.col("last_payment_date") <= F.col("due_date")).alias("paid_on_time"),
                    "accounting_status"))

        apps = (t("AR_RECEIVABLE_APPLICATIONS_ALL").where((F.col("status") == "APP") & (F.col("gl_date") <= as_of))
                .groupBy("customer_trx_id").agg(F.sum("amount_applied").alias("applied_amount"),
                                                F.max("gl_date").alias("last_receipt_date")))
        paid = F.col("applied_amount") >= F.col("amount")
        tables["fact_ar_invoice"] = (t("RA_CUSTOMER_TRX_ALL").where(F.col("gl_date") <= as_of).join(apps, "customer_trx_id", "left")
            .fillna(0, ["applied_amount"])
            .select("customer_trx_id", "trx_number", F.col("customer_id").alias("customer_key"),
                    date_key(F.col("gl_date")).alias("gl_date_key"), date_key(F.col("due_date")).alias("due_date_key"),
                    F.col("amount").alias("invoice_amount"), F.col("applied_amount").cast("decimal(18,2)").alias("applied_amount"),
                    (F.col("amount") - F.col("applied_amount")).cast("decimal(18,2)").alias("open_amount"),
                    "last_receipt_date",
                    F.when(paid, F.datediff("last_receipt_date", "gl_date")).alias("days_to_pay"),
                    F.when(paid, F.col("last_receipt_date") <= F.col("due_date")).alias("paid_on_time")))
        tables["fact_bank_line"] = t("CE_STATEMENT_LINES").where(F.col("booking_date") <= as_of).select(
            "statement_line_id", date_key(F.col("booking_date")).alias("date_key"), "amount", "trx_type", "reference")

        for name in ["trial_balance", "subledger_recon", "bank_rec", "exceptions", "kpis"]:
            tables[f"rpt_{name}"] = g(name)

        counts = {}
        for name, df in tables.items():
            df = df.cache()
            counts[name] = df.count()
            df.write.mode("overwrite").parquet(os.path.join(LAKE, "warehouse_export", name))
            df.write.jdbc(URL, f"dw_stage.{name}", mode="overwrite", properties=PROPS)
            print(f"staged {name:24} {counts[name]:>10,} rows")

        # publish atomically
        con = pg_connect()
        with con, con.cursor() as cur:
            for name, df in tables.items():
                cols = ", ".join(df.columns)
                cur.execute(f"TRUNCATE dw.{name}")
                cur.execute(f"INSERT INTO dw.{name} ({cols}) SELECT {cols} FROM dw_stage.{name}")
                cur.execute("INSERT INTO dw.load_audit (run_date, as_of, table_name, rows_loaded) VALUES (%s, %s, %s, %s)",
                            (a.run_date, a.as_of, name, counts[name]))
        # verify what landed
        with con, con.cursor() as cur:
            bad = []
            for name, n in counts.items():
                cur.execute(f"SELECT COUNT(*) FROM dw.{name}")
                got = cur.fetchone()[0]
                m.gauge("warehouse.rows", got, tags=[f"table:{name}"])
                if got != n:
                    bad.append(f"{name}: lake {n} vs warehouse {got}")
            cur.execute("SELECT COALESCE(SUM(net_amount), 0) FROM dw.fact_gl_journal_line WHERE journal_status = 'P'")
            gl_net = float(cur.fetchone()[0])
            m.gauge("warehouse.gl_posted_net", gl_net)
            if abs(gl_net) > 0.005:
                bad.append(f"posted GL in warehouse does not balance: {gl_net:.2f}")
        con.close()
        m.gauge("warehouse.load_mismatches", len(bad))
        if bad:
            m.event("Warehouse load check failed", "; ".join(bad), "error")
            raise SystemExit("Warehouse checks failed: " + "; ".join(bad))
        print(f"published {len(tables)} tables to dw; counts match lake; posted GL nets to {gl_net:.2f}")
    s.stop()


if __name__ == "__main__":
    main()
