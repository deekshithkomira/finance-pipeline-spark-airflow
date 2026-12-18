"""
Data quality gate between silver and gold.

Runs integrity checks on the silver tables, writes the results to lake/dq/run_date=..., sends one
metric per check to Datadog, and exits non-zero if any error-level check fails. In Airflow that
failure stops the DAG before any report is built from bad data.

    spark-submit jobs/data_quality.py --run-date 2026-06-30
"""
import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import LAKE, TABLES, Metrics, path, spark


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-date", required=True)
    ap.add_argument("--max-quarantine-pct", type=float, default=0.5)
    a = ap.parse_args()
    m = Metrics("data_quality", a.run_date)
    s = spark("finance-data-quality")
    t = lambda name: s.read.parquet(path("silver", name))

    with m.timed("job"):
        lines, heads, ccid = t("GL_JE_LINES"), t("GL_JE_HEADERS"), t("GL_CODE_COMBINATIONS")
        inv, pay, chk, sup = t("AP_INVOICES_ALL"), t("AP_INVOICE_PAYMENTS_ALL"), t("AP_CHECKS_ALL"), t("POZ_SUPPLIERS")
        trx, cust, app = t("RA_CUSTOMER_TRX_ALL"), t("HZ_CUST_ACCOUNTS"), t("AR_RECEIVABLE_APPLICATIONS_ALL")
        sh, sl, per = t("CE_STATEMENT_HEADERS"), t("CE_STATEMENT_LINES"), t("GL_PERIODS")

        lag = Window.orderBy("statement_date")
        checks = [
            ("gl_lines_valid_account", "error", lines.join(ccid, "ccid", "left_anti").count()),
            ("gl_lines_have_header", "error", lines.join(heads, "je_header_id", "left_anti").count()),
            ("gl_journals_balance", "error",
             lines.groupBy("je_header_id").agg(F.sum("dr").alias("d"), F.sum("cr").alias("c"))
                  .where("d <> c").count()),
            ("gl_header_totals_match_lines", "error",
             lines.groupBy("je_header_id").agg(F.sum("dr").alias("d")).join(heads, "je_header_id")
                  .where("d <> total_dr").count()),
            ("gl_dates_in_defined_period", "error",
             lines.join(per, (lines.effective_date >= per.start_date) & (lines.effective_date <= per.end_date),
                        "left_anti").count()),
            ("ap_invoices_valid_supplier", "error", inv.join(sup, "vendor_id", "left_anti").count()),
            ("ap_invoice_amount_positive", "error", inv.where("invoice_amount <= 0").count()),
            ("ap_payments_not_over_invoice", "error",
             pay.groupBy("invoice_id").agg(F.sum("amount").alias("p")).join(inv, "invoice_id")
                .where("p > invoice_amount").count()),
            ("ap_payment_lines_sum_to_payment", "error",
             pay.groupBy("check_id").agg(F.sum("amount").alias("p")).join(chk, "check_id")
                .where("p <> amount").count()),
            ("ar_trx_valid_customer", "error", trx.join(cust, "customer_id", "left_anti").count()),
            ("ar_applied_not_over_invoice", "error",
             app.where("status = 'APP'").groupBy("customer_trx_id").agg(F.sum("amount_applied").alias("a"))
                .join(trx, "customer_trx_id").where("a > amount").count()),
            ("bank_statements_chain", "error",
             sh.withColumn("prior", F.lag("closing_balance").over(lag))
               .where("prior IS NOT NULL AND prior <> opening_balance").count()),
            ("bank_lines_sum_to_closing", "error",
             sl.groupBy("statement_header_id").agg(F.sum("amount").alias("a")).join(sh, "statement_header_id")
               .where("opening_balance + a <> closing_balance").count()),
            ("bank_lines_have_reference", "warn", sl.where("reference IS NULL OR reference = ''").count()),
        ]

        # quarantine rate across all tables
        q = sum(s.read.parquet(path("quarantine", n)).count() for n in TABLES)
        total = sum(s.read.parquet(path("silver", n)).count() for n in TABLES)
        pct = 100.0 * q / max(total, 1)
        checks.append(("quarantine_rate_pct_over_limit", "error", int(pct > a.max_quarantine_pct)))

        rows = [(name, sev, int(n), "fail" if n else "pass", a.run_date) for name, sev, n in checks]
        df = s.createDataFrame(rows, "check_name string, severity string, failed_rows long, status string, run_date string")
        df.write.mode("overwrite").option("partitionOverwriteMode", "dynamic").partitionBy("run_date").parquet(f"{LAKE}/dq")
        for name, sev, n, status, _ in rows:
            m.gauge("dq.failed_rows", n, tags=[f"check:{name}", f"severity:{sev}"])
            print(f"{status.upper():4}  {sev:5}  {name}: {n}")
        failed = [r[0] for r in rows if r[1] == "error" and r[2] > 0]
        m.gauge("dq.checks_failed", len(failed))
        if failed:
            m.event("Finance pipeline stopped at data quality gate", f"Failed checks: {failed}", "error")
            raise SystemExit(f"Data quality gate failed: {failed}")
    s.stop()


if __name__ == "__main__":
    main()
