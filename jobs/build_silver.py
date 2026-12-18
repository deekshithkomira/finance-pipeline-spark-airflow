"""
Silver layer: typed, cleaned, de-duplicated tables.

For each extract: rename Fusion columns to readable names, cast to the right types, and send any
row that fails a cast or is missing a required field to a quarantine table instead of dropping it
(so a bad row is visible and countable, never silently lost). Rows are de-duplicated on the primary key.

    spark-submit jobs/build_silver.py --run-date 2026-06-30
"""
import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import Metrics, path, spark

D = "decimal(18,2)"
# table: (primary key, [(source column, target column, type, required)])
SCHEMAS = {
    "GL_CODE_COMBINATIONS": ("ccid", [
        ("CODE_COMBINATION_ID", "ccid", "bigint", True), ("SEGMENT2", "cost_center", "string", True),
        ("SEGMENT3", "account", "string", True), ("CONCATENATED_SEGMENTS", "account_string", "string", True),
        ("ACCOUNT_TYPE", "account_type", "string", True), ("DESCRIPTION", "account_desc", "string", False),
        ("COST_CENTER_NAME", "cost_center_name", "string", False)]),
    "GL_PERIODS": ("period_name", [
        ("PERIOD_NAME", "period_name", "string", True), ("PERIOD_NUM", "period_num", "int", True),
        ("START_DATE", "start_date", "date", True), ("END_DATE", "end_date", "date", True),
        ("CLOSING_STATUS", "closing_status", "string", True)]),
    "GL_JE_HEADERS": ("je_header_id", [
        ("JE_HEADER_ID", "je_header_id", "bigint", True), ("JE_SOURCE", "je_source", "string", True),
        ("JE_CATEGORY", "je_category", "string", True), ("NAME", "je_name", "string", True),
        ("STATUS", "status", "string", True), ("PERIOD_NAME", "period_name", "string", True),
        ("DEFAULT_EFFECTIVE_DATE", "effective_date", "date", True),
        ("RUNNING_TOTAL_DR", "total_dr", D, True), ("RUNNING_TOTAL_CR", "total_cr", D, True)]),
    "GL_JE_LINES": (["je_header_id", "line_num"], [
        ("JE_HEADER_ID", "je_header_id", "bigint", True), ("JE_LINE_NUM", "line_num", "int", True),
        ("CODE_COMBINATION_ID", "ccid", "bigint", True), ("EFFECTIVE_DATE", "effective_date", "date", True),
        ("PERIOD_NAME", "period_name", "string", True),
        ("ACCOUNTED_DR", "dr", D, False), ("ACCOUNTED_CR", "cr", D, False),
        ("REFERENCE_1", "reference", "string", False)]),
    "POZ_SUPPLIERS": ("vendor_id", [
        ("VENDOR_ID", "vendor_id", "bigint", True), ("VENDOR_NAME", "vendor_name", "string", True),
        ("PAYMENT_METHOD_CODE", "payment_method", "string", False), ("ENABLED_FLAG", "enabled_flag", "string", True),
        ("END_DATE_ACTIVE", "end_date_active", "date", False)]),
    "AP_INVOICES_ALL": ("invoice_id", [
        ("INVOICE_ID", "invoice_id", "bigint", True), ("INVOICE_NUM", "invoice_num", "string", True),
        ("VENDOR_ID", "vendor_id", "bigint", True), ("INVOICE_DATE", "invoice_date", "date", True),
        ("GL_DATE", "gl_date", "date", True), ("DUE_DATE", "due_date", "date", True),
        ("INVOICE_AMOUNT", "invoice_amount", D, True), ("ACCOUNTING_STATUS", "accounting_status", "string", True),
        ("CANCELLED_DATE", "cancelled_date", "date", False)]),
    "AP_CHECKS_ALL": ("check_id", [
        ("CHECK_ID", "check_id", "bigint", True), ("VENDOR_ID", "vendor_id", "bigint", True),
        ("CHECK_DATE", "check_date", "date", True), ("AMOUNT", "amount", D, True),
        ("PAYMENT_METHOD_CODE", "payment_method", "string", False)]),
    "AP_INVOICE_PAYMENTS_ALL": ("invoice_payment_id", [
        ("INVOICE_PAYMENT_ID", "invoice_payment_id", "bigint", True), ("INVOICE_ID", "invoice_id", "bigint", True),
        ("CHECK_ID", "check_id", "bigint", True), ("AMOUNT", "amount", D, True),
        ("ACCOUNTING_DATE", "accounting_date", "date", True)]),
    "HZ_CUST_ACCOUNTS": ("customer_id", [
        ("CUST_ACCOUNT_ID", "customer_id", "bigint", True), ("ACCOUNT_NAME", "customer_name", "string", True),
        ("CUSTOMER_CLASS_CODE", "customer_class", "string", False)]),
    "RA_CUSTOMER_TRX_ALL": ("customer_trx_id", [
        ("CUSTOMER_TRX_ID", "customer_trx_id", "bigint", True), ("TRX_NUMBER", "trx_number", "string", True),
        ("BILL_TO_CUSTOMER_ID", "customer_id", "bigint", True), ("GL_DATE", "gl_date", "date", True),
        ("DUE_DATE", "due_date", "date", True), ("AMOUNT_DUE_ORIGINAL", "amount", D, True)]),
    "AR_CASH_RECEIPTS_ALL": ("cash_receipt_id", [
        ("CASH_RECEIPT_ID", "cash_receipt_id", "bigint", True), ("RECEIPT_NUMBER", "receipt_number", "string", True),
        ("PAY_FROM_CUSTOMER", "customer_id", "bigint", True), ("RECEIPT_DATE", "receipt_date", "date", True),
        ("GL_DATE", "gl_date", "date", True), ("AMOUNT", "amount", D, True), ("STATUS", "status", "string", True)]),
    "AR_RECEIVABLE_APPLICATIONS_ALL": ("application_id", [
        ("RECEIVABLE_APPLICATION_ID", "application_id", "bigint", True),
        ("CASH_RECEIPT_ID", "cash_receipt_id", "bigint", True),
        ("APPLIED_CUSTOMER_TRX_ID", "customer_trx_id", "bigint", False),
        ("AMOUNT_APPLIED", "amount_applied", D, True), ("GL_DATE", "gl_date", "date", True),
        ("STATUS", "status", "string", True)]),
    "CE_BANK_ACCOUNTS": ("bank_account_id", [
        ("BANK_ACCOUNT_ID", "bank_account_id", "bigint", True), ("BANK_ACCOUNT_NAME", "bank_account_name", "string", True)]),
    "CE_STATEMENT_HEADERS": ("statement_header_id", [
        ("STATEMENT_HEADER_ID", "statement_header_id", "bigint", True), ("STATEMENT_DATE", "statement_date", "date", True),
        ("OPENING_BALANCE", "opening_balance", D, True), ("CLOSING_BALANCE", "closing_balance", D, True)]),
    "CE_STATEMENT_LINES": ("statement_line_id", [
        ("STATEMENT_LINE_ID", "statement_line_id", "bigint", True),
        ("STATEMENT_HEADER_ID", "statement_header_id", "bigint", True),
        ("BOOKING_DATE", "booking_date", "date", True), ("AMOUNT", "amount_abs", D, True),
        ("FLOW_INDICATOR", "flow_indicator", "string", True), ("TRX_TYPE", "trx_type", "string", True),
        ("CUSTOMER_REFERENCE", "reference", "string", False)]),
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-date", required=True)
    a = ap.parse_args()
    m = Metrics("build_silver", a.run_date)
    s = spark("finance-build-silver")

    with m.timed("job"):
        for table, (pk, cols) in SCHEMAS.items():
            # every bronze partition up to this run: full snapshots (CSV) and incremental batches (JDBC) alike.
            # The latest ingested version of each primary key wins (see the dedupe below).
            raw = (s.read.option("mergeSchema", True).parquet(path("bronze", table))
                   .where(F.col("run_date") <= a.run_date))
            typed = raw.select(
                *[F.when(F.trim(F.col(src)) == "", None).otherwise(F.col(src)).cast(t).alias(dst)
                  for src, dst, t, _ in cols],
                *[F.col(src).alias(f"_raw_{dst}") for src, dst, _, _ in cols],
                F.col("_ingested_at"))

            # a row is bad if a required field is empty, or a non-empty value failed to cast
            problems = [F.when(F.col(dst).isNull() & (F.lit(req) | (F.trim(F.col(f"_raw_{dst}")) != "")),
                               F.lit(dst)) for src, dst, t, req in cols]
            typed = typed.withColumn("_bad_fields", F.concat_ws(",", *problems))
            bad = typed.where(F.col("_bad_fields") != "")
            good = typed.where(F.col("_bad_fields") == "").drop("_bad_fields", *[f"_raw_{d}" for _, d, _, _ in cols])

            keys = pk if isinstance(pk, list) else [pk]
            w = Window.partitionBy(*keys).orderBy(F.desc("_ingested_at"))
            good = good.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "_ingested_at")

            if table == "CE_STATEMENT_LINES":
                good = good.withColumn("amount", F.when(F.col("flow_indicator") == "CRDT", F.col("amount_abs"))
                                       .otherwise(-F.col("amount_abs")))
            if table == "GL_JE_LINES":
                good = (good.fillna(0, subset=["dr", "cr"])
                        .repartition("period_name"))
                good.write.mode("overwrite").partitionBy("period_name").parquet(path("silver", table))
            else:
                good.write.mode("overwrite").parquet(path("silver", table))

            (bad.drop("_ingested_at").withColumn("table", F.lit(table)).withColumn("run_date", F.lit(a.run_date))
                .write.mode("overwrite").parquet(path("quarantine", table)))
            n_good, n_bad = s.read.parquet(path("silver", table)).count(), bad.count()
            m.gauge("silver.rows", n_good, tags=[f"table:{table.lower()}"])
            m.gauge("silver.quarantined_rows", n_bad, tags=[f"table:{table.lower()}"])
            print(f"silver {table}: {n_good:,} rows, {n_bad:,} quarantined")
    s.stop()


if __name__ == "__main__":
    main()
