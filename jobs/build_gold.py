"""
Gold layer: the month-end close outputs, built from silver with PySpark.

  trial_balance      beginning, debits, credits, ending by account and period (posted journals only)
  ap_aging / ar_aging open items bucketed by days past due
  subledger_recon    AP subledger vs GL 2000, AR vs GL 1200, unapplied cash vs GL 2150
  cash_match         GL cash (1010) matched to bank statement lines on reference
  bank_rec           adjusted bank balance vs adjusted book balance
  exceptions         items that block sign-off (duplicates, unposted, unmatched ...)
  kpis               DSO, DPO, cash outlook

Each table is written to lake/gold/<name>/ as Parquet and also as a single CSV for business users.

    spark-submit jobs/build_gold.py --as-of 2026-06-30 --run-date 2026-06-30
"""
import argparse
import os

from pyspark.sql import functions as F

from common import LAKE, Metrics, path, spark

D = "decimal(18,2)"


def bucket(col):
    return (F.when(col <= 0, "current").when(col <= 30, "1-30").when(col <= 60, "31-60")
            .when(col <= 90, "61-90").otherwise("90+"))


def aging(open_df, party):
    return (open_df.withColumn("bucket", bucket(F.col("days_past_due")))
            .groupBy(party).pivot("bucket", ["current", "1-30", "31-60", "61-90", "90+"])
            .agg(F.sum("open_amount")).fillna(0)
            .withColumn("total_open", F.col("current") + F.col("1-30") + F.col("31-60") + F.col("61-90") + F.col("90+"))
            .orderBy(F.desc("total_open")))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", required=True)
    ap.add_argument("--run-date", required=True)
    a = ap.parse_args()
    m = Metrics("build_gold", a.run_date)
    s = spark("finance-build-gold")
    t = lambda n: s.read.parquet(path("silver", n))
    as_of = F.to_date(F.lit(a.as_of))
    out = {}

    with m.timed("job"):
        ccid, heads, lines, per = t("GL_CODE_COMBINATIONS"), t("GL_JE_HEADERS"), t("GL_JE_LINES"), t("GL_PERIODS")
        posted = (lines.join(F.broadcast(heads.select("je_header_id", "je_source", "je_category", "je_name", "status")),
                             "je_header_id")
                  .where("status = 'P'")
                  .join(F.broadcast(ccid), "ccid"))
        posted.cache()

        # ---------- General Ledger ----------
        per_b = F.broadcast(per.select("period_name", "period_num", "start_date", "end_date"))
        # activity by account and period, then a running sum gives beginning and ending balances
        activity = (posted.groupBy("ccid", "period_name").agg(F.sum("dr").alias("period_dr"), F.sum("cr").alias("period_cr")))
        grid = ccid.select("ccid").join(per_b, how="cross")
        from pyspark.sql import Window
        w = Window.partitionBy("ccid").orderBy("period_num").rowsBetween(Window.unboundedPreceding, -1)
        tb = (grid.join(activity, ["ccid", "period_name"], "left").fillna(0, ["period_dr", "period_cr"])
              .withColumn("net", F.col("period_dr") - F.col("period_cr"))
              .withColumn("beginning_balance", F.coalesce(F.sum("net").over(w), F.lit(0)).cast(D))
              .withColumn("ending_balance", (F.col("beginning_balance") + F.col("net")).cast(D))
              .join(F.broadcast(ccid), "ccid")
              .where("beginning_balance <> 0 OR period_dr <> 0 OR period_cr <> 0")
              .select("period_name", "period_num", "account_string", "account", "cost_center", "account_desc",
                      "account_type", "beginning_balance", "period_dr", "period_cr", "ending_balance")
              .orderBy("period_num", "account", "cost_center"))
        out["trial_balance"] = tb

        gl_bal = {r["account"]: r["bal"] for r in
                  posted.where(F.col("effective_date") <= as_of).groupBy("account")
                  .agg(F.sum(F.col("dr") - F.col("cr")).alias("bal")).collect()}

        # ---------- Payables ----------
        inv, pay, sup = t("AP_INVOICES_ALL"), t("AP_INVOICE_PAYMENTS_ALL"), t("POZ_SUPPLIERS")
        paid = pay.where(F.col("accounting_date") <= as_of).groupBy("invoice_id").agg(F.sum("amount").alias("paid_amount"))
        ap_open = (inv.where((F.col("gl_date") <= as_of) & F.col("cancelled_date").isNull())
                   .join(paid, "invoice_id", "left").fillna(0, ["paid_amount"])
                   .withColumn("open_amount", (F.col("invoice_amount") - F.col("paid_amount")).cast(D))
                   .where("open_amount <> 0")
                   .withColumn("days_past_due", F.datediff(as_of, F.col("due_date")))
                   .join(F.broadcast(sup.select("vendor_id", "vendor_name")), "vendor_id"))
        ap_open.cache()
        out["ap_aging"] = aging(ap_open, "vendor_name")

        # ---------- Receivables ----------
        trx, cust, app, rcpt = t("RA_CUSTOMER_TRX_ALL"), t("HZ_CUST_ACCOUNTS"), t("AR_RECEIVABLE_APPLICATIONS_ALL"), t("AR_CASH_RECEIPTS_ALL")
        applied = (app.where((F.col("status") == "APP") & (F.col("gl_date") <= as_of))
                   .groupBy("customer_trx_id").agg(F.sum("amount_applied").alias("applied_amount")))
        ar_open = (trx.where(F.col("gl_date") <= as_of).join(applied, "customer_trx_id", "left")
                   .fillna(0, ["applied_amount"])
                   .withColumn("open_amount", (F.col("amount") - F.col("applied_amount")).cast(D))
                   .where("open_amount <> 0")
                   .withColumn("days_past_due", F.datediff(as_of, F.col("due_date")))
                   .join(F.broadcast(cust), "customer_id"))
        ar_open.cache()
        out["ar_aging"] = aging(ar_open, "customer_name")
        unapplied = (rcpt.where((F.col("status") == "UNAPP") & (F.col("gl_date") <= as_of))
                     .join(F.broadcast(cust), "customer_id")
                     .withColumn("days_unapplied", F.datediff(as_of, F.col("receipt_date"))))

        ap_sub = ap_open.agg(F.sum("open_amount")).first()[0] or 0
        ap_unacc = ap_open.where("accounting_status <> 'ACCOUNTED'").agg(F.sum("open_amount")).first()[0] or 0
        ar_sub = ar_open.agg(F.sum("open_amount")).first()[0] or 0
        un_sub = unapplied.agg(F.sum("amount")).first()[0] or 0
        recon_rows = [
            ("Accounts Payable (2000)", ap_sub, -gl_bal.get("2000", 0), ap_unacc),
            ("Accounts Receivable (1200)", ar_sub, gl_bal.get("1200", 0), 0),
            ("Unapplied Receipts (2150)", un_sub, -gl_bal.get("2150", 0), 0),
        ]
        recon = s.createDataFrame(
            [(n, float(sub), float(gl), float(sub - gl), float(expl), float(sub - gl - expl)) for n, sub, gl, expl in recon_rows],
            "control_account string, subledger_open double, gl_balance double, difference double, "
            "explained_by_unaccounted_items double, unexplained_difference double")
        out["subledger_recon"] = recon

        # ---------- Cash Management ----------
        sl, sh = t("CE_STATEMENT_LINES"), t("CE_STATEMENT_HEADERS")
        gl_cash = (posted.where((F.col("account") == "1010") & (F.col("effective_date") <= as_of) & (F.col("reference") != "OPENING"))
                   .groupBy("reference").agg(F.sum(F.col("dr") - F.col("cr")).alias("gl_amount"),
                                             F.min("effective_date").alias("gl_date"), F.first("je_source").alias("je_source")))
        bank = (sl.where(F.col("booking_date") <= as_of).groupBy("reference")
                .agg(F.sum("amount").alias("bank_amount"), F.min("booking_date").alias("bank_date"),
                     F.first("trx_type").alias("trx_type")))
        match = (gl_cash.join(bank, "reference", "full_outer")
                 .withColumn("match_status",
                             F.when(F.col("gl_amount").isNotNull() & F.col("bank_amount").isNotNull() &
                                    (F.col("gl_amount") == F.col("bank_amount")), "MATCHED")
                             .when(F.col("gl_amount").isNotNull() & F.col("bank_amount").isNotNull(), "AMOUNT_MISMATCH")
                             .when(F.col("bank_amount").isNull() & (F.col("gl_amount") > 0), "DEPOSIT_IN_TRANSIT")
                             .when(F.col("bank_amount").isNull(), "OUTSTANDING_PAYMENT")
                             .otherwise("NOT_RECORDED_IN_GL")))
        match.cache()
        out["cash_match"] = match.where("match_status <> 'MATCHED'")
        agg = {r["match_status"]: r for r in match.groupBy("match_status").agg(
            F.sum("gl_amount").alias("gl"), F.sum("bank_amount").alias("bank"),
            F.sum(F.col("bank_amount") - F.col("gl_amount")).alias("diff")).collect()}
        g = lambda k, f: (agg[k][f] if k in agg and agg[k][f] is not None else 0)
        # bank balance on the as-of date: first statement's opening balance + every bank line booked up to that date.
        # (Taking the last statement's closing balance would be wrong for any date that isn't a statement date.)
        first_open = sh.orderBy("statement_date").first()["opening_balance"]
        bank_close = first_open + (sl.where(F.col("booking_date") <= as_of).agg(F.sum("amount")).first()[0] or 0)
        dit, osp = g("DEPOSIT_IN_TRANSIT", "gl"), g("OUTSTANDING_PAYMENT", "gl")
        not_gl, corr = g("NOT_RECORDED_IN_GL", "bank"), g("AMOUNT_MISMATCH", "diff")
        gl_cash_bal = gl_bal.get("1010", 0)
        adj_bank, adj_gl = bank_close + dit + osp, gl_cash_bal + not_gl + corr
        out["bank_rec"] = s.createDataFrame([tuple(float(x) for x in (
            bank_close, dit, osp, adj_bank, gl_cash_bal, not_gl, corr, adj_gl, adj_bank - adj_gl))],
            "bank_statement_balance double, deposits_in_transit double, outstanding_payments double, "
            "adjusted_bank_balance double, gl_cash_balance double, bank_items_not_in_gl double, "
            "amount_corrections double, adjusted_gl_balance double, unreconciled_difference double")

        # ---------- Exceptions ----------
        cols = ["exception_id", "area", "reference", "amount", "detail"]
        inv_asof = inv.where(F.col("gl_date") <= as_of)
        dup = (inv_asof.where(F.col("cancelled_date").isNull()).groupBy("vendor_id", "invoice_num", "invoice_amount")
               .agg(F.count("*").alias("n"), F.array_join(F.sort_array(F.collect_list(F.col("invoice_id").cast("string"))), ", ").alias("ids"))
               .where("n > 1").join(F.broadcast(sup.select("vendor_id", "vendor_name")), "vendor_id")
               .select(F.lit("AP_DUPLICATE_INVOICE"), F.lit("Payables"),
                       F.concat_ws(" invoice ", "vendor_name", "invoice_num"), F.col("invoice_amount").cast("double"),
                       F.concat(F.lit("Entered "), F.col("n"), F.lit(" times (invoice IDs "), F.col("ids"), F.lit(")"))))
        inactive = (inv_asof.join(F.broadcast(sup), "vendor_id")
                    .where((F.col("end_date_active").isNotNull() & (F.col("invoice_date") > F.col("end_date_active"))) |
                           ((F.col("enabled_flag") == "N") & F.col("end_date_active").isNull()))
                    .select(F.lit("AP_PAYMENT_TO_INACTIVE_SUPPLIER"), F.lit("Payables"),
                            F.concat_ws(" invoice ", "vendor_name", "invoice_num"), F.col("invoice_amount").cast("double"),
                            F.concat(F.lit("Supplier end-dated "), F.col("end_date_active").cast("string"),
                                     F.lit("; invoice dated "), F.col("invoice_date").cast("string"))))
        unacc = (inv.where((F.col("accounting_status") != "ACCOUNTED") & (F.col("gl_date") <= as_of) & F.col("cancelled_date").isNull())
                 .select(F.lit("AP_NOT_TRANSFERRED_TO_GL"), F.lit("Payables / General Ledger"),
                         F.concat(F.lit("Invoice ID "), F.col("invoice_id")), F.col("invoice_amount").cast("double"),
                         F.concat(F.lit("Accounting status "), F.col("accounting_status"))))
        unapp = unapplied.select(F.lit("AR_UNAPPLIED_RECEIPT"), F.lit("Receivables"), F.col("receipt_number"),
                                 F.col("amount").cast("double"),
                                 F.concat(F.col("customer_name"), F.lit(", unapplied for "), F.col("days_unapplied"), F.lit(" days")))
        diff = F.col("bank_amount") - F.col("gl_amount")
        mism = (match.where("match_status = 'AMOUNT_MISMATCH'")
                .select(F.lit("CASH_TRANSPOSITION"), F.lit("Cash Management"), F.col("reference"), diff.cast("double"),
                        F.concat(F.lit("GL "), F.col("gl_amount"), F.lit(" vs bank "), F.col("bank_amount"),
                                 F.when((diff * 100).cast("long") % 900 == 0,
                                        F.lit(" (difference divisible by 9: likely transposed digits)")).otherwise(F.lit("")))))
        notgl = (match.where("match_status = 'NOT_RECORDED_IN_GL'")
                 .select(F.when(F.col("trx_type") == "FEE", "CASH_UNRECORDED_BANK_FEE").otherwise("CASH_UNRECORDED_BANK_ITEM"),
                         F.lit("Cash Management"), F.col("reference"), F.col("bank_amount").cast("double"),
                         F.concat(F.col("trx_type"), F.lit(" on "), F.col("bank_date").cast("string"),
                                  F.lit(" is on the bank statement but not in GL"))))
        unposted = (heads.where((F.col("status") != "P") & (F.col("effective_date") <= as_of))
                    .select(F.lit("GL_UNPOSTED_JOURNAL"), F.lit("General Ledger"), F.col("je_name"),
                            F.col("total_dr").cast("double"),
                            F.concat(F.col("je_source"), F.lit(" / "), F.col("je_category"), F.lit(", status "), F.col("status"))))
        exc = dup
        for d in [inactive, unacc, unapp, mism, notgl, unposted]:
            exc = exc.unionAll(d)
        exc = exc.toDF(*cols)
        out["exceptions"] = exc

        # ---------- KPIs ----------
        start90 = F.date_sub(as_of, 90)
        rev90 = trx.where((F.col("gl_date") > start90) & (F.col("gl_date") <= as_of)).agg(F.sum("amount")).first()[0]
        pur90 = inv.where((F.col("gl_date") > start90) & (F.col("gl_date") <= as_of)).agg(F.sum("invoice_amount")).first()[0]
        ar_due30 = ar_open.where(F.col("days_past_due").between(-30, 0)).agg(F.sum("open_amount")).first()[0] or 0
        ap_due30 = ap_open.where(F.col("days_past_due").between(-30, 0)).agg(F.sum("open_amount")).first()[0] or 0
        kpis = [
            ("Days Sales Outstanding (DSO)", round(float(ar_sub / rev90 * 90), 1)),
            ("Days Payable Outstanding (DPO)", round(float(ap_sub / pur90 * 90), 1)),
            ("GL cash balance", float(gl_cash_bal)),
            ("AR due in next 30 days", float(ar_due30)),
            ("AP due in next 30 days", float(ap_due30)),
            ("Projected cash in 30 days", float(gl_cash_bal + ar_due30 - ap_due30)),
        ]
        out["kpis"] = s.createDataFrame(kpis, "kpi string, value double")

        # ---------- write ----------
        for name, df in out.items():
            df.write.mode("overwrite").parquet(path("gold", name))
            csv_dir = os.path.join(LAKE, "gold_csv", name)
            df.coalesce(1).write.mode("overwrite").option("header", True).csv(csv_dir)

        n_exc = exc.count()
        unexplained = float(adj_bank - adj_gl)
        m.gauge("gold.exceptions", n_exc)
        for r in exc.groupBy("exception_id").count().collect():
            m.gauge("gold.exceptions_by_type", r["count"], tags=[f"exception:{r['exception_id'].lower()}"])
        m.gauge("gold.bank_rec_unexplained", unexplained)
        m.gauge("gold.ap_recon_unexplained", float(ap_sub - (-gl_bal.get("2000", 0)) - ap_unacc))
        m.gauge("gold.ar_recon_difference", float(ar_sub - gl_bal.get("1200", 0)))
        m.gauge("gold.gl_lines_processed", posted.count())
        for k, v in kpis:
            m.gauge("kpi." + k.split("(")[-1].rstrip(")").lower().replace(" ", "_"), v)
        print(f"gold: {n_exc} exceptions, bank rec unexplained {unexplained:.2f}")
        if abs(unexplained) > 0.005:
            m.event("Bank reconciliation does not tie", f"Unexplained difference {unexplained:.2f}", "error")
            raise SystemExit(f"Bank reconciliation unexplained difference: {unexplained:.2f}")
    s.stop()


if __name__ == "__main__":
    main()
