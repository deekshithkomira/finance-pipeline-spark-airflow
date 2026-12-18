"""
Generate a synthetic finance extract shaped like Oracle Fusion Cloud ERP tables.

Covers General Ledger (GL), Payables (AP), Receivables (AR) and Cash Management (CE)
for a fictional utility services company, January to June 2026.

All data is made up. Table and column names follow the Oracle Fusion naming style
(GL_JE_LINES, AP_INVOICES_ALL, AR_CASH_RECEIPTS_ALL, CE_STATEMENT_LINES ...) so the
pipeline reads like it would against a real BI Publisher / BICC extract, but the
column sets are trimmed to what close reporting needs.

Seven known problems are planted on purpose and written to planted_issues.json.
The pipeline is expected to find every one of them.

Usage:
    python generate_data.py --out data/raw --scale 1 --seed 42
"""
import argparse
import calendar
import csv
import json
import os
import random
from datetime import date, timedelta

AS_OF = date(2026, 6, 30)
MONTHS = [(m, calendar.month_abbr[m]) for m in range(1, 7)]
OPENING_CASH_CENTS = 250_000_000  # $2,500,000.00

COST_CENTERS = {
    "110": "Operations",
    "120": "Field Services",
    "130": "Customer Care",
    "140": "Finance and Administration",
    "150": "Information Technology",
}
ACCOUNTS = [
    # account, description, type (A asset, L liability, O owners equity, R revenue, E expense), balance sheet?
    ("1010", "Cash - Operating Account", "A", True),
    ("1200", "Accounts Receivable - Trade", "A", True),
    ("2000", "Accounts Payable - Trade", "L", True),
    ("2100", "Accrued Liabilities", "L", True),
    ("2150", "Unapplied Customer Receipts", "L", True),
    ("3000", "Retained Earnings", "O", True),
    ("4000", "Service Revenue", "R", False),
    ("4100", "Contract Revenue", "R", False),
    ("5100", "Salaries and Wages", "E", False),
    ("5200", "Contractor Services", "E", False),
    ("5300", "Materials and Supplies", "E", False),
    ("5400", "Software and Licenses", "E", False),
    ("5500", "Utilities and Facilities", "E", False),
    ("5600", "Bank Fees", "E", False),
]

NAME_A = ["Granite", "Harbor", "Summit", "Pioneer", "Beacon", "Riverbend", "Northfield", "Keystone",
          "Bayview", "Ironwood", "Lakeside", "Redstone", "Clearwater", "Highland", "Maple", "Cedar",
          "Atlas", "Liberty", "Coastal", "Union"]
NAME_B = ["Logistics", "Builders", "Health", "Foods", "Properties", "Manufacturing", "Energy",
          "Systems", "Supply", "Partners", "Labs", "Electric", "Hospitality", "Transit", "Retail"]
NAME_M = ["Ridge", "Point", "Valley", "Bay", "Creek", "Field", "Hill", "Stone", "Brook", "Grove", "Park", "Lake",
          "North", "South", "West", "East"]
NAME_C = ["Inc", "LLC", "Co", "Group", "Corp"]


def money(cents):
    return f"{cents / 100:.2f}"


def month_end(m):
    return date(2026, m, calendar.monthrange(2026, m)[1])


def period_name(d):
    return f"{calendar.month_abbr[d.month]}-{str(d.year)[2:]}"


def last_business_day(m):
    d = month_end(m)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def transpose(cents):
    """Swap the dollars' tens and ones digits (12,450.00 -> 12,405.00): a classic keying error."""
    d = str(cents)
    j = len(d) - 4
    return int(d[:j] + d[j + 1] + d[j] + d[j + 2:])


class Builder:
    def __init__(self, seed, scale):
        self.r = random.Random(seed)
        self.scale = scale
        self.ids = {}
        self.t = {k: [] for k in [
            "GL_CODE_COMBINATIONS", "GL_PERIODS", "GL_JE_HEADERS", "GL_JE_LINES",
            "POZ_SUPPLIERS", "AP_INVOICES_ALL", "AP_CHECKS_ALL", "AP_INVOICE_PAYMENTS_ALL",
            "HZ_CUST_ACCOUNTS", "RA_CUSTOMER_TRX_ALL", "AR_CASH_RECEIPTS_ALL",
            "AR_RECEIVABLE_APPLICATIONS_ALL",
            "CE_BANK_ACCOUNTS", "CE_STATEMENT_HEADERS", "CE_STATEMENT_LINES"]}
        self.bank_lines = []  # (booking_date, cents signed, trx_type, reference)
        self.planted = []
        self.ccid = {}

    def nid(self, key, start=1000):
        self.ids[key] = self.ids.get(key, start) + 1
        return self.ids[key]

    def company_name(self, used):
        # the three-word core must be unique, so two different companies never differ only by "Inc" vs "LLC"
        while True:
            core = f"{self.r.choice(NAME_A)} {self.r.choice(NAME_M)} {self.r.choice(NAME_B)}"
            if core not in used:
                used.add(core)
                return f"{core} {self.r.choice(NAME_C)}"

    def plant_master_data_duplicates(self):
        """The same supplier or customer entered twice under a variant spelling, as happens in real ERPs.
        The duplicate gets its own id, so its invoices and payments are split across two records.
        Written to mdm_planted.json (separate from the close exceptions in planted_issues.json)."""
        def variant(name, how):
            core = name.rsplit(" ", 1)[0]
            return {"upper_inc": core.upper() + ", INC.", "abbrev": core.replace(" ", "  ", 1) + " Grp.",
                    "suffix": core + (" Corporation" if not name.endswith("Corp") else " Company")}[how]
        self.mdm_planted = []
        for table, key, name_col, n, start in (("POZ_SUPPLIERS", "VENDOR_ID", "VENDOR_NAME", 3, "vendor"),
                                               ("HZ_CUST_ACCOUNTS", "CUST_ACCOUNT_ID", "ACCOUNT_NAME", 2, "cust")):
            originals = self.r.sample(self.t[table], n)
            for orig, how in zip(originals, ["upper_inc", "abbrev", "suffix"]):
                dup = dict(orig)
                dup[key] = self.nid(start)
                dup[name_col] = variant(orig[name_col], how)
                if table == "POZ_SUPPLIERS":
                    dup["SEGMENT1"] = f"S{dup[key]}"
                else:
                    dup["ACCOUNT_NUMBER"] = f"C{dup[key]}"
                self.t[table].append(dup)
                self.mdm_planted.append({"entity": "supplier" if table == "POZ_SUPPLIERS" else "customer",
                                         "original_id": orig[key], "original_name": orig[name_col],
                                         "duplicate_id": dup[key], "duplicate_name": dup[name_col]})

    # ---------- reference data ----------
    def reference_data(self):
        for acct, desc, typ, bs in ACCOUNTS:
            ccs = ["000"] if bs else list(COST_CENTERS)
            for cc in ccs:
                cid = self.nid("ccid", 10000)
                self.ccid[(acct, cc)] = cid
                self.t["GL_CODE_COMBINATIONS"].append({
                    "CODE_COMBINATION_ID": cid, "SEGMENT1": "100", "SEGMENT2": cc, "SEGMENT3": acct,
                    "CONCATENATED_SEGMENTS": f"100-{cc}-{acct}", "ACCOUNT_TYPE": typ,
                    "DESCRIPTION": desc, "COST_CENTER_NAME": COST_CENTERS.get(cc, "Balance Sheet"),
                    "ENABLED_FLAG": "Y"})
        for m, abbr in MONTHS:
            self.t["GL_PERIODS"].append({
                "PERIOD_NAME": f"{abbr}-26", "PERIOD_NUM": m, "PERIOD_YEAR": 2026,
                "START_DATE": date(2026, m, 1).isoformat(), "END_DATE": month_end(m).isoformat(),
                "CLOSING_STATUS": "O" if m == 6 else "C"})
        self.t["CE_BANK_ACCOUNTS"].append({
            "BANK_ACCOUNT_ID": 300100, "BANK_ACCOUNT_NAME": "Operating - First Commonwealth Bank",
            "BANK_ACCOUNT_NUM": "XXXXXX4417", "CURRENCY_CODE": "USD",
            "ASSET_CODE_COMBINATION_ID": self.ccid[("1010", "000")]})

        used = set()
        n_sup = max(40, int(40 * self.scale ** 0.5))
        for i in range(n_sup):
            vid = self.nid("vendor", 500000)
            self.t["POZ_SUPPLIERS"].append({
                "VENDOR_ID": vid, "SEGMENT1": f"S{vid}", "VENDOR_NAME": self.company_name(used),
                "VENDOR_TYPE_LOOKUP_CODE": self.r.choice(["SUPPLIER", "CONTRACTOR", "UTILITY"]),
                "PAYMENT_METHOD_CODE": self.r.choice(["CHECK", "EFT", "EFT"]),
                "TERMS_DAYS": self.r.choice([30, 30, 45, 60]),
                "ENABLED_FLAG": "Y", "END_DATE_ACTIVE": "",
                "_pay_delay": self.r.choice([0, 0, 0, 0, 7, 14, 30])})
        n_cust = max(60, int(60 * self.scale ** 0.5))
        for i in range(n_cust):
            cid = self.nid("cust", 700000)
            self.t["HZ_CUST_ACCOUNTS"].append({
                "CUST_ACCOUNT_ID": cid, "ACCOUNT_NUMBER": f"C{cid}",
                "ACCOUNT_NAME": self.company_name(used),
                "CUSTOMER_CLASS_CODE": self.r.choice(["COMMERCIAL", "COMMERCIAL", "MUNICIPAL", "INDUSTRIAL"]),
                "TERMS_DAYS": self.r.choice([30, 30, 45]),
                "_late_mean": None})
            c = self.t["HZ_CUST_ACCOUNTS"][-1]
            # how a customer pays relative to due date (mean days late): municipal slowest, industrial mixed
            c["_late_mean"] = self.r.choice({"COMMERCIAL": [-5, -2, 0, 3, 8, 15],
                                             "INDUSTRIAL": [-3, 0, 5, 12, 25],
                                             "MUNICIPAL": [10, 20, 30, 45, 60]}[c["CUSTOMER_CLASS_CODE"]])

    # ---------- GL helpers ----------
    def journal(self, source, category, gl_date, name, lines, status="P"):
        """lines: list of (account, cc, dr_cents, cr_cents, reference, description)"""
        dr = sum(l[2] for l in lines)
        cr = sum(l[3] for l in lines)
        assert dr == cr, (name, dr, cr)
        hid = self.nid("je", 2_000_000)
        self.t["GL_JE_HEADERS"].append({
            "JE_HEADER_ID": hid, "LEDGER_ID": 1, "JE_SOURCE": source, "JE_CATEGORY": category,
            "PERIOD_NAME": period_name(gl_date), "NAME": name, "STATUS": status,
            "DEFAULT_EFFECTIVE_DATE": gl_date.isoformat(), "CURRENCY_CODE": "USD",
            "RUNNING_TOTAL_DR": money(dr), "RUNNING_TOTAL_CR": money(cr)})
        for n, (acct, cc, d, c, ref, desc) in enumerate(lines, 1):
            self.t["GL_JE_LINES"].append({
                "JE_HEADER_ID": hid, "JE_LINE_NUM": n, "CODE_COMBINATION_ID": self.ccid[(acct, cc)],
                "PERIOD_NAME": period_name(gl_date), "EFFECTIVE_DATE": gl_date.isoformat(),
                "ACCOUNTED_DR": money(d) if d else "", "ACCOUNTED_CR": money(c) if c else "",
                "REFERENCE_1": ref, "DESCRIPTION": desc})
        return hid

    def bank(self, booking_date, cents, trx_type, ref):
        self.bank_lines.append((booking_date, cents, trx_type, ref))

    def amount(self, lo, hi):
        # skewed toward smaller invoices, like real AP/AR
        # redraw out-of-range values instead of capping them, so no artificial pile-up sits at the maximum
        while True:
            x = lo + (hi - lo) * self.r.lognormvariate(0, 0.9) / 12
            if x <= hi:
                return int(x * 100)

    # ---------- business flows ----------
    def opening(self):
        self.journal("Manual", "Opening Balance", date(2026, 1, 1), "Opening balances FY2026",
                     [("1010", "000", OPENING_CASH_CENTS, 0, "OPENING", "Opening cash"),
                      ("3000", "000", 0, OPENING_CASH_CENTS, "OPENING", "Opening retained earnings")])

    def receivables(self):
        custs = self.t["HZ_CUST_ACCOUNTS"]
        per_month = int(250 * self.scale)
        invoices = []
        for m, abbr in MONTHS:
            for _ in range(per_month):
                c = self.r.choice(custs)
                d = date(2026, m, self.r.randint(1, calendar.monthrange(2026, m)[1]))
                cents = self.amount(400, 60000)
                tid = self.nid("trx", 900000)
                due = d + timedelta(days=c["TERMS_DAYS"])
                rev = self.r.choice(["4000", "4000", "4100"])
                cc = self.r.choice(["110", "120", "130"])
                trx_num = f"INV-{tid}"
                self.t["RA_CUSTOMER_TRX_ALL"].append({
                    "CUSTOMER_TRX_ID": tid, "TRX_NUMBER": trx_num, "BILL_TO_CUSTOMER_ID": c["CUST_ACCOUNT_ID"],
                    "CUST_TRX_TYPE_NAME": "Invoice", "TRX_DATE": d.isoformat(), "GL_DATE": d.isoformat(),
                    "DUE_DATE": due.isoformat(), "INVOICE_CURRENCY_CODE": "USD", "AMOUNT_DUE_ORIGINAL": money(cents),
                    "REVENUE_ACCOUNT": rev, "COST_CENTER": cc, "COMPLETE_FLAG": "Y", "POSTED_FLAG": "Y"})
                self.journal("Receivables", "Sales Invoices", d, f"AR {trx_num}",
                             [("1200", "000", cents, 0, trx_num, "Receivable"),
                              (rev, cc, 0, cents, trx_num, "Revenue")])
                invoices.append((tid, trx_num, c, d, due, cents))

        receipts = []
        for tid, trx_num, c, d, due, cents in invoices:
            if self.r.random() < 0.06:
                continue  # never paid (yet): drives the 90+ bucket
            late = int(self.r.gauss(c["_late_mean"], 8))
            rd = max(d + timedelta(days=3), due + timedelta(days=late))
            if rd > AS_OF:
                continue
            pay = cents if self.r.random() > 0.05 else cents // 2  # 5% short-pay
            receipts.append((rd, c, pay, tid, trx_num))
        receipts.sort(key=lambda x: x[0])

        # planted: transposition error on one June receipt (keyed amount != bank amount)
        june = [i for i, rc in enumerate(receipts)
                if rc[0].month == 6 and rc[0] <= date(2026, 6, 25) and transpose(rc[2]) != rc[2]]
        transpose_idx = self.r.choice(june)

        for i, (rd, c, pay, tid, trx_num) in enumerate(receipts):
            rid = self.nid("rcpt", 400000)
            rnum = f"R{rid}"
            keyed = pay
            bank_amt = pay
            if i == transpose_idx:
                bank_amt = transpose(pay)
                self.planted.append({
                    "id": "CASH_TRANSPOSITION", "area": "Cash Management",
                    "what": "Receipt keyed at a different amount than the bank deposit (digits transposed)",
                    "receipt_number": rnum, "keyed_amount": money(keyed), "bank_amount": money(bank_amt),
                    "difference": money(bank_amt - keyed)})
            self.t["AR_CASH_RECEIPTS_ALL"].append({
                "CASH_RECEIPT_ID": rid, "RECEIPT_NUMBER": rnum, "PAY_FROM_CUSTOMER": c["CUST_ACCOUNT_ID"],
                "RECEIPT_DATE": rd.isoformat(), "GL_DATE": rd.isoformat(), "AMOUNT": money(keyed),
                "CURRENCY_CODE": "USD", "REMIT_BANK_ACCT_ID": 300100, "RECEIPT_METHOD": "Lockbox",
                "STATUS": "APP"})
            self.t["AR_RECEIVABLE_APPLICATIONS_ALL"].append({
                "RECEIVABLE_APPLICATION_ID": self.nid("app", 600000), "CASH_RECEIPT_ID": rid,
                "APPLIED_CUSTOMER_TRX_ID": tid, "AMOUNT_APPLIED": money(keyed),
                "APPLY_DATE": rd.isoformat(), "GL_DATE": rd.isoformat(), "STATUS": "APP"})
            self.journal("Receivables", "Receipts", rd, f"Receipt {rnum}",
                         [("1010", "000", keyed, 0, rnum, "Cash receipt"),
                          ("1200", "000", 0, keyed, rnum, f"Apply to {trx_num}")])
            self.bank(rd + timedelta(days=self.r.choice([0, 1, 1, 2])), bank_amt, "DEPOSIT", rnum)

        # planted: unapplied receipts (cash in, but nobody matched it to an invoice)
        for k in range(2):
            rd = date(2026, 6, self.r.randint(8, 24))
            c = self.r.choice(custs)
            cents = self.amount(2000, 40000)
            rid = self.nid("rcpt", 400000)
            rnum = f"R{rid}"
            self.t["AR_CASH_RECEIPTS_ALL"].append({
                "CASH_RECEIPT_ID": rid, "RECEIPT_NUMBER": rnum, "PAY_FROM_CUSTOMER": c["CUST_ACCOUNT_ID"],
                "RECEIPT_DATE": rd.isoformat(), "GL_DATE": rd.isoformat(), "AMOUNT": money(cents),
                "CURRENCY_CODE": "USD", "REMIT_BANK_ACCT_ID": 300100, "RECEIPT_METHOD": "Lockbox",
                "STATUS": "UNAPP"})
            self.t["AR_RECEIVABLE_APPLICATIONS_ALL"].append({
                "RECEIVABLE_APPLICATION_ID": self.nid("app", 600000), "CASH_RECEIPT_ID": rid,
                "APPLIED_CUSTOMER_TRX_ID": "", "AMOUNT_APPLIED": money(cents),
                "APPLY_DATE": rd.isoformat(), "GL_DATE": rd.isoformat(), "STATUS": "UNAPP"})
            self.journal("Receivables", "Receipts", rd, f"Receipt {rnum}",
                         [("1010", "000", cents, 0, rnum, "Cash receipt"),
                          ("2150", "000", 0, cents, rnum, "Unapplied cash")])
            self.bank(rd + timedelta(days=1), cents, "DEPOSIT", rnum)
            self.planted.append({
                "id": "AR_UNAPPLIED_RECEIPT", "area": "Receivables",
                "what": "Customer cash received but not applied to any invoice",
                "receipt_number": rnum, "amount": money(cents)})

    def payables(self):
        sups = self.t["POZ_SUPPLIERS"]
        disabled = sups[-1]
        disabled["ENABLED_FLAG"] = "N"
        disabled["END_DATE_ACTIVE"] = "2026-03-31"
        active = sups[:-1]
        per_month = int(200 * self.scale)
        inv = []  # dicts
        for m, abbr in MONTHS:
            for _ in range(per_month):
                s = self.r.choice(active)
                d = date(2026, m, self.r.randint(1, calendar.monthrange(2026, m)[1]))
                inv.append(self._ap_invoice(s, d, self.amount(150, 45000)))

        # planted: invoice to a supplier that was disabled on 2026-03-31, still paid in May
        bad = self._ap_invoice(disabled, date(2026, 4, 20), 1_875_000)
        inv.append(bad)
        self.planted.append({
            "id": "AP_PAYMENT_TO_INACTIVE_SUPPLIER", "area": "Payables",
            "what": "Invoice entered and paid for a supplier end-dated 2026-03-31",
            "invoice_num": bad["INVOICE_NUM"], "vendor_id": disabled["VENDOR_ID"], "amount": money(bad["_cents"])})

        # planted: duplicate invoices (same supplier, same number, same amount), both paid
        for src in self.r.sample([x for x in inv if x["_date"].month in (3, 4) and x["_s"] is not disabled], 2):
            dup = self._ap_invoice(src["_s"], src["_date"] + timedelta(days=self.r.randint(6, 15)),
                                   src["_cents"], invoice_num=src["INVOICE_NUM"])
            inv.append(dup)
            self.planted.append({
                "id": "AP_DUPLICATE_INVOICE", "area": "Payables",
                "what": "Same supplier invoice number and amount entered twice, both paid",
                "invoice_num": src["INVOICE_NUM"], "vendor_id": src["VENDOR_ID"],
                "invoice_ids": [src["INVOICE_ID"], dup["INVOICE_ID"]], "amount": money(src["_cents"])})

        # planted: June invoices validated in Payables but never accounted / transferred to GL
        unposted = []
        for _ in range(3):
            s = self.r.choice(active)
            x = self._ap_invoice(s, date(2026, 6, self.r.randint(22, 29)), self.amount(5000, 30000), posted=False)
            inv.append(x)
            unposted.append(x)
        self.planted.append({
            "id": "AP_NOT_TRANSFERRED_TO_GL", "area": "Payables / General Ledger",
            "what": "Invoices validated in Payables but not accounted, so the AP subledger is higher than GL 2000",
            "invoice_ids": [x["INVOICE_ID"] for x in unposted],
            "amount": money(sum(x["_cents"] for x in unposted))})

        for x in inv:
            if x["_posted"]:
                self.journal("Payables", "Purchase Invoices", x["_date"], f"AP {x['INVOICE_NUM']} {x['VENDOR_ID']}",
                             [(x["_acct"], x["_cc"], x["_cents"], 0, f"APINV-{x['INVOICE_ID']}", "Expense"),
                              ("2000", "000", 0, x["_cents"], f"APINV-{x['INVOICE_ID']}", "Liability")])

        # weekly payment runs on Fridays
        open_inv = sorted([x for x in inv if x["_posted"] or True], key=lambda x: x["_due"])
        paid = set()
        run = date(2026, 1, 2)
        while run <= AS_OF:
            batch = {}
            for x in open_inv:
                if x["INVOICE_ID"] in paid or x["_date"] > run:
                    continue
                if x["_due"] + timedelta(days=x["_s"]["_pay_delay"]) <= run + timedelta(days=7) and x["_posted"]:
                    batch.setdefault(x["VENDOR_ID"], []).append(x)
            for vid, xs in batch.items():
                s = xs[0]["_s"]
                total = sum(x["_cents"] for x in xs)
                chk = self.nid("check", 50000)
                method = s["PAYMENT_METHOD_CODE"]
                self.t["AP_CHECKS_ALL"].append({
                    "CHECK_ID": chk, "CHECK_NUMBER": chk, "VENDOR_ID": vid, "VENDOR_NAME": s["VENDOR_NAME"],
                    "CHECK_DATE": run.isoformat(), "AMOUNT": money(total), "PAYMENT_METHOD_CODE": method,
                    "BANK_ACCOUNT_ID": 300100, "STATUS_LOOKUP_CODE": "NEGOTIABLE"})
                for x in xs:
                    paid.add(x["INVOICE_ID"])
                    x["PAYMENT_STATUS_FLAG"] = "Y"
                    self.t["AP_INVOICE_PAYMENTS_ALL"].append({
                        "INVOICE_PAYMENT_ID": self.nid("invpay", 800000), "INVOICE_ID": x["INVOICE_ID"],
                        "CHECK_ID": chk, "AMOUNT": money(x["_cents"]), "ACCOUNTING_DATE": run.isoformat(),
                        "POSTED_FLAG": "Y"})
                self.journal("Payables", "Payments", run, f"Payment {chk}",
                             [("2000", "000", total, 0, str(chk), "Pay supplier"),
                              ("1010", "000", 0, total, str(chk), "Cash disbursement")])
                lag = 1 if method == "EFT" else self.r.randint(3, 12)
                self.bank(run + timedelta(days=lag), -total, "ACH" if method == "EFT" else "CHECK", str(chk))
            run += timedelta(days=7)

        for x in inv:
            row = {k: v for k, v in x.items() if not k.startswith("_")}
            self.t["AP_INVOICES_ALL"].append(row)

    def _ap_invoice(self, s, d, cents, invoice_num=None, posted=True):
        iid = self.nid("apinv", 100000)
        acct = self.r.choice(["5200", "5300", "5300", "5400", "5500"])
        cc = self.r.choice(list(COST_CENTERS))
        due = d + timedelta(days=s["TERMS_DAYS"])
        return {
            "INVOICE_ID": iid, "INVOICE_NUM": invoice_num or f"{self.r.choice('ABCDEFGHKMNPRT')}{self.r.randint(10000, 99999)}",
            "VENDOR_ID": s["VENDOR_ID"], "INVOICE_DATE": d.isoformat(), "GL_DATE": d.isoformat(),
            "DUE_DATE": due.isoformat(), "INVOICE_AMOUNT": money(cents), "INVOICE_CURRENCY_CODE": "USD",
            "DIST_ACCOUNT": acct, "DIST_COST_CENTER": cc, "APPROVAL_STATUS": "APPROVED",
            "VALIDATION_STATUS": "VALIDATED", "ACCOUNTING_STATUS": "ACCOUNTED" if posted else "UNACCOUNTED",
            "PAYMENT_STATUS_FLAG": "N", "CANCELLED_DATE": "",
            "_s": s, "_date": d, "_due": due, "_cents": cents, "_acct": acct, "_cc": cc, "_posted": posted}

    def payroll_fees_accruals(self):
        for m, abbr in MONTHS:
            d = last_business_day(m)
            ref = f"PAYROLL-{abbr}-26"
            lines, total = [], 0
            for cc in COST_CENTERS:
                c = int(self.r.uniform(60000, 140000) * self.scale ** 0.5) * 100
                total += c
                lines.append(("5100", cc, c, 0, ref, f"Payroll {COST_CENTERS[cc]}"))
            lines.append(("1010", "000", 0, total, ref, "Net payroll funding"))
            self.journal("Payroll", "Payroll", d, f"Payroll {abbr}-26", lines)
            self.bank(d, -total, "ACH", ref)

            fee = self.r.randint(32000, 61000)
            fref = f"FEE-{abbr}-26"
            self.bank(month_end(m), -fee, "FEE", fref)
            if m < 6:
                self.journal("Cash Management", "Bank Charges", month_end(m), f"Bank fees {abbr}-26",
                             [("5600", "140", fee, 0, fref, "Monthly bank service charges"),
                              ("1010", "000", 0, fee, fref, "Bank charges")])
            else:
                self.planted.append({
                    "id": "CASH_UNRECORDED_BANK_FEE", "area": "Cash Management",
                    "what": "June bank service charge on the statement but not booked in GL",
                    "reference": fref, "amount": money(fee)})

        # planted: June accrual journal created but never posted
        self.journal("Manual", "Accrual", date(2026, 6, 30), "Jun-26 facilities accrual",
                     [("5500", "140", 4_500_000, 0, "ACCR-JUN-26", "Accrue June facilities invoice"),
                      ("2100", "000", 0, 4_500_000, "ACCR-JUN-26", "Accrued liabilities")], status="U")
        self.planted.append({
            "id": "GL_UNPOSTED_JOURNAL", "area": "General Ledger",
            "what": "Period-end accrual journal saved but not posted, so it is missing from the trial balance",
            "journal_name": "Jun-26 facilities accrual", "amount": "45000.00"})

    def statements(self):
        lines = sorted(self.bank_lines, key=lambda x: (x[0], x[3]))
        bal = OPENING_CASH_CENTS
        for m, abbr in MONTHS:
            hid = self.nid("stmt", 3000)
            opening = bal
            month_lines = [l for l in lines if l[0].month == m and l[0].year == 2026]
            for n, (bd, cents, typ, ref) in enumerate(month_lines, 1):
                bal += cents
                self.t["CE_STATEMENT_LINES"].append({
                    "STATEMENT_LINE_ID": self.nid("stl", 5_000_000), "STATEMENT_HEADER_ID": hid,
                    "LINE_NUMBER": n, "BOOKING_DATE": bd.isoformat(), "AMOUNT": money(abs(cents)),
                    "FLOW_INDICATOR": "CRDT" if cents > 0 else "DBIT", "TRX_TYPE": typ,
                    "CUSTOMER_REFERENCE": ref})
            self.t["CE_STATEMENT_HEADERS"].append({
                "STATEMENT_HEADER_ID": hid, "BANK_ACCOUNT_ID": 300100, "STATEMENT_NUMBER": f"{abbr.upper()}2026",
                "STATEMENT_DATE": month_end(m).isoformat(), "OPENING_BALANCE": money(opening),
                "CLOSING_BALANCE": money(bal)})

    def build(self):
        self.reference_data()
        self.plant_master_data_duplicates()
        self.opening()
        self.receivables()
        self.payables()
        self.payroll_fees_accruals()
        self.statements()
        for c in self.t["HZ_CUST_ACCOUNTS"]:
            c.pop("_late_mean", None)
        for v in self.t["POZ_SUPPLIERS"]:
            v.pop("_pay_delay", None)
        return self


def write(b, out):
    os.makedirs(out, exist_ok=True)
    for name, rows in b.t.items():
        if not rows:
            continue
        with open(os.path.join(out, f"{name}.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            w.writeheader()
            w.writerows(rows)
    with open(os.path.join(out, "planted_issues.json"), "w") as f:
        json.dump(b.planted, f, indent=2)
    with open(os.path.join(out, "mdm_planted.json"), "w") as f:
        json.dump(getattr(b, "mdm_planted", []), f, indent=2)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--scale", type=float, default=1.0, help="1 = about 3,000 invoices; 100 = about 300,000")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    b = Builder(a.seed, a.scale).build()
    write(b, a.out)
    print({k: len(v) for k, v in b.t.items()})
    print(f"planted issues: {len(b.planted)}")


if __name__ == "__main__":
    main()
