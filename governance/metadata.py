"""
The metadata catalog: one entry per warehouse table and column. It is the single source for

  * the data dictionary        (business definition, data type, sensitivity, owner, steward)
  * the source-to-target map   (Oracle Fusion source table.column -> transformation rule -> warehouse column)
  * column-level lineage       (operational DB -> bronze -> silver -> gold -> warehouse)
  * PII / sensitivity masking  (which columns analysts see masked)

jobs/governance.py checks this file against the live warehouse on every run: a column in the warehouse with no
entry here (or an entry for a column that no longer exists) fails the run as undocumented schema drift.

Classification levels (see governance/POLICY.md):
  Public        safe to publish
  Internal      employees only (the default for operational finance data)
  Confidential  named counterparties (supplier and customer names); masked for the analyst role
  Restricted    bank account numbers and personal data; never leaves the operational database
"""

OWNERS = {
    "GL": ("Controller", "GL Accountant (data steward)"),
    "AP": ("AP Manager", "AP Specialist (data steward)"),
    "AR": ("AR / Credit Manager", "Collections Analyst (data steward)"),
    "CE": ("Treasury Manager", "Cash Accountant (data steward)"),
    "REF": ("Finance Systems Lead", "Finance Data Analyst (data steward)"),
    "CLOSE": ("Controller", "Finance Data Analyst (data steward)"),
}

# column: (business definition, classification, source "TABLE.COLUMN" or layer, transformation rule)
TABLES = {
    "dim_date": dict(domain="REF", grain="one row per calendar day of 2026", source="GL_PERIODS + generated calendar",
        desc="Calendar and fiscal period for every day, used to slice every fact by day, month, quarter and period.",
        columns={
            "date_key": ("Surrogate key, the date as YYYYMMDD", "Internal", "generated", "year*10000 + month*100 + day"),
            "full_date": ("Calendar date", "Internal", "generated", "sequence of dates 2026-01-01 to 2026-12-31"),
            "year": ("Calendar year", "Internal", "generated", "year(full_date)"),
            "quarter": ("Calendar quarter 1-4", "Internal", "generated", "quarter(full_date)"),
            "month": ("Month number 1-12", "Internal", "generated", "month(full_date)"),
            "month_name": ("Month name", "Internal", "generated", "date_format(full_date, 'MMMM')"),
            "period_name": ("Fusion accounting period, e.g. Jun-26", "Internal", "GL_PERIODS.PERIOD_NAME", "join on start_date <= full_date <= end_date"),
            "day_of_week": ("Day of week, 1 = Sunday", "Internal", "generated", "dayofweek(full_date)"),
            "is_weekend": ("True on Saturday and Sunday", "Internal", "generated", "day_of_week in (1, 7)"),
            "is_month_end": ("True on the last day of the month", "Internal", "generated", "full_date = last_day(full_date)"),
        }),
    "dim_account": dict(domain="GL", grain="one row per GL account combination", source="GL_CODE_COMBINATIONS",
        desc="Chart of accounts: company-cost center-account combinations with type and reporting class.",
        columns={
            "account_key": ("Surrogate key for the account combination", "Internal", "GL_CODE_COMBINATIONS.CODE_COMBINATION_ID", "direct"),
            "account": ("Natural account segment, e.g. 1010", "Internal", "GL_CODE_COMBINATIONS.SEGMENT3", "direct"),
            "cost_center": ("Cost center segment, e.g. 110", "Internal", "GL_CODE_COMBINATIONS.SEGMENT2", "direct"),
            "account_string": ("Full account combination company-cost center-account", "Internal", "GL_CODE_COMBINATIONS.CONCATENATED_SEGMENTS", "direct"),
            "account_desc": ("Account description", "Internal", "GL_CODE_COMBINATIONS.DESCRIPTION", "direct"),
            "account_type": ("Fusion account type: A asset, L liability, O equity, R revenue, E expense", "Internal", "GL_CODE_COMBINATIONS.ACCOUNT_TYPE", "direct"),
            "account_class": ("Reporting class: Asset, Liability, Equity, Revenue, Expense", "Internal", "GL_CODE_COMBINATIONS.ACCOUNT_TYPE", "decode A/L/O/R/E to class names"),
            "cost_center_name": ("Cost center name, e.g. Field Services", "Internal", "GL_CODE_COMBINATIONS.COST_CENTER_NAME", "direct"),
        }),
    "dim_supplier": dict(domain="AP", grain="one row per supplier", source="POZ_SUPPLIERS",
        desc="Suppliers the company pays, with payment method and active status.",
        columns={
            "supplier_key": ("Surrogate key for the supplier", "Internal", "POZ_SUPPLIERS.VENDOR_ID", "direct"),
            "supplier_name": ("Supplier legal name", "Confidential", "POZ_SUPPLIERS.VENDOR_NAME", "trim"),
            "payment_method": ("How the supplier is paid: CHECK, EFT, WIRE", "Internal", "POZ_SUPPLIERS.PAYMENT_METHOD_CODE", "direct"),
            "enabled_flag": ("Y if the supplier may be paid", "Internal", "POZ_SUPPLIERS.ENABLED_FLAG", "direct"),
            "end_date_active": ("Date after which the supplier is inactive", "Internal", "POZ_SUPPLIERS.END_DATE_ACTIVE", "cast to date"),
        }),
    "dim_customer": dict(domain="AR", grain="one row per customer account", source="HZ_CUST_ACCOUNTS",
        desc="Customer accounts the company bills, with customer class.",
        columns={
            "customer_key": ("Surrogate key for the customer account", "Internal", "HZ_CUST_ACCOUNTS.CUST_ACCOUNT_ID", "direct"),
            "customer_name": ("Customer account name", "Confidential", "HZ_CUST_ACCOUNTS.ACCOUNT_NAME", "trim"),
            "customer_class": ("Customer class: COMMERCIAL, INDUSTRIAL, MUNICIPAL", "Internal", "HZ_CUST_ACCOUNTS.CUSTOMER_CLASS_CODE", "direct"),
        }),
    "fact_gl_journal_line": dict(domain="GL", grain="one row per journal line", source="GL_JE_LINES + GL_JE_HEADERS",
        desc="Every General Ledger journal line with its account, date, source and posting status.",
        columns={
            "je_header_id": ("Journal identifier", "Internal", "GL_JE_LINES.JE_HEADER_ID", "direct"),
            "line_num": ("Line number within the journal", "Internal", "GL_JE_LINES.JE_LINE_NUM", "direct"),
            "account_key": ("Account combination charged", "Internal", "GL_JE_LINES.CODE_COMBINATION_ID", "lookup dim_account"),
            "date_key": ("Accounting date", "Internal", "GL_JE_LINES.EFFECTIVE_DATE", "to YYYYMMDD key"),
            "period_name": ("Accounting period", "Internal", "GL_JE_LINES.PERIOD_NAME", "direct"),
            "je_source": ("Subledger or origin: Payables, Receivables, Manual...", "Internal", "GL_JE_HEADERS.JE_SOURCE", "join on JE_HEADER_ID"),
            "je_category": ("Journal category, e.g. Purchase Invoices", "Internal", "GL_JE_HEADERS.JE_CATEGORY", "join on JE_HEADER_ID"),
            "journal_status": ("P posted, U unposted", "Internal", "GL_JE_HEADERS.STATUS", "join on JE_HEADER_ID"),
            "debit": ("Accounted debit, USD", "Internal", "GL_JE_LINES.ACCOUNTED_DR", "null -> 0"),
            "credit": ("Accounted credit, USD", "Internal", "GL_JE_LINES.ACCOUNTED_CR", "null -> 0"),
            "net_amount": ("Debit minus credit", "Internal", "GL_JE_LINES.ACCOUNTED_DR, ACCOUNTED_CR", "debit - credit"),
            "reference": ("Source document reference (invoice or receipt id)", "Internal", "GL_JE_LINES.REFERENCE_1", "direct"),
        }),
    "fact_ap_invoice": dict(domain="AP", grain="one row per supplier invoice", source="AP_INVOICES_ALL + AP_INVOICE_PAYMENTS_ALL + AP_CHECKS_ALL",
        desc="Supplier invoices with amount paid, amount open and whether payment was on time.",
        columns={
            "invoice_id": ("Invoice identifier", "Internal", "AP_INVOICES_ALL.INVOICE_ID", "direct"),
            "invoice_num": ("Supplier's invoice number", "Internal", "AP_INVOICES_ALL.INVOICE_NUM", "direct"),
            "supplier_key": ("Supplier", "Internal", "AP_INVOICES_ALL.VENDOR_ID", "lookup dim_supplier"),
            "invoice_date_key": ("Invoice date", "Internal", "AP_INVOICES_ALL.INVOICE_DATE", "to YYYYMMDD key"),
            "gl_date_key": ("Accounting date", "Internal", "AP_INVOICES_ALL.GL_DATE", "to YYYYMMDD key"),
            "due_date_key": ("Payment due date", "Internal", "AP_INVOICES_ALL.DUE_DATE", "to YYYYMMDD key"),
            "invoice_amount": ("Invoice amount, USD", "Internal", "AP_INVOICES_ALL.INVOICE_AMOUNT", "direct; excludes cancelled invoices"),
            "paid_amount": ("Amount paid to date, USD", "Internal", "AP_INVOICE_PAYMENTS_ALL.AMOUNT", "sum per invoice where payment date <= as-of"),
            "open_amount": ("Amount still owed, USD", "Internal", "AP_INVOICES_ALL.INVOICE_AMOUNT, AP_INVOICE_PAYMENTS_ALL.AMOUNT", "invoice_amount - paid_amount"),
            "last_payment_date": ("Date of the last payment", "Internal", "AP_CHECKS_ALL.CHECK_DATE", "max per invoice via AP_INVOICE_PAYMENTS_ALL.CHECK_ID"),
            "paid_on_time": ("True if fully paid on or before the due date", "Internal", "derived", "open_amount = 0 and last_payment_date <= due_date"),
            "accounting_status": ("ACCOUNTED or UNACCOUNTED (not yet transferred to GL)", "Internal", "AP_INVOICES_ALL.ACCOUNTING_STATUS", "direct"),
        }),
    "fact_ar_invoice": dict(domain="AR", grain="one row per customer invoice", source="RA_CUSTOMER_TRX_ALL + AR_RECEIVABLE_APPLICATIONS_ALL + AR_CASH_RECEIPTS_ALL",
        desc="Customer invoices with cash applied, amount open and days taken to pay.",
        columns={
            "customer_trx_id": ("Invoice identifier", "Internal", "RA_CUSTOMER_TRX_ALL.CUSTOMER_TRX_ID", "direct"),
            "trx_number": ("Invoice number", "Internal", "RA_CUSTOMER_TRX_ALL.TRX_NUMBER", "direct"),
            "customer_key": ("Customer", "Internal", "RA_CUSTOMER_TRX_ALL.BILL_TO_CUSTOMER_ID", "lookup dim_customer"),
            "gl_date_key": ("Accounting date", "Internal", "RA_CUSTOMER_TRX_ALL.GL_DATE", "to YYYYMMDD key"),
            "due_date_key": ("Payment due date", "Internal", "RA_CUSTOMER_TRX_ALL.DUE_DATE", "to YYYYMMDD key"),
            "invoice_amount": ("Invoice amount, USD", "Internal", "RA_CUSTOMER_TRX_ALL.AMOUNT_DUE_ORIGINAL", "direct"),
            "applied_amount": ("Cash applied to date, USD", "Internal", "AR_RECEIVABLE_APPLICATIONS_ALL.AMOUNT_APPLIED", "sum per invoice where status = APP and apply date <= as-of"),
            "open_amount": ("Amount still owed by the customer, USD", "Internal", "derived", "invoice_amount - applied_amount"),
            "last_receipt_date": ("Date of the last cash applied", "Internal", "AR_RECEIVABLE_APPLICATIONS_ALL.APPLY_DATE", "max per invoice"),
            "days_to_pay": ("Days from invoice GL date to final receipt (paid invoices only)", "Internal", "derived", "datediff(last_receipt_date, gl_date) when open_amount = 0"),
            "paid_on_time": ("True if fully paid on or before the due date", "Internal", "derived", "open_amount = 0 and last_receipt_date <= due_date"),
        }),
    "fact_bank_line": dict(domain="CE", grain="one row per bank statement line", source="CE_STATEMENT_LINES + CE_STATEMENT_HEADERS",
        desc="Every line on the operating account's bank statements.",
        columns={
            "statement_line_id": ("Statement line identifier", "Internal", "CE_STATEMENT_LINES.STATEMENT_LINE_ID", "direct"),
            "date_key": ("Booking date", "Internal", "CE_STATEMENT_LINES.BOOKING_DATE", "to YYYYMMDD key"),
            "amount": ("Signed amount, USD: positive in, negative out", "Internal", "CE_STATEMENT_LINES.AMOUNT, FLOW_INDICATOR", "amount * (1 if FLOW_INDICATOR = 'CREDIT' else -1)"),
            "trx_type": ("Bank transaction type: DEPOSIT, CHECK, FEE...", "Internal", "CE_STATEMENT_LINES.TRX_TYPE", "direct"),
            "reference": ("Customer reference used to match to GL", "Internal", "CE_STATEMENT_LINES.CUSTOMER_REFERENCE", "trim"),
        }),
    "rpt_trial_balance": dict(domain="CLOSE", grain="one row per period and account", source="gold.trial_balance",
        desc="Trial balance by period: beginning balance, period activity and ending balance.",
        columns={c: (d, "Internal", "gold.trial_balance." + c, "copied from the gold layer") for c, d in {
            "period_name": "Accounting period", "period_num": "Period number 1-12", "account_string": "Account combination",
            "account": "Natural account", "cost_center": "Cost center", "account_desc": "Account description",
            "account_type": "Fusion account type", "beginning_balance": "Balance at period start", "period_dr": "Period debits",
            "period_cr": "Period credits", "ending_balance": "Balance at period end"}.items()}),
    "rpt_subledger_recon": dict(domain="CLOSE", grain="one row per control account", source="gold.subledger_recon",
        desc="AP and AR subledger open balances reconciled to their GL control accounts.",
        columns={c: (d, "Internal", "gold.subledger_recon." + c, "copied from the gold layer") for c, d in {
            "control_account": "GL control account", "subledger_open": "Open balance in the subledger", "gl_balance": "GL balance",
            "difference": "Subledger minus GL", "explained_by_unaccounted_items": "Difference explained by items not yet in GL",
            "unexplained_difference": "Difference still unexplained (must be 0)"}.items()}),
    "rpt_bank_rec": dict(domain="CLOSE", grain="one row per as-of date", source="gold.bank_rec",
        desc="Bank statement balance reconciled to the GL cash balance.",
        columns={c: (d, "Internal", "gold.bank_rec." + c, "copied from the gold layer") for c, d in {
            "bank_statement_balance": "Bank balance at as-of date", "deposits_in_transit": "Booked in GL, not yet on statement",
            "outstanding_payments": "Paid in GL, not yet cleared", "adjusted_bank_balance": "Bank balance after reconciling items",
            "gl_cash_balance": "GL account 1010 balance", "bank_items_not_in_gl": "Bank fees and items missing from GL",
            "amount_corrections": "Transposition and amount errors", "adjusted_gl_balance": "GL balance after reconciling items",
            "unreconciled_difference": "Adjusted bank minus adjusted GL (must be 0)"}.items()}),
    "rpt_exceptions": dict(domain="CLOSE", grain="one row per close exception", source="gold.exceptions",
        desc="Problems the close checks found, for follow-up by the owning team.",
        columns={c: (d, "Internal", "gold.exceptions." + c, "copied from the gold layer") for c, d in {
            "exception_id": "Exception type", "area": "Owning area", "reference": "Document or counterparty",
            "amount": "Amount at stake, USD", "detail": "What was found"}.items()}),
    "rpt_kpis": dict(domain="CLOSE", grain="one row per KPI", source="gold.kpis",
        desc="Close KPIs: DSO, DPO, cash balance and 30-day cash projection.",
        columns={"kpi": ("KPI name", "Internal", "gold.kpis.kpi", "copied from the gold layer"),
                 "value": ("KPI value", "Internal", "gold.kpis.value", "copied from the gold layer")}),
    "load_audit": dict(domain="REF", grain="one row per table per load", source="load_warehouse job",
        desc="Rows loaded into each warehouse table on each run.",
        columns={"loaded_at": ("Load timestamp", "Internal", "load_warehouse", "now()"),
                 "run_date": ("Pipeline run date", "Internal", "load_warehouse", "--run-date"),
                 "as_of": ("Close as-of date", "Internal", "load_warehouse", "--as-of"),
                 "table_name": ("Warehouse table", "Internal", "load_warehouse", "table loaded"),
                 "rows_loaded": ("Rows loaded", "Internal", "load_warehouse", "count of rows written")}),
}

# exception references and details name the supplier or customer
for _c in ("reference", "detail"):
    _d, _, _s, _r = TABLES["rpt_exceptions"]["columns"][_c]
    TABLES["rpt_exceptions"]["columns"][_c] = (_d, "Confidential", _s, _r)

# Business glossary: the terms finance users and analysts must agree on.
GLOSSARY = {
    "Trial balance": "List of every GL account with its balance; total debits must equal total credits.",
    "Posted journal": "A journal entry that has been posted to the GL (status P) and therefore affects balances.",
    "Subledger": "The detailed ledger behind a GL control account: Payables for AP, Receivables for AR.",
    "Control account": "A GL account (AP 2000, AR 1200) whose balance must equal its subledger's open balance.",
    "Subledger reconciliation": "Proof that a control account's GL balance equals the subledger, with every difference explained.",
    "Bank reconciliation": "Proof that the bank statement balance and the GL cash balance agree after timing items.",
    "Deposit in transit": "Cash recorded in the GL that the bank has not yet shown on the statement.",
    "Outstanding payment": "A payment recorded in the GL that has not yet cleared the bank.",
    "Open amount": "The part of an invoice not yet paid (AP) or collected (AR).",
    "Aging bucket": "Group of open invoices by days past due: Current, 1-30, 31-60, 61-90, over 90.",
    "DSO (Days Sales Outstanding)": "Open AR / revenue x days in period: how long customers take to pay on average.",
    "DPO (Days Payable Outstanding)": "Open AP / expenses x days in period: how long the company takes to pay suppliers.",
    "Paid on time": "Fully paid on or before the due date.",
    "Unaccounted invoice": "An AP invoice validated in Payables but not yet transferred to the GL.",
    "Unapplied receipt": "Customer cash received but not yet matched to an invoice.",
    "Watermark": "The latest LAST_UPDATE_DATE already extracted for a table; the next run reads only newer rows.",
    "Quarantine": "Rows that failed type or rule checks, set aside with the reason instead of being dropped.",
    "Golden record": "The single trusted version of a supplier or customer after duplicates are merged.",
    "Data steward": "The person accountable for a dataset's definitions and for fixing its quality issues.",
}

# Data quality rules per table: (rule_id, dimension, description, SQL returning the count of FAILING rows, total-rows SQL)
DQ_RULES = [
    ("GL-C1", "Completeness", "Every journal line has an account, date and period", "fact_gl_journal_line",
     "select count(*) from dw.fact_gl_journal_line where account_key is null or date_key is null or period_name is null"),
    ("GL-U1", "Uniqueness", "Journal line key (je_header_id, line_num) is unique", "fact_gl_journal_line",
     "select count(*) - count(distinct (je_header_id, line_num)) from dw.fact_gl_journal_line"),
    ("GL-V1", "Validity", "Journal status is P or U", "fact_gl_journal_line",
     "select count(*) from dw.fact_gl_journal_line where journal_status not in ('P', 'U')"),
    ("GL-V2", "Validity", "Debits and credits are not negative and a line is not both", "fact_gl_journal_line",
     "select count(*) from dw.fact_gl_journal_line where debit < 0 or credit < 0 or (debit > 0 and credit > 0)"),
    ("GL-A1", "Accuracy", "Every posted journal balances (debits = credits)", "fact_gl_journal_line",
     "select count(*) from (select je_header_id from dw.fact_gl_journal_line where journal_status = 'P' group by 1 having sum(debit) <> sum(credit)) x"),
    ("GL-K1", "Consistency", "Every journal line's account exists in dim_account", "fact_gl_journal_line",
     "select count(*) from dw.fact_gl_journal_line f left join dw.dim_account a using (account_key) where a.account_key is null"),
    ("GL-T1", "Timeliness", "Journal lines dated after the as-of date", "fact_gl_journal_line",
     "select count(*) from dw.fact_gl_journal_line f join dw.dim_date d using (date_key) where d.full_date > %(as_of)s"),
    ("AP-C1", "Completeness", "Every invoice has a supplier, due date and amount", "fact_ap_invoice",
     "select count(*) from dw.fact_ap_invoice where supplier_key is null or due_date_key is null or invoice_amount is null"),
    ("AP-U1", "Uniqueness", "No supplier has the same invoice number twice (duplicate payment risk)", "fact_ap_invoice",
     "select coalesce(sum(n - 1), 0) from (select supplier_key, invoice_num, count(*) n from dw.fact_ap_invoice group by 1, 2 having count(*) > 1) x"),
    ("AP-V1", "Validity", "Open amount is between 0 and the invoice amount", "fact_ap_invoice",
     "select count(*) from dw.fact_ap_invoice where open_amount < 0 or open_amount > invoice_amount"),
    ("AP-A1", "Accuracy", "Invoices validated in Payables but not accounted in GL", "fact_ap_invoice",
     "select count(*) from dw.fact_ap_invoice where accounting_status <> 'ACCOUNTED'"),
    ("AP-K1", "Consistency", "Every invoice's supplier exists in dim_supplier", "fact_ap_invoice",
     "select count(*) from dw.fact_ap_invoice f left join dw.dim_supplier s using (supplier_key) where s.supplier_key is null"),
    ("AP-K2", "Consistency", "Invoices from suppliers that were inactive on the invoice date", "fact_ap_invoice",
     "select count(*) from dw.fact_ap_invoice f join dw.dim_supplier s using (supplier_key) join dw.dim_date d on d.date_key = f.invoice_date_key where d.full_date > s.end_date_active or (s.enabled_flag = 'N' and s.end_date_active is null)"),
    ("AR-C1", "Completeness", "Every invoice has a customer, due date and amount", "fact_ar_invoice",
     "select count(*) from dw.fact_ar_invoice where customer_key is null or due_date_key is null or invoice_amount is null"),
    ("AR-V1", "Validity", "Open amount is between 0 and the invoice amount", "fact_ar_invoice",
     "select count(*) from dw.fact_ar_invoice where open_amount < 0 or open_amount > invoice_amount"),
    ("AR-V2", "Validity", "Days to pay is not negative", "fact_ar_invoice",
     "select count(*) from dw.fact_ar_invoice where days_to_pay < 0"),
    ("AR-K1", "Consistency", "Every invoice's customer exists in dim_customer", "fact_ar_invoice",
     "select count(*) from dw.fact_ar_invoice f left join dw.dim_customer c using (customer_key) where c.customer_key is null"),
    ("CE-C1", "Completeness", "Every bank line has a date, amount and type", "fact_bank_line",
     "select count(*) from dw.fact_bank_line where date_key is null or amount is null or trx_type is null"),
    ("CE-U1", "Uniqueness", "Statement line id is unique", "fact_bank_line",
     "select count(*) - count(distinct statement_line_id) from dw.fact_bank_line"),
    ("CE-A1", "Accuracy", "Bank reconciliation leaves no unreconciled difference", "rpt_bank_rec",
     "select count(*) from dw.rpt_bank_rec where unreconciled_difference <> 0"),
    ("CL-A1", "Accuracy", "Subledger reconciliations have no unexplained difference", "rpt_subledger_recon",
     "select count(*) from dw.rpt_subledger_recon where unexplained_difference <> 0"),
    ("MD-U1", "Uniqueness", "Suppliers that look like duplicates of another supplier (see MDM match report)", "dim_supplier", None),
    ("MD-U2", "Uniqueness", "Customers that look like duplicates of another customer (see MDM match report)", "dim_customer", None),
]
