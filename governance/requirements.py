"""
Business requirements, user stories and their UAT acceptance tests. jobs/uat_traceability.py runs every test
after each pipeline run and writes the requirements traceability matrix (requirement -> story -> test -> result,
with the evidence value), so sign-off is backed by numbers from the run, not by a checkbox.

Each test is (test_id, requirement_id, story, acceptance criterion, check name). The check names are implemented
in jobs/uat_traceability.py.
"""

REQUIREMENTS = {
    "FR-01": ("Data integration", "Extract GL, AP, AR and Cash Management data from the Oracle Fusion operational database every weekday without re-reading unchanged rows."),
    "FR-02": ("Data quality", "Stop the pipeline before reporting if source data fails an integrity check, and keep rejected rows with the reason."),
    "FR-03": ("Reconciliation", "Reconcile AP and AR subledgers to their GL control accounts and explain every difference."),
    "FR-04": ("Reconciliation", "Reconcile the bank statement to the GL cash account to a zero unreconciled difference."),
    "FR-05": ("Close exceptions", "List duplicate invoices, payments to inactive suppliers, unposted journals, unapplied receipts, unrecorded bank fees and transposition errors for follow-up."),
    "FR-06": ("Financial reporting", "Produce the Oracle Fusion-style trial balance, income statement, journal, AP aging, AR aging and bank reconciliation reports as PDF and Excel."),
    "FR-07": ("Analytics", "Load a star-schema warehouse and answer the finance team's analytical questions from it."),
    "FR-08": ("Analytics", "Give finance leadership a dashboard of close KPIs (DSO, DPO, cash, aging) with written insights."),
    "FR-09": ("Data governance", "Document every warehouse column (definition, owner, steward, sensitivity, source) and fail on undocumented changes."),
    "FR-10": ("Data governance", "Mask supplier and customer names for analysts who do not need them."),
    "FR-11": ("Master data", "Find suppliers and customers entered more than once and propose a golden record."),
    "FR-12": ("Predictive analytics", "Rank open customer invoices by the risk of late payment so collections can start with the riskiest dollars."),
    "FR-13": ("Predictive analytics", "Forecast the next 30 days of net cash flow."),
    "FR-14": ("Audit analytics", "Flag unusual journals and test supplier invoice amounts against Benford's law."),
    "NFR-01": ("Operations", "Every task sends metrics to Datadog, and failures alert the on-call channel."),
    "NFR-02": ("Performance", "A full daily run finishes in under 15 minutes on a single machine."),
}

TESTS = [
    ("UAT-01", "FR-01", "As a finance data engineer, I want only changed rows extracted, so that daily runs stay fast.",
     "Every source GL line appears in the warehouse exactly once", "gl_complete_once"),
    ("UAT-02", "FR-02", "As a controller, I want bad data stopped before it reaches a report.",
     "The data quality gate passed with zero failed checks for this run", "dq_gate_passed"),
    ("UAT-03", "FR-03", "As an AP manager, I want the AP subledger tied to GL 2000.",
     "AP and AR subledger reconciliations have zero unexplained difference", "subledger_tied"),
    ("UAT-04", "FR-04", "As a treasury manager, I want the bank reconciled to the GL every day.",
     "Bank reconciliation unreconciled difference is 0.00", "bank_rec_tied"),
    ("UAT-05", "FR-05", "As a controller, I want every known close problem listed with its amount.",
     "Close exceptions are listed, each with an area, reference and amount", "exceptions_listed"),
    ("UAT-06", "FR-06", "As an accountant, I want the standard Fusion reports without running them by hand.",
     "Six report PDFs and one Excel workbook exist, and every report control check passed", "oracle_reports_ok"),
    ("UAT-07", "FR-06", "As a GL accountant, I want a trial balance that balances.",
     "Trial balance period debits equal period credits", "trial_balance_balances"),
    ("UAT-08", "FR-07", "As an FP&A analyst, I want to slice spend by month, supplier and cost center.",
     "Warehouse row counts match the data lake and posted GL nets to zero", "warehouse_matches"),
    ("UAT-09", "FR-08", "As a CFO, I want the close KPIs on one page.",
     "Dashboard exists and shows DSO, DPO, cash balance and close exceptions", "dashboard_ok"),
    ("UAT-10", "FR-09", "As a data steward, I want every column defined and owned.",
     "Every warehouse column is documented; zero undocumented columns", "catalog_complete"),
    ("UAT-11", "FR-10", "As a data protection lead, I want names hidden from the analyst role.",
     "The analyst role cannot read dw tables, and dw_analyst shows masked supplier names", "masking_enforced"),
    ("UAT-12", "FR-11", "As an AP manager, I want duplicate suppliers found before they cause duplicate payments.",
     "Every planted duplicate supplier and customer is found, with no extra matches", "mdm_finds_planted"),
    ("UAT-13", "FR-12", "As a collections manager, I want to know which invoices to chase first.",
     "Late-payment model beats the customer-class baseline on ROC AUC in the held-out month", "late_model_beats_baseline"),
    ("UAT-14", "FR-13", "As a treasury manager, I want a 30-day cash outlook.",
     "Cash forecast beats the seasonal-naive baseline in the backtest month and covers the next 30 days", "cash_forecast_ok"),
    ("UAT-15", "FR-14", "As an internal auditor, I want unusual journals surfaced.",
     "The planted unposted accrual journal is in the top 25 anomalies, and Benford's test ran", "anomaly_finds_unposted"),
    ("UAT-16", "NFR-01", "As the on-call engineer, I want every failure to alert me.",
     "Every monitor in monitoring/datadog_monitors.json queries a metric that a job sends", "monitors_wired"),
]
