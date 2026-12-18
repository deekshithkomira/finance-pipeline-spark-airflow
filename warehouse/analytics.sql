-- Analytical questions answered from the warehouse star schema.
-- Each query starts with "-- name:" and "-- question:" lines; jobs/warehouse_report.py runs them all
-- and puts the answers in the report. All of them run unchanged on Redshift.

-- name: income_statement_by_month
-- question: What were revenue, expenses and net income each month?
SELECT d.period_name,
       SUM(CASE WHEN a.account_class = 'Revenue' THEN -f.net_amount ELSE 0 END) AS revenue,
       SUM(CASE WHEN a.account_class = 'Expense' THEN f.net_amount ELSE 0 END)  AS expenses,
       SUM(CASE WHEN a.account_class IN ('Revenue', 'Expense') THEN -f.net_amount ELSE 0 END) AS net_income
FROM dw.fact_gl_journal_line f
JOIN dw.dim_account a USING (account_key)
JOIN dw.dim_date d USING (date_key)
WHERE f.journal_status = 'P'
GROUP BY d.period_name, d.month
ORDER BY d.month;

-- name: top_suppliers_by_spend
-- question: Which 10 suppliers did we spend the most with this year, and what share of total spend is that?
SELECT s.supplier_name,
       SUM(f.invoice_amount) AS spend,
       COUNT(*) AS invoices,
       ROUND(100.0 * SUM(f.invoice_amount) / SUM(SUM(f.invoice_amount)) OVER (), 1) AS pct_of_total_spend
FROM dw.fact_ap_invoice f JOIN dw.dim_supplier s USING (supplier_key)
GROUP BY s.supplier_name
ORDER BY spend DESC
LIMIT 10;

-- name: spend_by_cost_center
-- question: How much did each cost center spend, by quarter?
SELECT a.cost_center_name,
       SUM(CASE WHEN d.quarter = 1 THEN f.net_amount ELSE 0 END) AS q1,
       SUM(CASE WHEN d.quarter = 2 THEN f.net_amount ELSE 0 END) AS q2,
       SUM(f.net_amount) AS ytd
FROM dw.fact_gl_journal_line f
JOIN dw.dim_account a USING (account_key)
JOIN dw.dim_date d USING (date_key)
WHERE f.journal_status = 'P' AND a.account_class = 'Expense'
GROUP BY a.cost_center_name
ORDER BY ytd DESC;

-- name: ap_on_time_payment_rate
-- question: What share of supplier invoices did we pay on or before the due date, by month invoiced?
SELECT d.period_name,
       COUNT(*) FILTER (WHERE f.paid_on_time IS NOT NULL) AS fully_paid_invoices,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.paid_on_time) / NULLIF(COUNT(*) FILTER (WHERE f.paid_on_time IS NOT NULL), 0), 1) AS pct_paid_on_time
FROM dw.fact_ap_invoice f JOIN dw.dim_date d ON d.date_key = f.gl_date_key
GROUP BY d.period_name, d.month
ORDER BY d.month;

-- name: collections_by_customer_class
-- question: How fast does each type of customer pay, and how often on time?
SELECT c.customer_class,
       COUNT(*) FILTER (WHERE f.days_to_pay IS NOT NULL) AS paid_invoices,
       ROUND(AVG(f.days_to_pay), 1) AS avg_days_to_pay,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.paid_on_time) / NULLIF(COUNT(*) FILTER (WHERE f.paid_on_time IS NOT NULL), 0), 1) AS pct_paid_on_time,
       SUM(f.open_amount) AS still_open
FROM dw.fact_ar_invoice f JOIN dw.dim_customer c USING (customer_key)
GROUP BY c.customer_class
ORDER BY avg_days_to_pay DESC;

-- name: collections_worklist
-- question: Which 10 customers owe the most money that is more than 90 days past due?
SELECT c.customer_name, c.customer_class,
       SUM(f.open_amount) AS over_90_days,
       COUNT(*) AS invoices,
       MIN(d.full_date) AS oldest_due_date
FROM dw.fact_ar_invoice f
JOIN dw.dim_customer c USING (customer_key)
JOIN dw.dim_date d ON d.date_key = f.due_date_key
WHERE f.open_amount > 0
  AND d.full_date < (SELECT MAX(as_of) FROM dw.load_audit) - 90
GROUP BY c.customer_name, c.customer_class
ORDER BY over_90_days DESC
LIMIT 10;

-- name: monthly_cash_movement
-- question: How much cash came in and went out through the bank each month?
SELECT d.period_name,
       SUM(CASE WHEN b.amount > 0 THEN b.amount ELSE 0 END) AS cash_in,
       SUM(CASE WHEN b.amount < 0 THEN -b.amount ELSE 0 END) AS cash_out,
       SUM(b.amount) AS net_cash_flow
FROM dw.fact_bank_line b JOIN dw.dim_date d USING (date_key)
GROUP BY d.period_name, d.month
ORDER BY d.month;
