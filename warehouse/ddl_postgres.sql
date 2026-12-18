-- Finance data warehouse: star schema for analytics and close reporting.
-- Runs locally on PostgreSQL. warehouse/ddl_redshift.sql is the same model with Amazon Redshift
-- distribution and sort keys, for deploying to Redshift.

CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS dw_stage;   -- Spark writes here first; publish swaps into dw in one transaction

-- ---------- dimensions ----------
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key INT PRIMARY KEY, full_date DATE NOT NULL, year INT, quarter INT, month INT, month_name VARCHAR(10),
    period_name VARCHAR(10), day_of_week INT, is_weekend BOOLEAN, is_month_end BOOLEAN);

CREATE TABLE IF NOT EXISTS dw.dim_account (
    account_key BIGINT PRIMARY KEY, account VARCHAR(10), cost_center VARCHAR(10), account_string VARCHAR(40),
    account_desc VARCHAR(100), account_type CHAR(1), account_class VARCHAR(20), cost_center_name VARCHAR(100));

CREATE TABLE IF NOT EXISTS dw.dim_supplier (
    supplier_key BIGINT PRIMARY KEY, supplier_name VARCHAR(100), payment_method VARCHAR(30),
    enabled_flag CHAR(1), end_date_active DATE);

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key BIGINT PRIMARY KEY, customer_name VARCHAR(100), customer_class VARCHAR(30));

-- ---------- facts ----------
CREATE TABLE IF NOT EXISTS dw.fact_gl_journal_line (
    je_header_id BIGINT, line_num INT, account_key BIGINT, date_key INT, period_name VARCHAR(10),
    je_source VARCHAR(30), je_category VARCHAR(30), journal_status CHAR(1), debit NUMERIC(18,2),
    credit NUMERIC(18,2), net_amount NUMERIC(18,2), reference VARCHAR(60),
    PRIMARY KEY (je_header_id, line_num));

CREATE TABLE IF NOT EXISTS dw.fact_ap_invoice (
    invoice_id BIGINT PRIMARY KEY, invoice_num VARCHAR(50), supplier_key BIGINT, invoice_date_key INT,
    gl_date_key INT, due_date_key INT, invoice_amount NUMERIC(18,2), paid_amount NUMERIC(18,2),
    open_amount NUMERIC(18,2), last_payment_date DATE, paid_on_time BOOLEAN, accounting_status VARCHAR(30));

CREATE TABLE IF NOT EXISTS dw.fact_ar_invoice (
    customer_trx_id BIGINT PRIMARY KEY, trx_number VARCHAR(30), customer_key BIGINT, gl_date_key INT,
    due_date_key INT, invoice_amount NUMERIC(18,2), applied_amount NUMERIC(18,2), open_amount NUMERIC(18,2),
    last_receipt_date DATE, days_to_pay INT, paid_on_time BOOLEAN);

CREATE TABLE IF NOT EXISTS dw.fact_bank_line (
    statement_line_id BIGINT PRIMARY KEY, date_key INT, amount NUMERIC(18,2), trx_type VARCHAR(20),
    reference VARCHAR(60));

-- ---------- close reports (from the lake's gold layer) ----------
CREATE TABLE IF NOT EXISTS dw.rpt_trial_balance (
    period_name VARCHAR(10), period_num INT, account_string VARCHAR(40), account VARCHAR(10), cost_center VARCHAR(10),
    account_desc VARCHAR(100), account_type CHAR(1), beginning_balance NUMERIC(18,2), period_dr NUMERIC(18,2),
    period_cr NUMERIC(18,2), ending_balance NUMERIC(18,2));
CREATE TABLE IF NOT EXISTS dw.rpt_subledger_recon (
    control_account VARCHAR(40), subledger_open NUMERIC(18,2), gl_balance NUMERIC(18,2), difference NUMERIC(18,2),
    explained_by_unaccounted_items NUMERIC(18,2), unexplained_difference NUMERIC(18,2));
CREATE TABLE IF NOT EXISTS dw.rpt_bank_rec (
    bank_statement_balance NUMERIC(18,2), deposits_in_transit NUMERIC(18,2), outstanding_payments NUMERIC(18,2),
    adjusted_bank_balance NUMERIC(18,2), gl_cash_balance NUMERIC(18,2), bank_items_not_in_gl NUMERIC(18,2),
    amount_corrections NUMERIC(18,2), adjusted_gl_balance NUMERIC(18,2), unreconciled_difference NUMERIC(18,2));
CREATE TABLE IF NOT EXISTS dw.rpt_exceptions (
    exception_id VARCHAR(40), area VARCHAR(40), reference VARCHAR(120), amount NUMERIC(18,2), detail VARCHAR(300));
CREATE TABLE IF NOT EXISTS dw.rpt_kpis (kpi VARCHAR(60), value NUMERIC(18,2));

-- load audit: one row per table per load
CREATE TABLE IF NOT EXISTS dw.load_audit (
    loaded_at TIMESTAMP DEFAULT now(), run_date DATE, as_of DATE, table_name VARCHAR(60), rows_loaded BIGINT);

CREATE INDEX IF NOT EXISTS ix_gl_account_date ON dw.fact_gl_journal_line (account_key, date_key);
CREATE INDEX IF NOT EXISTS ix_ap_supplier ON dw.fact_ap_invoice (supplier_key);
CREATE INDEX IF NOT EXISTS ix_ar_customer ON dw.fact_ar_invoice (customer_key);
