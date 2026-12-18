-- Operational (OLTP) database: the transactional system the pipeline extracts from.
-- Modeled on Oracle Fusion's GL, Payables, Receivables and Cash Management tables (trimmed), in PostgreSQL.
-- Normalized, with primary and foreign keys, and a LAST_UPDATE_DATE audit column on every table
-- (Fusion carries the same column), which the Spark extract uses as its incremental watermark.

DROP SCHEMA IF EXISTS fusion CASCADE;
CREATE SCHEMA fusion;
SET search_path TO fusion;

CREATE TABLE gl_code_combinations (
    code_combination_id BIGINT PRIMARY KEY,
    segment1 VARCHAR(10) NOT NULL, segment2 VARCHAR(10) NOT NULL, segment3 VARCHAR(10) NOT NULL,
    concatenated_segments VARCHAR(40) NOT NULL, account_type CHAR(1) NOT NULL,
    description VARCHAR(100), cost_center_name VARCHAR(100), enabled_flag CHAR(1) NOT NULL,
    last_update_date TIMESTAMP);

CREATE TABLE gl_periods (
    period_name VARCHAR(10) PRIMARY KEY, period_num INT NOT NULL, period_year INT NOT NULL,
    start_date DATE NOT NULL, end_date DATE NOT NULL, closing_status CHAR(1) NOT NULL,
    last_update_date TIMESTAMP);

CREATE TABLE gl_je_headers (
    je_header_id BIGINT PRIMARY KEY, ledger_id INT NOT NULL, je_source VARCHAR(30) NOT NULL,
    je_category VARCHAR(30) NOT NULL, period_name VARCHAR(10) NOT NULL REFERENCES gl_periods,
    name VARCHAR(100) NOT NULL, status CHAR(1) NOT NULL, default_effective_date DATE NOT NULL,
    currency_code CHAR(3) NOT NULL, running_total_dr NUMERIC(18,2), running_total_cr NUMERIC(18,2),
    last_update_date TIMESTAMP);

CREATE TABLE gl_je_lines (
    je_header_id BIGINT NOT NULL REFERENCES gl_je_headers, je_line_num INT NOT NULL,
    code_combination_id BIGINT NOT NULL REFERENCES gl_code_combinations, period_name VARCHAR(10) NOT NULL,
    effective_date DATE NOT NULL, accounted_dr NUMERIC(18,2), accounted_cr NUMERIC(18,2),
    reference_1 VARCHAR(60), description VARCHAR(240), last_update_date TIMESTAMP,
    PRIMARY KEY (je_header_id, je_line_num));

CREATE TABLE poz_suppliers (
    vendor_id BIGINT PRIMARY KEY, segment1 VARCHAR(30) NOT NULL, vendor_name VARCHAR(100) NOT NULL,
    vendor_type_lookup_code VARCHAR(30), payment_method_code VARCHAR(30), terms_days INT,
    enabled_flag CHAR(1) NOT NULL, end_date_active DATE, last_update_date TIMESTAMP);

CREATE TABLE ap_invoices_all (
    invoice_id BIGINT PRIMARY KEY, invoice_num VARCHAR(50) NOT NULL,
    vendor_id BIGINT NOT NULL REFERENCES poz_suppliers, invoice_date DATE NOT NULL, gl_date DATE NOT NULL,
    due_date DATE NOT NULL, invoice_amount NUMERIC(18,2) NOT NULL, invoice_currency_code CHAR(3) NOT NULL,
    dist_account VARCHAR(10), dist_cost_center VARCHAR(10), approval_status VARCHAR(30),
    validation_status VARCHAR(30), accounting_status VARCHAR(30), payment_status_flag CHAR(1),
    cancelled_date DATE, last_update_date TIMESTAMP);

CREATE TABLE ap_checks_all (
    check_id BIGINT PRIMARY KEY, check_number BIGINT NOT NULL, vendor_id BIGINT NOT NULL REFERENCES poz_suppliers,
    vendor_name VARCHAR(100), check_date DATE NOT NULL, amount NUMERIC(18,2) NOT NULL,
    payment_method_code VARCHAR(30), bank_account_id BIGINT, status_lookup_code VARCHAR(30),
    last_update_date TIMESTAMP);

CREATE TABLE ap_invoice_payments_all (
    invoice_payment_id BIGINT PRIMARY KEY, invoice_id BIGINT NOT NULL REFERENCES ap_invoices_all,
    check_id BIGINT NOT NULL REFERENCES ap_checks_all, amount NUMERIC(18,2) NOT NULL,
    accounting_date DATE NOT NULL, posted_flag CHAR(1), last_update_date TIMESTAMP);

CREATE TABLE hz_cust_accounts (
    cust_account_id BIGINT PRIMARY KEY, account_number VARCHAR(30) NOT NULL, account_name VARCHAR(100) NOT NULL,
    customer_class_code VARCHAR(30), terms_days INT, last_update_date TIMESTAMP);

CREATE TABLE ra_customer_trx_all (
    customer_trx_id BIGINT PRIMARY KEY, trx_number VARCHAR(30) NOT NULL,
    bill_to_customer_id BIGINT NOT NULL REFERENCES hz_cust_accounts, cust_trx_type_name VARCHAR(30),
    trx_date DATE NOT NULL, gl_date DATE NOT NULL, due_date DATE NOT NULL, invoice_currency_code CHAR(3),
    amount_due_original NUMERIC(18,2) NOT NULL, revenue_account VARCHAR(10), cost_center VARCHAR(10),
    complete_flag CHAR(1), posted_flag CHAR(1), last_update_date TIMESTAMP);

CREATE TABLE ar_cash_receipts_all (
    cash_receipt_id BIGINT PRIMARY KEY, receipt_number VARCHAR(30) NOT NULL UNIQUE,
    pay_from_customer BIGINT NOT NULL REFERENCES hz_cust_accounts, receipt_date DATE NOT NULL,
    gl_date DATE NOT NULL, amount NUMERIC(18,2) NOT NULL, currency_code CHAR(3), remit_bank_acct_id BIGINT,
    receipt_method VARCHAR(30), status VARCHAR(10) NOT NULL, last_update_date TIMESTAMP);

CREATE TABLE ar_receivable_applications_all (
    receivable_application_id BIGINT PRIMARY KEY,
    cash_receipt_id BIGINT NOT NULL REFERENCES ar_cash_receipts_all,
    applied_customer_trx_id BIGINT REFERENCES ra_customer_trx_all, amount_applied NUMERIC(18,2) NOT NULL,
    apply_date DATE NOT NULL, gl_date DATE NOT NULL, status VARCHAR(10) NOT NULL, last_update_date TIMESTAMP);

CREATE TABLE ce_bank_accounts (
    bank_account_id BIGINT PRIMARY KEY, bank_account_name VARCHAR(100) NOT NULL, bank_account_num VARCHAR(30),
    currency_code CHAR(3), asset_code_combination_id BIGINT REFERENCES gl_code_combinations,
    last_update_date TIMESTAMP);

CREATE TABLE ce_statement_headers (
    statement_header_id BIGINT PRIMARY KEY, bank_account_id BIGINT NOT NULL REFERENCES ce_bank_accounts,
    statement_number VARCHAR(30) NOT NULL, statement_date DATE NOT NULL,
    opening_balance NUMERIC(18,2) NOT NULL, closing_balance NUMERIC(18,2) NOT NULL, last_update_date TIMESTAMP);

CREATE TABLE ce_statement_lines (
    statement_line_id BIGINT PRIMARY KEY, statement_header_id BIGINT NOT NULL REFERENCES ce_statement_headers,
    line_number INT NOT NULL, booking_date DATE NOT NULL, amount NUMERIC(18,2) NOT NULL,
    flow_indicator VARCHAR(4) NOT NULL, trx_type VARCHAR(20), customer_reference VARCHAR(60),
    last_update_date TIMESTAMP);
