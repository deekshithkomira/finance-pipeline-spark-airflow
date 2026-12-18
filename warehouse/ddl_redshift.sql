-- Amazon Redshift version of the warehouse (same tables and columns as ddl_postgres.sql).
-- Not run in this project (it runs locally on PostgreSQL); this is the deployment target design.
--
-- Design choices:
--  * Small dimensions use DISTSTYLE ALL: a copy on every node, so joins to them never move data.
--  * fact_gl_journal_line is distributed on account_key (the main join and GROUP BY key for the trial balance)
--    and sorted on date_key, so period filters skip blocks.
--  * AP and AR facts are distributed on their party key and sorted on GL date.
--  * Data arrives from the lake's Parquet files with COPY (bottom), not row-by-row inserts.

CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE dw.dim_date (
    date_key INT NOT NULL, full_date DATE NOT NULL, year SMALLINT, quarter SMALLINT, month SMALLINT,
    month_name VARCHAR(10), period_name VARCHAR(10), day_of_week SMALLINT, is_weekend BOOLEAN, is_month_end BOOLEAN,
    PRIMARY KEY (date_key))
DISTSTYLE ALL SORTKEY (date_key);

CREATE TABLE dw.dim_account (
    account_key BIGINT NOT NULL, account VARCHAR(10), cost_center VARCHAR(10), account_string VARCHAR(40),
    account_desc VARCHAR(100), account_type CHAR(1), account_class VARCHAR(20), cost_center_name VARCHAR(100),
    PRIMARY KEY (account_key))
DISTSTYLE ALL;

CREATE TABLE dw.dim_supplier (
    supplier_key BIGINT NOT NULL, supplier_name VARCHAR(100), payment_method VARCHAR(30), enabled_flag CHAR(1),
    end_date_active DATE, PRIMARY KEY (supplier_key))
DISTSTYLE ALL;

CREATE TABLE dw.dim_customer (
    customer_key BIGINT NOT NULL, customer_name VARCHAR(100), customer_class VARCHAR(30), PRIMARY KEY (customer_key))
DISTSTYLE ALL;

CREATE TABLE dw.fact_gl_journal_line (
    je_header_id BIGINT NOT NULL, line_num INT NOT NULL, account_key BIGINT NOT NULL, date_key INT NOT NULL,
    period_name VARCHAR(10), je_source VARCHAR(30), je_category VARCHAR(30), journal_status CHAR(1),
    debit DECIMAL(18,2), credit DECIMAL(18,2), net_amount DECIMAL(18,2), reference VARCHAR(60),
    PRIMARY KEY (je_header_id, line_num))
DISTKEY (account_key) SORTKEY (date_key);

CREATE TABLE dw.fact_ap_invoice (
    invoice_id BIGINT NOT NULL, invoice_num VARCHAR(50), supplier_key BIGINT, invoice_date_key INT, gl_date_key INT,
    due_date_key INT, invoice_amount DECIMAL(18,2), paid_amount DECIMAL(18,2), open_amount DECIMAL(18,2),
    last_payment_date DATE, paid_on_time BOOLEAN, accounting_status VARCHAR(30), PRIMARY KEY (invoice_id))
DISTKEY (supplier_key) SORTKEY (gl_date_key);

CREATE TABLE dw.fact_ar_invoice (
    customer_trx_id BIGINT NOT NULL, trx_number VARCHAR(30), customer_key BIGINT, gl_date_key INT, due_date_key INT,
    invoice_amount DECIMAL(18,2), applied_amount DECIMAL(18,2), open_amount DECIMAL(18,2), last_receipt_date DATE,
    days_to_pay INT, paid_on_time BOOLEAN, PRIMARY KEY (customer_trx_id))
DISTKEY (customer_key) SORTKEY (gl_date_key);

CREATE TABLE dw.fact_bank_line (
    statement_line_id BIGINT NOT NULL, date_key INT, amount DECIMAL(18,2), trx_type VARCHAR(20), reference VARCHAR(60),
    PRIMARY KEY (statement_line_id))
DISTSTYLE EVEN SORTKEY (date_key);

-- Loading from the data lake (S3) instead of JDBC. The IAM role needs read access to the bucket.
-- COPY dw.fact_gl_journal_line
-- FROM 's3://<lake-bucket>/warehouse_export/fact_gl_journal_line/'
-- IAM_ROLE 'arn:aws:iam::<account-id>:role/<redshift-copy-role>'
-- FORMAT AS PARQUET;
