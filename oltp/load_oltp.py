"""
Build the operational database: create the Fusion-style schema and load the generated transactions.

LAST_UPDATE_DATE is set to the business date each row was created (GL date, receipt date, booking date ...),
so an incremental extract run "as of" a date sees exactly what the system held on that day.

    python oltp/load_oltp.py --csv landing/2026-06-30
Connection: OLTP_DSN (default "host=localhost port=5433 dbname=fusion_oltp user=finance")
"""
import argparse
import os

import psycopg2

HERE = os.path.dirname(os.path.abspath(__file__))
DSN = os.environ.get("OLTP_DSN", "host=localhost port=5433 dbname=fusion_oltp user=finance")

# load order respects foreign keys; second value = column that becomes LAST_UPDATE_DATE
TABLES = [
    ("GL_CODE_COMBINATIONS", None), ("GL_PERIODS", "start_date"), ("CE_BANK_ACCOUNTS", None),
    ("POZ_SUPPLIERS", None), ("HZ_CUST_ACCOUNTS", None),
    ("GL_JE_HEADERS", "default_effective_date"), ("GL_JE_LINES", "effective_date"),
    ("AP_INVOICES_ALL", "gl_date"), ("AP_CHECKS_ALL", "check_date"), ("AP_INVOICE_PAYMENTS_ALL", "accounting_date"),
    ("RA_CUSTOMER_TRX_ALL", "gl_date"), ("AR_CASH_RECEIPTS_ALL", "gl_date"),
    ("AR_RECEIVABLE_APPLICATIONS_ALL", "gl_date"),
    ("CE_STATEMENT_HEADERS", "statement_date"), ("CE_STATEMENT_LINES", "booking_date"),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True, help="folder of generated CSVs")
    a = ap.parse_args()
    con = psycopg2.connect(DSN)
    cur = con.cursor()
    cur.execute(open(os.path.join(HERE, "schema.sql")).read())
    for table, date_col in TABLES:
        path = os.path.join(a.csv, f"{table}.csv")
        with open(path) as f:
            cols = f.readline().strip().lower()
            cur.copy_expert(f"COPY fusion.{table.lower()} ({cols}) FROM STDIN WITH (FORMAT csv)", f)
        if date_col:
            cur.execute(f"UPDATE fusion.{table.lower()} SET last_update_date = {date_col} + TIME '18:00'")
        else:
            cur.execute(f"UPDATE fusion.{table.lower()} SET last_update_date = TIMESTAMP '2026-01-01 08:00'")
        cur.execute(f"CREATE INDEX ON fusion.{table.lower()} (last_update_date)")
        cur.execute(f"SELECT COUNT(*) FROM fusion.{table.lower()}")
        print(f"{table:32} {cur.fetchone()[0]:>10,} rows")
    cur.execute("ANALYZE")
    con.commit()
    con.close()


if __name__ == "__main__":
    main()
