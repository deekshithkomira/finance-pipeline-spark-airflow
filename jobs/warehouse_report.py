"""
Close report built from the warehouse: the close status (bank rec, subledger recons, exceptions, KPIs) plus the
answers to every analytical question in warehouse/analytics.sql. Writes reports/<as_of>/close_report.html
and one CSV per question.

    python jobs/warehouse_report.py --as-of 2026-06-30
"""
import argparse
import csv
import html
import os
import re
from datetime import datetime
from decimal import Decimal

from common import Metrics

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DSN = os.environ.get("DW_DSN", "host=localhost port=5433 dbname=finance_dw user=finance")


def parse_queries(text):
    out = []
    for block in re.split(r"\n(?=-- name:)", text):
        name = re.match(r"-- name:\s*(\S+)", block.lstrip())
        q = re.search(r"-- question:\s*(.+)", block)
        if name and q:
            sql = "\n".join(l for l in block.splitlines() if not l.startswith("--")).strip().rstrip(";")
            out.append((name.group(1), q.group(1).strip(), sql))
    return out


def fmt(v):
    if isinstance(v, (Decimal, float)):
        return f"{v:,.2f}" if abs(v) >= 1000 or v != int(v) else f"{v:,.0f}"
    if v is None:
        return ""
    return html.escape(str(v))


def table(cols, rows):
    head = "".join(f"<th>{html.escape(c.replace('_', ' '))}</th>" for c in cols)
    body = "".join("<tr>" + "".join(f"<td>{fmt(v)}</td>" for v in r) + "</tr>" for r in rows)
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


def main():
    import psycopg2
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", required=True)
    a = ap.parse_args()
    m = Metrics("warehouse_report", a.as_of)
    out = os.path.join(ROOT, "reports", a.as_of)
    os.makedirs(out, exist_ok=True)
    con = psycopg2.connect(DSN)
    cur = con.cursor()

    def q(sql):
        cur.execute(sql)
        return [d[0] for d in cur.description], cur.fetchall()

    with m.timed("job"):
        sections = []
        status = [
            ("Bank reconciliation", "SELECT * FROM dw.rpt_bank_rec"),
            ("Subledger to GL reconciliations", "SELECT * FROM dw.rpt_subledger_recon"),
            ("Close exceptions", "SELECT * FROM dw.rpt_exceptions ORDER BY area, exception_id"),
            ("KPIs", "SELECT * FROM dw.rpt_kpis"),
        ]
        for title, sql in status:
            cols, rows = q(sql)
            sections.append(f"<h2>{title}</h2>{table(cols, rows)}")
        sections.append("<h2 class=part>Analytics from the warehouse</h2>")
        queries = parse_queries(open(os.path.join(ROOT, "warehouse", "analytics.sql")).read())
        for name, question, sql in queries:
            cols, rows = q(sql)
            with open(os.path.join(out, f"{name}.csv"), "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(cols)
                w.writerows(rows)
            sections.append(f"<h3>{html.escape(question)}</h3>{table(cols, rows)}")
            print(f"answered {name}: {len(rows)} rows")
        cols, rows = q("SELECT table_name, rows_loaded, loaded_at FROM dw.load_audit "
                       "WHERE loaded_at = (SELECT MAX(loaded_at) FROM dw.load_audit) ORDER BY table_name")
        sections.append(f"<h2>Warehouse load audit</h2>{table(cols, rows)}")

        doc = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>Close report {a.as_of}</title>
<style>
body{{font-family:-apple-system,Helvetica,Arial,sans-serif;margin:32px;color:#1f2833;max-width:1100px}}
h1{{font-size:22px;margin-bottom:4px}} h2{{font-size:16px;margin-top:28px;border-bottom:1px solid #ccd;padding-bottom:4px}}
h2.part{{margin-top:44px;border-bottom:2px solid #1f2833}} h3{{font-size:14px;margin:22px 0 6px}}
table{{border-collapse:collapse;font-size:12px;width:100%}} th,td{{padding:4px 8px;border-bottom:1px solid #eee;text-align:left}}
th{{background:#f3f5f7}} td{{font-variant-numeric:tabular-nums}} .note{{color:#667;font-size:12px}}
</style></head><body>
<h1>Month-end close report, as of {a.as_of}</h1>
<p class=note>Built from the finance data warehouse on {datetime.now():%Y-%m-%d %H:%M}.
Synthetic data shaped like Oracle Fusion GL, AP, AR and Cash Management.</p>
{''.join(sections)}</body></html>"""
        open(os.path.join(out, "close_report.html"), "w").write(doc)
        m.gauge("report.questions_answered", len(queries))
        print(f"report: reports/{a.as_of}/close_report.html ({len(queries)} questions answered)")
    con.close()


if __name__ == "__main__":
    main()
