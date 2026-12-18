"""
Oracle Fusion-style financial reports from the warehouse, laid out the way Fusion users get them from
BI Publisher / Financial Reporting: a report header (ledger, period, run date, parameters), grouped rows,
subtotals and grand totals, page numbers and an "End of Report" line.

Reports (one PDF each, plus one Excel workbook with a sheet per report):
  GL  Trial Balance Report            accounts with beginning balance, period debits/credits, ending balance
  GL  Income Statement                revenue and expense by account, period and year to date
  GL  Journal Entries by Source       posted journals by source and category for the period
  AP  Payables Aging Report           open supplier invoices by days past due bucket
  AR  Receivables Aging Report        open customer invoices by days past due bucket
  CE  Bank Statement Reconciliation   bank balance to GL cash balance, line by line

Each report checks itself before it is written (trial balance debits = credits, aging totals = open
subledger balance, bank rec ties to zero) and the job fails if any check fails.

    python jobs/oracle_reports.py --as-of 2026-06-30
"""
import argparse
import os
from datetime import date, datetime
from decimal import Decimal

from common import Metrics

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DSN = os.environ.get("DW_DSN", "host=localhost port=5433 dbname=finance_dw user=finance")
COMPANY = "Utility Services Co. (synthetic data)"
LEDGER = "US Primary Ledger (USD)"
BUCKETS = ["Current", "1-30 Days", "31-60 Days", "61-90 Days", "Over 90 Days"]
BUCKET_SQL = """case when d.full_date >= %(as_of)s then 'Current'
                     when %(as_of)s - d.full_date <= 30 then '1-30 Days'
                     when %(as_of)s - d.full_date <= 60 then '31-60 Days'
                     when %(as_of)s - d.full_date <= 90 then '61-90 Days'
                     else 'Over 90 Days' end"""


class Report:
    """One report: title, module, columns, rows (None marks a blank spacer), and which rows are totals."""

    def __init__(self, code, title, module, columns, money_cols, params):
        self.code, self.title, self.module = code, title, module
        self.columns, self.money_cols, self.params = columns, set(money_cols), params
        self.rows, self.styles = [], []          # style per row: None, "group", "subtotal", "total"
        self.checks = []                         # (description, passed)

    def add(self, row, style=None):
        self.rows.append(row)
        self.styles.append(style)


# ---------------------------------------------------------------------------------------------- queries

def load(cur, as_of):
    def q(sql, **kw):
        cur.execute(sql, {"as_of": as_of, **kw})
        return cur.fetchall()

    period, period_num = q("""select d.period_name, d.month from dw.dim_date d where d.full_date = %(as_of)s""")[0]
    reports = []
    params = {"Ledger": LEDGER, "Accounting Period": period, "As of Date": as_of.strftime("%d-%b-%Y"),
              "Currency": "USD"}

    # ---- GL Trial Balance
    r = Report("GL-TB", "Trial Balance Report", "General Ledger",
               ["Account", "Description", "Beginning Balance", "Period Debits", "Period Credits", "Ending Balance"],
               [2, 3, 4, 5], {**params, "Balance Type": "Actual", "Journal Status": "Posted"})
    rows = q("""select account_string, account_desc, account_type, beginning_balance, period_dr, period_cr, ending_balance
                from dw.rpt_trial_balance where period_name = %(p)s order by account_string""", p=period)
    names = {"A": "Assets", "L": "Liabilities", "O": "Owner's Equity", "R": "Revenue", "E": "Expenses"}
    tot = [Decimal(0)] * 4
    for t in "ALORE":
        grp = [x for x in rows if x[2] == t]
        if not grp:
            continue
        r.add([names[t], "", None, None, None, None], "group")
        sub = [Decimal(0)] * 4
        for a, d, _, b, dr, cr, e in grp:
            r.add([a, d, b, dr, cr, e])
            sub = [s + v for s, v in zip(sub, (b, dr, cr, e))]
        r.add([f"Total {names[t]}", "", *sub], "subtotal")
        tot = [s + v for s, v in zip(tot, sub)]
    r.add(["Report Total", "", *tot], "total")
    r.checks.append(("Period debits equal period credits", tot[1] == tot[2]))
    r.checks.append(("Beginning and ending balances net to zero", tot[0] == 0 and tot[3] == 0))
    reports.append(r)

    # ---- GL Income Statement (period and YTD; revenue shown positive)
    r = Report("GL-IS", "Income Statement", "General Ledger",
               ["Account", "Description", f"{period} Actual", "Year to Date Actual", "% of YTD Revenue"],
               [2, 3], {**params, "Amount Type": "PTD and YTD", "Cost Centers": "All"})
    rows = q("""select a.account_class, a.account, a.account_desc,
                       sum(case when f.period_name = %(p)s then -f.net_amount else 0 end) ptd,
                       sum(-f.net_amount) ytd
                from dw.fact_gl_journal_line f join dw.dim_account a using (account_key)
                join dw.dim_date d on d.date_key = f.date_key
                where f.journal_status = 'P' and d.full_date <= %(as_of)s and a.account_class in ('Revenue','Expense')
                group by 1, 2, 3 order by 1 desc, 2""", p=period)
    rev_ytd = sum(x[4] for x in rows if x[0] == "Revenue") or Decimal(1)
    net = [Decimal(0), Decimal(0)]
    for cls, sign in (("Revenue", 1), ("Expense", -1)):
        r.add([cls, "", None, None, ""], "group")
        sub = [Decimal(0), Decimal(0)]
        for _, acct, desc, ptd, ytd in [x for x in rows if x[0] == cls]:
            ptd, ytd = ptd * sign, ytd * sign
            r.add([acct, desc, ptd, ytd, f"{100 * ytd / rev_ytd:.1f}%"])
            sub = [sub[0] + ptd, sub[1] + ytd]
        r.add([f"Total {cls}", "", *sub, f"{100 * sub[1] / rev_ytd:.1f}%"], "subtotal")
        net = [net[0] + sign * sub[0], net[1] + sign * sub[1]]
    r.add(["Net Income", "", *net, f"{100 * net[1] / rev_ytd:.1f}%"], "total")
    reports.append(r)
    income_net_ytd = net[1]

    # ---- GL Journal Entries by Source and Category
    r = Report("GL-JE", "Journal Entries Report by Source and Category", "General Ledger",
               ["Source", "Category", "Journals", "Lines", "Entered Debits", "Entered Credits"],
               [4, 5], {**params, "Journal Status": "Posted"})
    rows = q("""select je_source, je_category, count(distinct je_header_id), count(*), sum(debit), sum(credit)
                from dw.fact_gl_journal_line where period_name = %(p)s and journal_status = 'P'
                group by 1, 2 order by 1, 2""", p=period)
    tot = [0, 0, Decimal(0), Decimal(0)]
    for src in sorted({x[0] for x in rows}):
        sub = [0, 0, Decimal(0), Decimal(0)]
        for s, cat, j, n, dr, cr in [x for x in rows if x[0] == src]:
            r.add([s, cat, j, n, dr, cr])
            sub = [sub[0] + j, sub[1] + n, sub[2] + dr, sub[3] + cr]
        r.add([f"Total {src}", "", *sub], "subtotal")
        tot = [a + b for a, b in zip(tot, sub)]
    r.add(["Report Total", "", *tot], "total")
    r.checks.append(("Posted debits equal credits for the period", tot[2] == tot[3]))
    reports.append(r)

    # ---- AP / AR aging
    for code, title, module, sql, recon_name in (
        ("AP-AGE", "Payables Invoice Aging Report", "Payables",
         f"""select s.supplier_name, {BUCKET_SQL} b, sum(f.open_amount), count(*)
             from dw.fact_ap_invoice f join dw.dim_supplier s using (supplier_key)
             join dw.dim_date g on g.date_key = f.gl_date_key join dw.dim_date d on d.date_key = f.due_date_key
             where f.open_amount <> 0 and g.full_date <= %(as_of)s group by 1, 2""", "Accounts Payable (2000)"),
        ("AR-AGE", "Receivables Aging Report by Customer", "Receivables",
         f"""select c.customer_name, {BUCKET_SQL} b, sum(f.open_amount), count(*)
             from dw.fact_ar_invoice f join dw.dim_customer c using (customer_key)
             join dw.dim_date g on g.date_key = f.gl_date_key join dw.dim_date d on d.date_key = f.due_date_key
             where f.open_amount <> 0 and g.full_date <= %(as_of)s group by 1, 2""", "Accounts Receivable (1200)"),
    ):
        party = "Supplier" if code.startswith("AP") else "Customer"
        r = Report(code, title, module, [party, "Open Invoices", *BUCKETS, "Total Open"],
                   [2, 3, 4, 5, 6, 7], {**params, "Aging Method": "Days past due date",
                                        "Bucket Set": "Standard 30/60/90"})
        data = {}
        for name, b, amt, n in q(sql):
            d = data.setdefault(name, {"n": 0, **{k: Decimal(0) for k in BUCKETS}})
            d[b] += amt
            d["n"] += n
        order = sorted(data, key=lambda k: -sum(data[k][b] for b in BUCKETS))
        tot = {k: Decimal(0) for k in BUCKETS}
        tot_n = 0
        for name in order:
            d = data[name]
            r.add([name, d["n"], *[d[b] for b in BUCKETS], sum(d[b] for b in BUCKETS)])
            for b in BUCKETS:
                tot[b] += d[b]
            tot_n += d["n"]
        grand = sum(tot.values())
        r.add(["Report Total", tot_n, *[tot[b] for b in BUCKETS], grand], "total")
        r.add(["% of Total Open", "", *[f"{100 * tot[b] / grand:.1f}%" for b in BUCKETS], "100.0%"], "subtotal")
        sub_open = q("select subledger_open from dw.rpt_subledger_recon where control_account = %(c)s",
                     c=recon_name)[0][0]
        r.checks.append((f"Aging total equals {module} open balance in the subledger reconciliation",
                         abs(grand - sub_open) < Decimal("0.01")))
        reports.append(r)

    # ---- Cash Management bank reconciliation
    br = q("select * from dw.rpt_bank_rec")[0]
    (bank, dit, outp, adj_bank, gl, not_in_gl, corr, adj_gl, diff) = br
    r = Report("CE-REC", "Bank Statement Reconciliation Report", "Cash Management",
               ["Line", "Description", "Amount"], [2],
               {**params, "Bank Account": "Operating Account (GL 1010)", "Statement Date": as_of.strftime("%d-%b-%Y")})
    r.add(["Bank", "", None], "group")
    r.add(["1", "Bank statement closing balance", bank])
    r.add(["2", "Add: deposits in transit (recorded in GL, not yet on statement)", dit])
    r.add(["3", "Less: outstanding payments (recorded in GL, not yet cleared)", outp])
    r.add(["", "Adjusted bank balance", adj_bank], "subtotal")
    r.add(["General Ledger", "", None], "group")
    r.add(["4", "GL cash balance (account 1010)", gl])
    r.add(["5", "Less: bank charges on statement not recorded in GL", not_in_gl])
    r.add(["6", "Less: amount corrections (transposition errors)", corr])
    r.add(["", "Adjusted GL balance", adj_gl], "subtotal")
    r.add(["", "Unreconciled difference", diff], "total")
    r.checks.append(("Adjusted bank balance equals adjusted GL balance", diff == 0))
    reports.append(r)
    return period, reports, income_net_ytd


# ---------------------------------------------------------------------------------------------- output

def cell_text(v):
    if v is None:
        return ""
    if isinstance(v, Decimal):
        return f"({abs(v):,.2f})" if v < 0 else f"{v:,.2f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)


def write_pdf(rep, path, run_ts):
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import landscape, letter
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import inch
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    small = ParagraphStyle("s", fontName="Helvetica", fontSize=8, leading=10)
    page_w, page_h = landscape(letter)

    def header_footer(canvas, doc):
        canvas.saveState()
        canvas.setFont("Helvetica-Bold", 11)
        canvas.drawString(0.5 * inch, page_h - 0.45 * inch, COMPANY)
        canvas.drawCentredString(page_w / 2, page_h - 0.45 * inch, rep.title)
        canvas.setFont("Helvetica", 8)
        canvas.drawRightString(page_w - 0.5 * inch, page_h - 0.45 * inch, f"Report: {rep.code}")
        canvas.drawString(0.5 * inch, page_h - 0.62 * inch, f"Module: {rep.module}")
        canvas.drawRightString(page_w - 0.5 * inch, page_h - 0.62 * inch, f"Run date: {run_ts}")
        canvas.line(0.5 * inch, page_h - 0.7 * inch, page_w - 0.5 * inch, page_h - 0.7 * inch)
        canvas.drawRightString(page_w - 0.5 * inch, 0.35 * inch, f"Page {doc.page}")
        canvas.drawString(0.5 * inch, 0.35 * inch, "Source: finance_dw warehouse, loaded by the finance_close Airflow DAG")
        canvas.restoreState()

    doc = SimpleDocTemplate(path, pagesize=landscape(letter), leftMargin=0.5 * inch, rightMargin=0.5 * inch,
                            topMargin=0.85 * inch, bottomMargin=0.6 * inch, title=rep.title, author=COMPANY)
    story = [Paragraph("<b>Parameters:</b> " + " &nbsp;|&nbsp; ".join(f"{k}: {v}" for k, v in rep.params.items()),
                       small), Spacer(1, 8)]
    data = [rep.columns] + [[cell_text(v) for v in row] for row in rep.rows]
    widths = None
    if len(rep.columns) == 3:
        widths = [0.8 * inch, 6.2 * inch, 2.0 * inch]
    t = Table(data, repeatRows=1, colWidths=widths)
    st = [("FONT", (0, 0), (-1, -1), "Helvetica", 7.5),
          ("FONT", (0, 0), (-1, 0), "Helvetica-Bold", 7.5),
          ("LINEBELOW", (0, 0), (-1, 0), 0.8, colors.black),
          ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#e8ecf1")),
          ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
          ("TOPPADDING", (0, 0), (-1, -1), 1.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 1.5)]
    for c in range(len(rep.columns)):
        if c in rep.money_cols or c >= 2 and len(rep.columns) > 3:
            st.append(("ALIGN", (c, 0), (c, -1), "RIGHT"))
    for i, s in enumerate(rep.styles, start=1):
        if s == "group":
            st += [("FONT", (0, i), (-1, i), "Helvetica-Bold", 7.5), ("TOPPADDING", (0, i), (-1, i), 5)]
        elif s == "subtotal":
            st += [("FONT", (0, i), (-1, i), "Helvetica-Bold", 7.5), ("LINEABOVE", (2, i), (-1, i), 0.4, colors.grey)]
        elif s == "total":
            st += [("FONT", (0, i), (-1, i), "Helvetica-Bold", 8), ("LINEABOVE", (0, i), (-1, i), 0.8, colors.black),
                   ("LINEBELOW", (0, i), (-1, i), 1.2, colors.black)]
    t.setStyle(TableStyle(st))
    story += [t, Spacer(1, 10)]
    for desc, ok in rep.checks:
        story.append(Paragraph(f"Control check: {desc}: <b>{'PASSED' if ok else 'FAILED'}</b>", small))
    story += [Spacer(1, 6), Paragraph("*** End of Report ***", ParagraphStyle("e", parent=small, alignment=1))]
    doc.build(story, onFirstPage=header_footer, onLaterPages=header_footer)


def write_xlsx(reports, path, run_ts):
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

    wb = Workbook()
    wb.remove(wb.active)
    bold, thin = Font(bold=True), Side(style="thin")
    fill = PatternFill("solid", fgColor="E8ECF1")
    money = '#,##0.00;(#,##0.00)'
    for rep in reports:
        ws = wb.create_sheet(rep.code)
        ws["A1"], ws["A1"].font = COMPANY, Font(bold=True, size=12)
        ws["A2"], ws["A2"].font = rep.title, Font(bold=True, size=11)
        ws["A3"] = f"Module: {rep.module}   Run date: {run_ts}"
        ws["A4"] = "  |  ".join(f"{k}: {v}" for k, v in rep.params.items())
        hr = 6
        for c, name in enumerate(rep.columns, start=1):
            cell = ws.cell(hr, c, name)
            cell.font, cell.fill, cell.border = bold, fill, Border(bottom=thin)
            cell.alignment = Alignment(horizontal="right" if c - 1 in rep.money_cols else "left", wrap_text=True)
        detail_start = None
        for i, (row, style) in enumerate(zip(rep.rows, rep.styles), start=hr + 1):
            for c, v in enumerate(row, start=1):
                cell = ws.cell(i, c, float(v) if isinstance(v, Decimal) else v)
                if c - 1 in rep.money_cols:
                    cell.number_format = money
                if style in ("group", "subtotal", "total"):
                    cell.font = bold
                if style == "total":
                    cell.border = Border(top=thin, bottom=Side(style="double"))
            if style is None and detail_start is None:
                detail_start = i
        for c in range(1, len(rep.columns) + 1):
            width = max(len(str(rep.columns[c - 1])), *(len(cell_text(r[c - 1])) for r in rep.rows)) + 2
            ws.column_dimensions[get_column_letter(c)].width = min(max(width, 10), 60)
        ws.freeze_panes = ws.cell(hr + 1, 1)
        last = hr + len(rep.rows) + 2
        for desc, ok in rep.checks:
            ws.cell(last, 1, f"Control check: {desc}: {'PASSED' if ok else 'FAILED'}")
            last += 1
        ws.cell(last + 1, 1, "*** End of Report ***")
        ws.sheet_view.showGridLines = False
        ws.page_setup.orientation = "landscape"
        ws.page_setup.fitToWidth = 1
        ws.print_title_rows = f"{hr}:{hr}"
    wb.save(path)


def main():
    import psycopg2
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", required=True)
    a = ap.parse_args()
    as_of = date.fromisoformat(a.as_of)
    m = Metrics("oracle_reports", a.as_of)
    out = os.path.join(os.environ.get("REPORTS_DIR", os.path.join(ROOT, "reports")), a.as_of, "oracle")
    os.makedirs(out, exist_ok=True)
    run_ts = datetime.now().strftime("%d-%b-%Y %H:%M")
    with psycopg2.connect(DSN) as con, con.cursor() as cur:
        period, reports, _ = load(cur, as_of)
    failed = [(r.code, d) for r in reports for d, ok in r.checks if not ok]
    for rep in reports:
        write_pdf(rep, os.path.join(out, f"{rep.code}_{rep.title.replace(' ', '_')}_{period}.pdf"), run_ts)
    write_xlsx(reports, os.path.join(out, f"Oracle_Financial_Reports_{period}.xlsx"), run_ts)
    m.gauge("oracle_reports.count", len(reports))
    m.gauge("oracle_reports.failed_checks", len(failed))
    print(f"oracle reports: {len(reports)} PDFs + 1 workbook in {out}; "
          f"{sum(len(r.checks) for r in reports)} control checks, {len(failed)} failed")
    if failed:
        for code, d in failed:
            print(f"  FAILED {code}: {d}")
        m.event("Oracle report control check failed", "; ".join(f"{c}: {d}" for c, d in failed), alert_type="error")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
