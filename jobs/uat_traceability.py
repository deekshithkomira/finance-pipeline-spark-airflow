"""
User acceptance tests and the requirements traceability matrix (RTM), run as the last task of every pipeline run.

Each UAT test in governance/requirements.py is checked against this run's actual outputs (warehouse, data lake,
reports), and the RTM records requirement -> user story -> acceptance criterion -> result, with the evidence value
that proves it. Written to reports/<as_of>/uat/ as HTML and Excel. Any failed test fails the task.

    python jobs/uat_traceability.py --as-of 2026-06-30 --run-date 2026-06-30
"""
import argparse
import glob
import json
import os
import re
import sys
from datetime import date

from common import Metrics

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "governance"))
import requirements as rq  # noqa: E402

DW_DSN = os.environ.get("DW_DSN", "host=localhost port=5433 dbname=finance_dw user=finance")
OLTP_DSN = os.environ.get("OLTP_DSN", "host=localhost port=5433 dbname=fusion_oltp user=finance")
LAKE = os.environ.get("FINANCE_LAKE", os.path.join(ROOT, "lake"))
LANDING = os.environ.get("FINANCE_LANDING", os.path.join(ROOT, "landing"))


class Checks:
    def __init__(self, as_of, run_date):
        import psycopg2
        self.as_of, self.run_date = as_of, run_date
        self.reports = os.path.join(os.environ.get("REPORTS_DIR", os.path.join(ROOT, "reports")), as_of)
        self.dw = psycopg2.connect(DW_DSN)
        self.dw.autocommit = True
        self.oltp_dsn = OLTP_DSN

    def q(self, sql, *args):
        with self.dw.cursor() as c:
            c.execute(sql, args)
            return c.fetchall()

    def json(self, *parts):
        with open(os.path.join(self.reports, *parts)) as f:
            return json.load(f)

    # each check returns (passed, evidence)
    def gl_complete_once(self):
        import psycopg2
        with psycopg2.connect(self.oltp_dsn) as o, o.cursor() as c:
            c.execute("select count(*) from fusion.gl_je_lines where effective_date <= %s", (self.as_of,))
            src = c.fetchone()[0]
        total, distinct = self.q("""select count(*), count(distinct (je_header_id, line_num)) from dw.fact_gl_journal_line f
                                    join dw.dim_date d using (date_key) where d.full_date <= %s""", self.as_of)[0]
        return total == distinct == src, f"source {src:,} lines; warehouse {total:,} rows, {distinct:,} distinct"

    def dq_gate_passed(self):
        import pandas as pd
        d = pd.read_parquet(os.path.join(LAKE, "dq", f"run_date={self.run_date}"))
        failed = d[(d["status"] != "pass") & (d["severity"] == "error")]
        return failed.empty, f"{len(d)} checks run, {len(failed)} error-level failures"

    def subledger_tied(self):
        rows = self.q("select control_account, unexplained_difference from dw.rpt_subledger_recon")
        bad = [r for r in rows if r[1] != 0]
        return not bad and len(rows) >= 2, "; ".join(f"{a}: unexplained {v:,.2f}" for a, v in rows)

    def bank_rec_tied(self):
        v = self.q("select unreconciled_difference from dw.rpt_bank_rec")[0][0]
        return v == 0, f"unreconciled difference {v:,.2f}"

    def exceptions_listed(self):
        rows = self.q("select exception_id, area, reference, amount from dw.rpt_exceptions")
        ok = bool(rows) and all(r[1] and r[2] and r[3] is not None for r in rows)
        kinds = sorted({r[0] for r in rows})
        return ok, f"{len(rows)} exceptions of {len(kinds)} types: {', '.join(k.replace('_', ' ').lower() for k in kinds)}"

    def oracle_reports_ok(self):
        d = os.path.join(self.reports, "oracle")
        pdfs, xlsx = glob.glob(os.path.join(d, "*.pdf")), glob.glob(os.path.join(d, "*.xlsx"))
        failed = 0
        for p in pdfs:
            with open(p, "rb") as fh:
                failed += fh.read().count(b"FAILED")
        return len(pdfs) == 6 and len(xlsx) == 1 and failed == 0, f"{len(pdfs)} PDFs, {len(xlsx)} workbook, {failed} failed control checks"

    def trial_balance_balances(self):
        dr, cr = self.q("""select sum(period_dr), sum(period_cr) from dw.rpt_trial_balance
                           where period_name = (select period_name from dw.dim_date where full_date = %s)""", self.as_of)[0]
        return dr == cr, f"period debits {dr:,.2f} = credits {cr:,.2f}"

    def warehouse_matches(self):
        net = self.q("select coalesce(sum(net_amount), 0) from dw.fact_gl_journal_line where journal_status = 'P'")[0][0]
        loads = self.q("select count(distinct table_name) from dw.load_audit where as_of = %s", self.as_of)[0][0]
        return net == 0 and loads >= 8, f"posted GL net {net:,.2f}; {loads} tables audited for this load"

    def dashboard_ok(self):
        p = os.path.join(self.reports, "finance_dashboard.html")
        t = open(p).read() if os.path.exists(p) else ""
        need = ["Days Sales Outstanding", "Days Payable Outstanding", "Cash balance", "Close exceptions"]
        missing = [n for n in need if n not in t]
        return not missing, "all KPI sections present" if not missing else "missing: " + ", ".join(missing)

    def catalog_complete(self):
        g = self.json("governance", "governance_summary.json")
        return not g["undocumented_columns"], f"{g['documented_columns']} columns documented, {len(g['undocumented_columns'])} undocumented"

    def masking_enforced(self):
        import psycopg2
        blocked = False
        with self.dw.cursor() as c:
            c.execute("set role analyst_ro")
            try:
                c.execute("select count(*) from dw.dim_supplier")
            except psycopg2.Error:
                blocked = True
        with self.dw.cursor() as c:
            c.execute("reset role")
            c.execute("set role analyst_ro")
            c.execute("select supplier_name from dw_analyst.dim_supplier limit 3")
            sample = [r[0] for r in c.fetchall()]
            c.execute("reset role")
        masked = all(re.fullmatch(r"Supplier \d+", s) for s in sample)
        return blocked and masked, f"dw blocked for analyst_ro: {blocked}; masked sample: {', '.join(sample)}"

    def mdm_finds_planted(self):
        planted = json.load(open(sorted(glob.glob(os.path.join(LANDING, "*", "mdm_planted.json")))[-1]))
        rows = self.q("select entity, group_id, member_key from dw_gov.mdm_match where run_date = %s", self.as_of)
        groups = {}
        for e, g, k in rows:
            groups.setdefault((e, g), set()).add(k)
        want = {frozenset((p["original_id"], p["duplicate_id"])) for p in planted}
        found = {frozenset(v) for v in groups.values()}
        return want == found, f"{len(want)} planted duplicates, {len(found)} match groups, {len(want & found)} exact"

    def late_model_beats_baseline(self):
        m = self.json("data_science", "model_metrics.json")["late_payment"]
        return m["roc_auc"] > m["roc_auc_baseline"], f"ROC AUC {m['roc_auc']:.3f} vs baseline {m['roc_auc_baseline']:.3f} on {m['test_rows']:,} held-out invoices"

    def cash_forecast_ok(self):
        c = self.json("data_science", "model_metrics.json")["cash_forecast"]
        n = self.q("select count(*) from dw_ds.cash_forecast where as_of = %s", self.as_of)[0][0]
        return c["beats_baseline"] and n == 30, f"backtest MAE {c['mae']:,.0f} vs naive {c['mae_seasonal_naive']:,.0f}; {n} forecast days"

    def anomaly_finds_unposted(self):
        if not self.q("""select count(*) from dw.fact_gl_journal_line f join dw.dim_date d using (date_key)
                       where f.journal_status = 'U' and d.full_date <= %s""", self.as_of)[0][0]:
            b = self.json("data_science", "model_metrics.json")["benford"]
            return b["n"] > 0, f"no unposted journals up to this date; Benford MAD {b['mad']:.4f} ({b['verdict']})"
        ranks = self.q("""select rank from (select je_header_id, status, row_number() over (order by anomaly_score desc) rank
                          from dw_ds.journal_anomalies where as_of = %s) x where status = 'U'""", self.as_of)
        b = self.json("data_science", "model_metrics.json")["benford"]
        ok = bool(ranks) and ranks[0][0] <= 25 and b["n"] > 0
        return ok, (f"unposted journal ranked #{ranks[0][0]}" if ranks else "unposted journal not in top 25") + f"; Benford MAD {b['mad']:.4f} ({b['verdict']})"

    def monitors_wired(self):
        mons = json.load(open(os.path.join(ROOT, "monitoring", "datadog_monitors.json")))
        code = "".join(open(p).read() for p in glob.glob(os.path.join(ROOT, "jobs", "*.py")) + glob.glob(os.path.join(ROOT, "dags", "*.py")))
        missing = []
        for mon in mons:
            metric = re.search(r"finance_pipeline\.([a-z_.]+)", mon["query"]).group(1)
            if f'"{metric}"' not in code:
                missing.append(metric)
        return not missing, f"{len(mons)} monitors, {len(mons) - len(missing)} wired to a metric a job sends" + (f"; missing {missing}" if missing else "")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", required=True)
    ap.add_argument("--run-date", required=True)
    a = ap.parse_args()
    m = Metrics("uat_traceability", a.run_date)
    ck = Checks(a.as_of, a.run_date)
    results = []
    for tid, req, story, criterion, fn in rq.TESTS:
        try:
            ok, ev = getattr(ck, fn)()
        except Exception as e:  # a crashed check is a failed test, with the error as evidence
            ok, ev = False, f"error: {e}"
        area, text = rq.REQUIREMENTS[req]
        results.append(dict(test=tid, requirement=req, area=area, requirement_text=text, story=story,
                            criterion=criterion, result="PASS" if ok else "FAIL", evidence=ev))
    out = os.path.join(ck.reports, "uat")
    os.makedirs(out, exist_ok=True)
    passed = sum(r["result"] == "PASS" for r in results)
    covered = {r["requirement"] for r in results}
    uncovered = [k for k in rq.REQUIREMENTS if k not in covered]

    rows = "".join(
        f"<tr><td>{r['requirement']}</td><td>{r['area']}</td><td>{r['requirement_text']}</td><td>{r['story']}</td>"
        f"<td>{r['test']}: {r['criterion']}</td><td class='{r['result'].lower()}'>{r['result']}</td><td>{r['evidence']}</td></tr>"
        for r in results)
    unc = "".join(f"<li>{k}: {rq.REQUIREMENTS[k][1]} (covered by the run itself: see the DAG timing in the Datadog dashboard)</li>" for k in uncovered)
    page = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>UAT and Traceability</title><style>
body{{font-family:-apple-system,Segoe UI,Helvetica,Arial,sans-serif;margin:24px;color:#191919;background:#f4f5f7}}h1{{font-size:22px;margin:0 0 4px}}
.sub{{color:#666;font-size:13px;margin:0 0 12px}}.card{{background:#fff;border:1px solid #dfe2e6;border-radius:8px;padding:16px}}
table{{border-collapse:collapse;width:100%;font-size:12px}}th,td{{padding:5px 8px;border-bottom:1px solid #eceef1;text-align:left;vertical-align:top}}
th{{background:#f0f2f5}}.pass{{color:#0a7d32;font-weight:600}}.fail{{color:#c62828;font-weight:600}}</style></head><body>
<h1>User Acceptance Testing and Requirements Traceability</h1>
<p class="sub">Run date {a.run_date} · as of {a.as_of} · {passed} of {len(results)} tests passed · {len(covered)} of {len(rq.REQUIREMENTS)} requirements traced to an automated test · evidence values come from this run's outputs</p>
<div class="card"><table><tr><th>Req</th><th>Area</th><th>Requirement</th><th>User story</th><th>Acceptance test</th><th>Result</th><th>Evidence</th></tr>{rows}</table>
{f'<p class="sub" style="margin-top:10px">Not tested here:</p><ul class="sub">{unc}</ul>' if unc else ''}</div></body></html>"""
    with open(os.path.join(out, "uat_traceability.html"), "w") as fh:
        fh.write(page)
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    wb = Workbook()
    ws = wb.active
    ws.title = "Traceability Matrix"
    head = ["Requirement", "Area", "Requirement text", "User story", "Test", "Acceptance criterion", "Result", "Evidence"]
    ws.append(head)
    for c in ws[1]:
        c.font, c.fill = Font(bold=True), PatternFill("solid", fgColor="E8ECF1")
    for r in results:
        ws.append([r["requirement"], r["area"], r["requirement_text"], r["story"], r["test"], r["criterion"], r["result"], r["evidence"]])
    for col, w in zip("ABCDEFGH", (11, 18, 60, 55, 9, 55, 8, 60)):
        ws.column_dimensions[col].width = w
    ws.freeze_panes = "A2"
    wb.save(os.path.join(out, "Requirements_Traceability_Matrix.xlsx"))
    with open(os.path.join(out, "uat_results.json"), "w") as fh:
        json.dump(results, fh, indent=2)

    m.gauge("uat.tests_passed", passed)
    m.gauge("uat.tests_failed", len(results) - passed)
    print(f"uat: {passed} of {len(results)} acceptance tests passed; {len(covered)} of {len(rq.REQUIREMENTS)} requirements traced")
    for r in results:
        if r["result"] == "FAIL":
            print(f"  FAIL {r['test']} ({r['requirement']}): {r['evidence']}")
    if passed < len(results):
        m.event("UAT acceptance test failed", ", ".join(r["test"] for r in results if r["result"] == "FAIL"), alert_type="error")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
