"""
Data governance over the warehouse, run by Airflow after every load.

 1. Catalog check     every warehouse column must be documented in governance/metadata.py (and nothing documented
                      may be missing). Undocumented schema drift fails the run.
 2. DQ scorecard      23 rules across six dimensions (completeness, uniqueness, validity, accuracy, consistency,
                      timeliness); a 0-100 score per rule, table and dimension, kept as history in dw_gov.dq_results.
 3. Issue log         every failing rule opens (or keeps open) an issue with severity, owner, steward and an SLA due
                      date; an issue closes itself when its rule passes again. Stored in dw_gov.issue_log.
 4. MDM matching      supplier and customer names are normalized and compared to find likely duplicates; each match
                      group gets a proposed golden record (the version with the most activity) for a steward to confirm.
 5. Access control    a masked schema (dw_analyst) exposes every table with Confidential columns masked, and the
                      analyst_ro role can read only that schema.
 6. Publishing        data catalog (dictionary, source-to-target mapping, lineage, glossary) as HTML and Excel,
                      DQ scorecard HTML, issue log and MDM match CSVs.

    python jobs/governance.py --as-of 2026-06-30
"""
import argparse
import csv
import html
import json
import os
import re
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta

from common import Metrics

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "governance"))
import metadata as md  # noqa: E402

DSN = os.environ.get("DW_DSN", "host=localhost port=5433 dbname=finance_dw user=finance")
SEVERITY = {"Accuracy": "High", "Uniqueness": "High", "Consistency": "Medium", "Completeness": "Medium",
            "Validity": "Medium", "Timeliness": "Medium"}
SLA_DAYS = {"High": 2, "Medium": 5, "Low": 10}
SUFFIXES = r"\b(inc|incorporated|llc|co|corp|corporation|company|group|grp|ltd|limited|the)\b"

DDL = """
create schema if not exists dw_gov;
create table if not exists dw_gov.dq_results (
  run_date date, rule_id varchar(10), dimension varchar(20), table_name varchar(40), description varchar(200),
  failing_rows bigint, total_rows bigint, score numeric(6,2), status varchar(4), primary key (run_date, rule_id));
create table if not exists dw_gov.issue_log (
  issue_id varchar(20) primary key, rule_id varchar(10), table_name varchar(40), dimension varchar(20),
  description varchar(200), severity varchar(10), owner varchar(60), steward varchar(60), opened_on date,
  due_on date, status varchar(10), last_seen date, failing_rows bigint, closed_on date);
create table if not exists dw_gov.mdm_match (
  run_date date, entity varchar(10), group_id int, member_key bigint, member_name varchar(200), activity bigint,
  is_golden boolean, similarity numeric(5,3));
"""


# ------------------------------------------------------------------------------------------------- 1. catalog

def check_catalog(cur):
    cur.execute("""select table_name, column_name, data_type from information_schema.columns
                   where table_schema = 'dw' order by table_name, ordinal_position""")
    live = defaultdict(dict)
    for r in cur.fetchall():
        live[r["table_name"]][r["column_name"]] = r["data_type"]
    undocumented = [f"{t}.{c}" for t in live for c in live[t] if c not in md.TABLES.get(t, {}).get("columns", {})]
    missing = [f"{t}.{c}" for t, v in md.TABLES.items() for c in v["columns"] if c not in live.get(t, {})]
    return live, undocumented, missing


# ------------------------------------------------------------------------------------------------- 4. MDM

def normalize(name):
    n = re.sub(r"[^a-z0-9 ]", " ", name.lower())
    n = re.sub(SUFFIXES, " ", n)
    return " ".join(n.split())


def _edits_le_1(a, b):
    """True if a and b differ by at most one inserted, deleted or substituted character."""
    if abs(len(a) - len(b)) > 1:
        return False
    if len(a) > len(b):
        a, b = b, a
    i = j = diff = 0
    while i < len(a) and j < len(b):
        if a[i] != b[j]:
            diff += 1
            if diff > 1:
                return False
            if len(a) == len(b):
                i += 1
        else:
            i += 1
        j += 1
    return diff + (len(b) - j) <= 1


def same_entity(a, b):
    """
    Token rule used by MDM tools: after normalization the names must have the same words in the same order,
    allowing one typo (one character) in one word of five or more letters. A different word, such as East
    against West or Lake against Park, means a different company, however similar the strings look.
    Returns a similarity score (1.0 exact, 0.95 one typo) or 0.
    """
    ta, tb = a.split(), b.split()
    if ta == tb:
        return 1.0
    if len(ta) != len(tb):
        return 0.0
    diffs = [(x, y) for x, y in zip(ta, tb) if x != y]
    if len(diffs) == 1 and min(len(diffs[0][0]), len(diffs[0][1])) >= 5 and _edits_le_1(*diffs[0]):
        return 0.95
    return 0.0


def match_entities(rows):
    """rows: (key, name, activity). Groups records that the token rule says are the same company."""
    by_block = defaultdict(list)
    for key, name, act in rows:
        norm = normalize(name)
        by_block[norm.split(" ")[0] if norm else ""].append((key, name, act, norm))
    groups = []
    for block in by_block.values():
        seen = set()
        for i, a in enumerate(block):
            if a[0] in seen:
                continue
            grp = [(a, 1.0)]
            for b in block[i + 1:]:
                if b[0] in seen:
                    continue
                sim = same_entity(a[3], b[3])
                if sim:
                    grp.append((b, sim))
                    seen.add(b[0])
            if len(grp) > 1:
                seen.add(a[0])
                groups.append(grp)
    return groups


# ------------------------------------------------------------------------------------------------- 5. masking

def build_masked_schema(cur, live):
    cur.execute("create schema if not exists dw_analyst")
    cur.execute("select 1 from pg_roles where rolname = 'analyst_ro'")
    if not cur.fetchone():
        cur.execute("create role analyst_ro nologin")
    masked = 0
    for t, cols in live.items():
        exprs = []
        for c in cols:
            cls = md.TABLES[t]["columns"][c][1]
            if cls in ("Confidential", "Restricted"):
                masked += 1
                if c == "supplier_name":
                    exprs.append("'Supplier ' || supplier_key as supplier_name")
                elif c == "customer_name":
                    exprs.append("'Customer ' || customer_key as customer_name")
                else:
                    exprs.append(f"'[masked]'::varchar as {c}")
            else:
                exprs.append(c)
        cur.execute(f"create or replace view dw_analyst.{t} as select {', '.join(exprs)} from dw.{t}")
    cur.execute("revoke all on schema dw from analyst_ro")
    cur.execute("grant usage on schema dw_analyst to analyst_ro")
    cur.execute("grant select on all tables in schema dw_analyst to analyst_ro")
    return masked


# ------------------------------------------------------------------------------------------------- outputs

def esc(v):
    return html.escape("" if v is None else str(v))


def lineage_svg():
    """Table-level lineage: Fusion source tables -> lake layers -> warehouse tables."""
    edges = []
    for t, v in md.TABLES.items():
        for src in re.findall(r"\b[A-Z][A-Z_]{3,}\b", v["source"]):
            edges.append((src, t))
    sources = sorted({s for s, _ in edges})
    targets = [t for t in md.TABLES if any(e[1] == t for e in edges)]
    row = 24
    h = max(len(sources), len(targets)) * row + 40
    out = [f'<svg viewBox="0 0 980 {h}" class="lin" role="img" aria-label="Lineage from Oracle Fusion tables to warehouse tables">']
    out.append('<text x="10" y="16" class="hd">Oracle Fusion operational DB</text>'
               '<text x="400" y="16" class="hd">Data lake (PySpark)</text>'
               '<text x="720" y="16" class="hd">Warehouse (dw)</text>')
    sy = {s: 36 + i * row for i, s in enumerate(sources)}
    ty = {t: 36 + i * row * len(sources) / max(len(targets), 1) for i, t in enumerate(targets)}
    mid = h / 2
    for s, y in sy.items():
        out.append(f'<path d="M230,{y - 4} C320,{y - 4} 320,{mid} 400,{mid}" class="e"/>')
        out.append(f'<text x="10" y="{y}">{esc(s.lower())}</text>')
    for t, y in ty.items():
        out.append(f'<path d="M560,{mid} C640,{mid} 640,{y - 4} 720,{y - 4}" class="e"/>')
        out.append(f'<text x="720" y="{y}">{esc(t)}</text>')
    out.append(f'<rect x="400" y="{mid - 34}" width="160" height="68" rx="6" class="box"/>'
               f'<text x="480" y="{mid - 12}" text-anchor="middle">bronze (raw)</text>'
               f'<text x="480" y="{mid + 4}" text-anchor="middle">silver (typed, deduped)</text>'
               f'<text x="480" y="{mid + 20}" text-anchor="middle">gold (reconciled)</text></svg>')
    return "".join(out)


CSS = """body{font-family:-apple-system,Segoe UI,Helvetica,Arial,sans-serif;margin:24px;color:#191919;background:#f4f5f7}
h1{font-size:22px;margin:0 0 4px}h2{font-size:16px;margin:24px 0 8px}p.sub{color:#666;margin:0 0 12px;font-size:13px}
.card{background:#fff;border:1px solid #dfe2e6;border-radius:8px;padding:16px;margin-bottom:16px}
table{border-collapse:collapse;width:100%;font-size:12px}th,td{padding:5px 8px;border-bottom:1px solid #eceef1;text-align:left;vertical-align:top}
th{background:#f0f2f5;position:sticky;top:0}td.n{text-align:right;font-variant-numeric:tabular-nums}
input{padding:6px 10px;width:320px;border:1px solid #dfe2e6;border-radius:6px;font-size:13px}
.tag{display:inline-block;padding:1px 6px;border-radius:4px;font-size:11px;border:1px solid #c9ced6}
.Confidential,.Restricted{background:#fff1e6;border-color:#f4a261}.pass{color:#0a7d32;font-weight:600}.fail{color:#c62828;font-weight:600}
.lin{width:100%;height:auto}.lin text{font-size:11px;fill:#444}.lin .hd{font-weight:600;fill:#191919}
.lin .e{fill:none;stroke:#9db7d8;stroke-width:1}.lin .box{fill:#eef4fb;stroke:#257de0}
nav a{margin-right:14px;font-size:13px}"""


def write_catalog(out, live, as_of):
    rows = []
    for t, v in md.TABLES.items():
        owner, steward = md.OWNERS[v["domain"]]
        for c, (d, cls, src, rule) in v["columns"].items():
            rows.append([t, c, live.get(t, {}).get(c, ""), d, cls, src, rule, owner, steward])
    tbl_rows = "".join(
        f"<tr><td>{esc(t)}</td><td>{esc(v['desc'])}</td><td>{esc(v['grain'])}</td><td>{esc(v['source'])}</td>"
        f"<td>{esc(md.OWNERS[v['domain']][0])}</td><td>{esc(md.OWNERS[v['domain']][1])}</td></tr>"
        for t, v in md.TABLES.items())
    col_rows = "".join(
        "<tr>" + "".join(f"<td>{esc(x)}</td>" if i != 4 else f'<td><span class="tag {esc(x)}">{esc(x)}</span></td>'
                         for i, x in enumerate(r[:7])) + "</tr>" for r in rows)
    gl = "".join(f"<tr><td><b>{esc(k)}</b></td><td>{esc(v)}</td></tr>" for k, v in md.GLOSSARY.items())
    page = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Data Catalog</title><style>{CSS}</style></head><body>
<h1>Finance Data Catalog</h1><p class="sub">Warehouse finance_dw · as of {as_of} · {len(md.TABLES)} tables, {len(rows)} columns · generated from governance/metadata.py and checked against the live warehouse</p>
<nav><a href="#tables">Tables</a><a href="#dictionary">Data dictionary and source-to-target mapping</a><a href="#lineage">Lineage</a><a href="#glossary">Business glossary</a><a href="dq_scorecard.html">DQ scorecard</a></nav>
<div class="card" id="tables"><h2>Tables, owners and stewards</h2><table><tr><th>Table</th><th>Description</th><th>Grain</th><th>Source</th><th>Data owner</th><th>Data steward</th></tr>{tbl_rows}</table></div>
<div class="card" id="dictionary"><h2>Data dictionary and source-to-target mapping</h2>
<p class="sub">Search any table, column, definition or Fusion source column. Confidential columns are masked in the dw_analyst schema.</p>
<input id="q" placeholder="Search, e.g. open_amount or AP_INVOICES_ALL" oninput="f(this.value)">
<table id="dict"><thead><tr><th>Table</th><th>Column</th><th>Type</th><th>Business definition</th><th>Classification</th><th>Source (Oracle Fusion)</th><th>Transformation rule</th></tr></thead><tbody>{col_rows}</tbody></table></div>
<div class="card" id="lineage"><h2>Lineage</h2><p class="sub">Oracle Fusion source tables flow through the PySpark data lake into the warehouse tables they feed. Column-level lineage is in the mapping above.</p>{lineage_svg()}</div>
<div class="card" id="glossary"><h2>Business glossary</h2><table>{gl}</table></div>
<script>function f(q){{q=q.toLowerCase();document.querySelectorAll('#dict tbody tr').forEach(r=>r.style.display=r.textContent.toLowerCase().includes(q)?'':'none')}}</script>
</body></html>"""
    with open(os.path.join(out, "data_catalog.html"), "w") as fh:
        fh.write(page)
    return rows


def write_scorecard(out, results, issues, as_of, overall, by_dim, history):
    dims = ["Completeness", "Uniqueness", "Validity", "Accuracy", "Consistency", "Timeliness"]
    tables = sorted({r["table_name"] for r in results})
    cell = {}
    for t in tables:
        for d in dims:
            rs = [r["score"] for r in results if r["table_name"] == t and r["dimension"] == d]
            cell[(t, d)] = sum(rs) / len(rs) if rs else None

    def shade(v):
        if v is None:
            return '<td class="n" style="color:#aaa">n/a</td>'
        # sequential single hue: lighter = better; failing cells get the darkest step
        bg = "#eef4fb" if v >= 99.99 else "#c9dcf3" if v >= 99 else "#8fb6e6" if v >= 95 else "#257de0"
        fg = "#191919" if v >= 95 else "#ffffff"
        return f'<td class="n" style="background:{bg};color:{fg}">{v:.2f}</td>'
    heat = "".join(f"<tr><td>{esc(t)}</td>" + "".join(shade(cell[(t, d)]) for d in dims) + "</tr>" for t in tables)
    rules = "".join(
        f"<tr><td>{esc(r['rule_id'])}</td><td>{esc(r['table_name'])}</td><td>{esc(r['dimension'])}</td><td>{esc(r['description'])}</td>"
        f"<td class='n'>{r['failing_rows']:,}</td><td class='n'>{r['total_rows']:,}</td><td class='n'>{r['score']:.2f}</td>"
        f"<td class='{'pass' if r['status'] == 'PASS' else 'fail'}'>{r['status']}</td></tr>" for r in results)
    iss = "".join(
        f"<tr><td>{esc(i['issue_id'])}</td><td>{esc(i['severity'])}</td><td>{esc(i['description'])}</td><td class='n'>{i['failing_rows']:,}</td>"
        f"<td>{esc(i['steward'])}</td><td>{esc(i['opened_on'])}</td><td>{esc(i['due_on'])}</td><td>{esc(i['status'])}</td></tr>"
        for i in issues)
    hist = "".join(f"<tr><td>{esc(d)}</td><td class='n'>{s:.2f}</td></tr>" for d, s in history)
    page = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Data Quality Scorecard</title><style>{CSS}</style></head><body>
<h1>Data Quality Scorecard</h1><p class="sub">Warehouse finance_dw · as of {as_of} · {len(results)} rules · score = 100 x (1 - failing rows / rows checked)</p>
<nav><a href="data_catalog.html">Data catalog</a></nav>
<div class="card"><h2>Overall score: {overall:.2f}</h2><p class="sub">{' · '.join(f'{d} {s:.2f}' for d, s in by_dim.items())}</p>
<table><tr><th>Table</th>{''.join(f'<th class="n">{d}</th>' for d in dims)}</tr>{heat}</table>
<p class="sub" style="margin-top:8px">Darker cells score lower. n/a = no rule of that dimension for the table.</p></div>
<div class="card"><h2>Open issues ({sum(1 for i in issues if i['status'] == 'Open')})</h2><table><tr><th>Issue</th><th>Severity</th><th>Rule</th><th class="n">Failing rows</th><th>Steward</th><th>Opened</th><th>Due (SLA)</th><th>Status</th></tr>{iss}</table></div>
<div class="card"><h2>Rules</h2><table><tr><th>Rule</th><th>Table</th><th>Dimension</th><th>Check</th><th class="n">Failing</th><th class="n">Checked</th><th class="n">Score</th><th>Result</th></tr>{rules}</table></div>
<div class="card"><h2>Score history</h2><table><tr><th>Run date</th><th class="n">Overall score</th></tr>{hist}</table></div>
</body></html>"""
    with open(os.path.join(out, "dq_scorecard.html"), "w") as fh:
        fh.write(page)


def write_xlsx(out, catalog_rows, results, issues, mdm_rows):
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    wb = Workbook()
    sheets = [
        ("Data Dictionary", ["Table", "Column", "Data type", "Business definition", "Classification", "Source (Oracle Fusion)",
                             "Transformation rule", "Data owner", "Data steward"], catalog_rows),
        ("Source-to-Target Map", ["Source (Oracle Fusion)", "Transformation rule", "Target table", "Target column", "Classification"],
         [[r[5], r[6], r[0], r[1], r[4]] for r in catalog_rows]),
        ("Business Glossary", ["Term", "Definition"], [[k, v] for k, v in md.GLOSSARY.items()]),
        ("DQ Results", ["Rule", "Table", "Dimension", "Check", "Failing rows", "Rows checked", "Score", "Result"],
         [[r["rule_id"], r["table_name"], r["dimension"], r["description"], r["failing_rows"], r["total_rows"],
           float(r["score"]), r["status"]] for r in results]),
        ("Issue Log", ["Issue", "Rule", "Table", "Severity", "Description", "Failing rows", "Owner", "Steward", "Opened",
                       "Due", "Status"],
         [[i["issue_id"], i["rule_id"], i["table_name"], i["severity"], i["description"], i["failing_rows"], i["owner"],
           i["steward"], str(i["opened_on"]), str(i["due_on"]), i["status"]] for i in issues]),
        ("MDM Match Candidates", ["Entity", "Group", "Key", "Name", "Activity (invoices)", "Golden record", "Similarity"], mdm_rows),
    ]
    wb.remove(wb.active)
    for name, head, data in sheets:
        ws = wb.create_sheet(name)
        ws.append(head)
        for c in ws[1]:
            c.font, c.fill = Font(bold=True), PatternFill("solid", fgColor="E8ECF1")
        for r in data:
            ws.append(list(r))
        for col in ws.columns:
            ws.column_dimensions[col[0].column_letter].width = min(max(len(str(c.value or "")) for c in col) + 2, 60)
        ws.freeze_panes = "A2"
        ws.auto_filter.ref = ws.dimensions
    wb.save(os.path.join(out, "Data_Governance_Workbook.xlsx"))


# ------------------------------------------------------------------------------------------------- main

def main():
    import psycopg2
    import psycopg2.extras
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", required=True)
    a = ap.parse_args()
    as_of = date.fromisoformat(a.as_of)
    m = Metrics("governance", a.as_of)
    out = os.path.join(os.environ.get("REPORTS_DIR", os.path.join(ROOT, "reports")), a.as_of, "governance")
    os.makedirs(out, exist_ok=True)

    con = psycopg2.connect(DSN)
    cur = con.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(DDL)

    # 1. catalog
    live, undocumented, missing = check_catalog(cur)

    # 4. MDM (feeds rules MD-U1 / MD-U2)
    cur.execute("""select s.supplier_key k, s.supplier_name n, count(f.invoice_id) act from dw.dim_supplier s
                   left join dw.fact_ap_invoice f using (supplier_key) group by 1, 2""")
    sup_groups = match_entities([(r["k"], r["n"], r["act"]) for r in cur.fetchall()])
    cur.execute("""select c.customer_key k, c.customer_name n, count(f.customer_trx_id) act from dw.dim_customer c
                   left join dw.fact_ar_invoice f using (customer_key) group by 1, 2""")
    cus_groups = match_entities([(r["k"], r["n"], r["act"]) for r in cur.fetchall()])
    cur.execute("delete from dw_gov.mdm_match where run_date = %s", (as_of,))
    mdm_rows = []
    for entity, groups in (("supplier", sup_groups), ("customer", cus_groups)):
        for gid, grp in enumerate(groups, start=1):
            golden = max(grp, key=lambda x: (x[0][2], -x[0][0]))[0][0]
            for (key, name, act, _), sim in grp:
                mdm_rows.append([entity, gid, key, name, act, key == golden, round(sim, 3)])
                cur.execute("insert into dw_gov.mdm_match values (%s,%s,%s,%s,%s,%s,%s,%s)",
                            (as_of, entity, gid, key, name, act, key == golden, sim))
    dup_count = {"dim_supplier": sum(len(g) - 1 for g in sup_groups), "dim_customer": sum(len(g) - 1 for g in cus_groups)}

    # 2. DQ rules
    results = []
    for rule_id, dim, desc, table, sql in md.DQ_RULES:
        cur.execute(f"select count(*) n from dw.{table}")
        total = cur.fetchone()["n"]
        if sql is None:
            failing = dup_count[table]
        else:
            cur.execute(sql, {"as_of": as_of})
            failing = int(list(cur.fetchone().values())[0] or 0)
        score = 100.0 * (1 - failing / total) if total else 100.0
        results.append(dict(rule_id=rule_id, dimension=dim, table_name=table, description=desc, failing_rows=int(failing),
                            total_rows=int(total), score=round(score, 2), status="PASS" if failing == 0 else "FAIL"))
    cur.execute("delete from dw_gov.dq_results where run_date = %s", (as_of,))
    for r in results:
        cur.execute("insert into dw_gov.dq_results values (%(run_date)s,%(rule_id)s,%(dimension)s,%(table_name)s,"
                    "%(description)s,%(failing_rows)s,%(total_rows)s,%(score)s,%(status)s)", {**r, "run_date": as_of})
    by_dim = {}
    for d in ["Completeness", "Uniqueness", "Validity", "Accuracy", "Consistency", "Timeliness"]:
        s = [r["score"] for r in results if r["dimension"] == d]
        by_dim[d] = sum(s) / len(s)
    overall = sum(by_dim.values()) / len(by_dim)

    # 3. issue log: open new, refresh existing, close resolved
    for r in results:
        iid = f"DQ-{r['rule_id']}"
        cur.execute("select status from dw_gov.issue_log where issue_id = %s", (iid,))
        row = cur.fetchone()
        owner, steward = md.OWNERS[md.TABLES[r["table_name"]]["domain"]]
        sev = SEVERITY[r["dimension"]]
        if r["status"] == "FAIL":
            if row is None or row["status"] == "Closed":
                cur.execute("""insert into dw_gov.issue_log values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'Open',%s,%s,null)
                               on conflict (issue_id) do update set status='Open', opened_on=excluded.opened_on,
                               due_on=excluded.due_on, last_seen=excluded.last_seen, failing_rows=excluded.failing_rows,
                               closed_on=null""",
                            (iid, r["rule_id"], r["table_name"], r["dimension"], r["description"], sev, owner, steward,
                             as_of, as_of + timedelta(days=SLA_DAYS[sev]), as_of, r["failing_rows"]))
            else:
                cur.execute("update dw_gov.issue_log set last_seen=%s, failing_rows=%s where issue_id=%s",
                            (as_of, r["failing_rows"], iid))
        elif row is not None and row["status"] == "Open":
            cur.execute("update dw_gov.issue_log set status='Closed', closed_on=%s, failing_rows=0 where issue_id=%s",
                        (as_of, iid))
    cur.execute("select * from dw_gov.issue_log order by status desc, severity, issue_id")
    issues = cur.fetchall()
    cur.execute("select run_date, avg(score) s from dw_gov.dq_results group by 1 order by 1")
    history = [(r["run_date"], float(r["s"])) for r in cur.fetchall()]

    # 5. masked schema
    masked = build_masked_schema(cur, live)
    con.commit()

    # 6. publish
    catalog_rows = write_catalog(out, live, a.as_of)
    write_scorecard(out, results, issues, a.as_of, overall, by_dim, history)
    write_xlsx(out, catalog_rows, results, issues, mdm_rows)
    with open(os.path.join(out, "issue_log.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(issues[0].keys() if issues else ["issue_id"])
        for i in issues:
            w.writerow(i.values())
    with open(os.path.join(out, "mdm_match_candidates.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["entity", "group", "key", "name", "activity", "golden_record", "similarity"])
        w.writerows(mdm_rows)
    with open(os.path.join(out, "governance_summary.json"), "w") as fh:
        json.dump({"as_of": a.as_of, "overall_dq_score": round(overall, 2), "by_dimension": {k: round(v, 2) for k, v in by_dim.items()},
                   "rules": len(results), "failing_rules": sum(r["status"] == "FAIL" for r in results),
                   "open_issues": sum(i["status"] == "Open" for i in issues),
                   "documented_columns": len(catalog_rows), "undocumented_columns": undocumented,
                   "supplier_duplicate_groups": len(sup_groups), "customer_duplicate_groups": len(cus_groups),
                   "masked_columns": masked}, fh, indent=2)
    con.close()

    open_issues = sum(i["status"] == "Open" for i in issues)
    m.gauge("governance.dq_score", round(overall, 2))
    m.gauge("governance.open_issues", open_issues)
    m.gauge("governance.undocumented_columns", len(undocumented))
    m.gauge("governance.mdm_duplicate_groups", len(sup_groups) + len(cus_groups))
    print(f"governance: DQ score {overall:.2f} ({sum(r['status'] == 'FAIL' for r in results)} of {len(results)} rules failing), "
          f"{open_issues} open issues, {len(sup_groups)} supplier + {len(cus_groups)} customer duplicate groups, "
          f"{len(catalog_rows)} columns documented, {masked} masked")
    if undocumented or missing:
        print("  schema drift: undocumented " + ", ".join(undocumented) + "; documented but missing " + ", ".join(missing))
        m.event("Undocumented warehouse schema change", ", ".join(undocumented + missing), alert_type="error")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
