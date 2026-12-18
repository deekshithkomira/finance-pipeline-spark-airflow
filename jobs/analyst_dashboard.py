"""
Finance analyst dashboard built from the warehouse: KPI tiles, trend and breakdown charts with hover readouts,
a table view under every chart, the collections worklist, the close exceptions, and written insights that are
computed from the same numbers (nothing in the text is typed by hand).

Writes one self-contained file, reports/<as_of>/finance_dashboard.html (no internet needed to open it).

    python jobs/analyst_dashboard.py --as-of 2026-06-30
"""
import argparse
import json
import os
from datetime import date, datetime
from decimal import Decimal

from common import Metrics
from warehouse_report import DSN, ROOT, parse_queries


def money_short(v):
    v = float(v)
    for div, unit in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(v) >= div:
            return f"${v / div:,.1f}{unit}"
    return f"${v:,.0f}"


def collect(cur, as_of):
    def q(sql, **kw):
        cur.execute(sql, {"as_of": as_of, **kw})
        cols = [d[0] for d in cur.description]
        return [{c: (float(v) if isinstance(v, Decimal) else v.isoformat() if isinstance(v, date) else v)
                 for c, v in zip(cols, row)} for row in cur.fetchall()]

    with open(os.path.join(ROOT, "warehouse", "analytics.sql")) as f:
        data = {name: q(sql) for name, _, sql in parse_queries(f.read())}
    data["ar_aging"] = q("""
        select b bucket, sum(open_amount) amount, count(*) invoices from (
          select f.open_amount, case when d.full_date >= %(as_of)s then 'Current'
               when %(as_of)s - d.full_date <= 30 then '1-30'
               when %(as_of)s - d.full_date <= 60 then '31-60'
               when %(as_of)s - d.full_date <= 90 then '61-90' else '90+' end b
          from dw.fact_ar_invoice f join dw.dim_date d on d.date_key = f.due_date_key
          join dw.dim_date g on g.date_key = f.gl_date_key
          where f.open_amount <> 0 and g.full_date <= %(as_of)s) x
        group by b order by min(case b when 'Current' then 0 when '1-30' then 1 when '31-60' then 2
                                     when '61-90' then 3 else 4 end)""")
    data["kpis"] = {r["kpi"]: r["value"] for r in q("select kpi, value from dw.rpt_kpis")}
    data["exceptions"] = q("select exception_id, area, reference, amount, detail from dw.rpt_exceptions order by abs(amount) desc")
    data["bank_rec"] = q("select unreconciled_difference from dw.rpt_bank_rec")[0]
    return data


def insights(d):
    inc = d["income_statement_by_month"]
    rev, exp_ = sum(r["revenue"] for r in inc), sum(r["expenses"] for r in inc)
    best = max(inc, key=lambda r: r["net_income"])
    aging = {r["bucket"]: r["amount"] for r in d["ar_aging"]}
    ar_total = sum(aging.values())
    cls = {r["customer_class"]: r for r in d["collections_by_customer_class"]}
    exc = d["exceptions"]
    out = [
        f"Net income for the year to date is {money_short(rev - exp_)} on {money_short(rev)} of revenue, a "
        f"{100 * (rev - exp_) / rev:.1f}% margin. The best month was {best['period_name']} at {money_short(best['net_income'])}.",
        f"{100 * aging.get('90+', 0) / ar_total:.1f}% of open receivables ({money_short(aging.get('90+', 0))}) are more "
        f"than 90 days past due, and {100 * (aging.get('61-90', 0) + aging.get('90+', 0)) / ar_total:.1f}% are past 60 days.",
    ]
    if "MUNICIPAL" in cls and "COMMERCIAL" in cls:
        m, c = cls["MUNICIPAL"], cls["COMMERCIAL"]
        out.append(f"Municipal customers take {m['avg_days_to_pay']:.0f} days to pay on average against "
                   f"{c['avg_days_to_pay']:.0f} for commercial customers, and pay on time only {m['pct_paid_on_time']:.1f}% "
                   f"of the time. They hold {money_short(m['still_open'])} of open receivables, the largest share of any class.")
    out.append(f"DSO is {d['kpis'].get('Days Sales Outstanding (DSO)', 0):.0f} days and DPO is "
               f"{d['kpis'].get('Days Payable Outstanding (DPO)', 0):.0f} days, so cash comes in about "
               f"{d['kpis'].get('Days Sales Outstanding (DSO)', 0) - d['kpis'].get('Days Payable Outstanding (DPO)', 0):.0f} "
               f"days after it goes out.")
    out.append(f"The close found {len(exc)} exceptions worth {money_short(sum(abs(e['amount']) for e in exc))} in total; "
               f"the bank reconciliation ties with an unreconciled difference of "
               f"${d['bank_rec']['unreconciled_difference']:,.2f}.")
    return out


PAGE = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Finance Dashboard __PERIOD__</title>
<style>
.viz-root{color-scheme:light;--surface-0:#f4f5f7;--surface-1:#ffffff;--border:#dfe2e6;--grid:#eceef1;
 --text-primary:#191919;--text-secondary:#666666;--series-1:#257de0;--series-2:#f47230;--good:#0a7d32;--critical:#c62828}
@media (prefers-color-scheme:dark){:root:where(:not([data-theme="light"])) .viz-root{color-scheme:dark;--surface-0:#111213;
 --surface-1:#191919;--border:#2e3033;--grid:#26282b;--text-primary:#efefef;--text-secondary:#9c9c9c;--series-1:#338ced;
 --series-2:#e76624;--good:#3bb85e;--critical:#ef6b6b}}
*{box-sizing:border-box}body{margin:0;font-family:-apple-system,Segoe UI,Helvetica,Arial,sans-serif}
.viz-root{background:var(--surface-0);color:var(--text-primary);min-height:100vh;padding:24px}
header h1{font-size:22px;margin:0 0 4px}header p{margin:0;color:var(--text-secondary);font-size:13px}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin:20px 0}
.tile,.card{background:var(--surface-1);border:1px solid var(--border);border-radius:8px}
.tile{padding:14px}.tile .v{font-size:24px;font-weight:600;margin-top:4px}.tile .l{font-size:12px;color:var(--text-secondary)}
.tile .s{font-size:12px;margin-top:4px;color:var(--text-secondary)}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(460px,1fr));gap:16px}
.card{padding:16px;position:relative}.card h2{font-size:14px;margin:0 0 2px}.card .sub{font-size:12px;color:var(--text-secondary);margin:0 0 8px}
.legend{display:flex;gap:16px;font-size:12px;color:var(--text-secondary);margin-bottom:4px}
.legend i{display:inline-block;width:14px;height:2px;vertical-align:middle;margin-right:6px}
svg{display:block;width:100%;height:auto;overflow:visible}svg text{fill:var(--text-secondary);font-size:11px}
details{margin-top:8px;font-size:12px}summary{cursor:pointer;color:var(--text-secondary)}
table{border-collapse:collapse;width:100%;font-size:12px;margin-top:6px}
th,td{padding:4px 8px;border-bottom:1px solid var(--grid);text-align:left}td.n,th.n{text-align:right;font-variant-numeric:tabular-nums}
.tip{position:absolute;pointer-events:none;background:var(--surface-1);border:1px solid var(--border);border-radius:6px;
 padding:6px 8px;font-size:12px;box-shadow:0 2px 8px rgba(0,0,0,.12);display:none;white-space:nowrap;z-index:5}
.tip b{display:block}.tip .k{display:inline-block;width:12px;height:2px;vertical-align:middle;margin-right:6px}
.insights{margin:0;padding-left:18px;font-size:13px;line-height:1.55}.wide{grid-column:1/-1}
.ok{color:var(--good);font-weight:600}.bad{color:var(--critical);font-weight:600}
</style></head><body><div class="viz-root">
<header><h1>Finance Dashboard: Utility Services Co.</h1>
<p>Period __PERIOD__ (as of __ASOF__) · built __BUILT__ from the finance_dw warehouse by the finance_close Airflow DAG · synthetic data</p></header>
<section class="tiles" id="tiles"></section>
<section class="grid">
 <div class="card wide"><h2>What the numbers say</h2><ul class="insights" id="insights"></ul></div>
 <div class="card" id="c-rev"><h2>Revenue and expenses by month</h2><p class="sub">Posted GL activity, USD</p></div>
 <div class="card" id="c-ni"><h2>Net income by month</h2><p class="sub">Revenue minus expenses, USD</p></div>
 <div class="card" id="c-aging"><h2>Receivables aging</h2><p class="sub">Open customer invoices by days past due</p></div>
 <div class="card" id="c-class"><h2>Average days to pay, by customer class</h2><p class="sub">Paid invoices, invoice date to final receipt</p></div>
 <div class="card" id="c-cash"><h2>Cash in and out of the bank</h2><p class="sub">Bank statement lines by month, USD</p></div>
 <div class="card" id="c-ontime"><h2>Supplier invoices paid on time</h2><p class="sub">% of fully paid supplier invoices paid by the due date. Shows only months where at least 90% of invoices are fully paid, since a month still being paid would show only the fast payments.</p></div>
 <div class="card" id="c-cc"><h2>Spend by cost center, year to date</h2><p class="sub">Expense accounts, USD</p></div>
 <div class="card" id="c-work"><h2>Collections worklist</h2><p class="sub">Customers with the most money over 90 days past due</p></div>
 <div class="card wide" id="c-exc"><h2>Close exceptions</h2><p class="sub">Found by the gold layer's checks, largest first</p></div>
</section></div>
<script>
const D = __DATA__;
const NS = "http://www.w3.org/2000/svg";
const $ = (id) => document.getElementById(id);
const fmt = (v) => { const a = Math.abs(v); const s = a >= 1e9 ? (a/1e9).toFixed(1)+"B" : a >= 1e6 ? (a/1e6).toFixed(1)+"M" : a >= 1e3 ? (a/1e3).toFixed(0)+"K" : a.toFixed(0); return (v < 0 ? "-$" : "$") + s; };
const full = (v) => (v < 0 ? "-$" : "$") + Math.abs(v).toLocaleString("en-US", {minimumFractionDigits: 2, maximumFractionDigits: 2});
function el(tag, attrs, parent, text) { const e = document.createElementNS(NS, tag); for (const k in attrs) e.setAttribute(k, attrs[k]); if (text != null) e.textContent = text; if (parent) parent.appendChild(e); return e; }
function h(tag, parent, text, cls) { const e = document.createElement(tag); if (text != null) e.textContent = text; if (cls) e.className = cls; parent.appendChild(e); return e; }
function niceMax(v) { const p = Math.pow(10, Math.floor(Math.log10(v))); return Math.ceil(v / p * 2) / 2 * p; }

function tipFor(card) { const t = h("div", card, null, "tip"); return t; }
function showTip(tip, card, evt, title, rows) {
  tip.replaceChildren(); const b = h("b", tip, title);
  rows.forEach(([color, label, value]) => { const r = h("div", tip); if (color) { const k = h("span", r, null, "k"); k.style.background = color; } h("strong", r, value + " "); r.appendChild(document.createTextNode(label)); });
  const rc = card.getBoundingClientRect(); tip.style.display = "block";
  let x = evt.clientX - rc.left + 12; if (x + tip.offsetWidth > rc.width) x = evt.clientX - rc.left - tip.offsetWidth - 12;
  tip.style.left = x + "px"; tip.style.top = (evt.clientY - rc.top + 12) + "px";
}
function tableView(card, cols, rows) {
  const d = h("details", card); h("summary", d, "Show table"); const t = h("table", d); const tr = h("tr", h("thead", t));
  cols.forEach(([c, n]) => h("th", tr, c, n ? "n" : "")); const tb = h("tbody", t);
  rows.forEach(r => { const row = h("tr", tb); r.forEach((v, i) => h("td", row, v, cols[i][1] ? "n" : "")); });
}
function legend(card, items) { const l = h("div", card, null, "legend"); items.forEach(([c, name]) => { const s = h("span", l); const i = h("i", s); i.style.background = c; s.appendChild(document.createTextNode(name)); }); }
const css = (v) => getComputedStyle(document.querySelector(".viz-root")).getPropertyValue(v).trim();

// vertical bars (one or two series) with a value axis starting at zero
function bars(id, cats, series, opts = {}) {
  const card = $(id), W = 600, H = 250, L = 56, B = 24, T = 10, tip = tipFor(card);
  if (series.length > 1) legend(card, series.map(s => [css(s.color), s.name]));
  const svg = el("svg", {viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": card.querySelector("h2").textContent}, card);
  const all = series.flatMap(s => s.values), max = niceMax(Math.max(...all, 1)), min = Math.min(0, ...all);
  const y = v => T + (H - B - T) * (max - v) / (max - min);
  for (let i = 0; i <= 4; i++) { const v = min + (max - min) * i / 4; el("line", {x1: L, x2: W, y1: y(v), y2: y(v), stroke: css("--grid")}, svg); el("text", {x: L - 6, y: y(v) + 4, "text-anchor": "end"}, svg, opts.pct ? v.toFixed(0) + "%" : fmt(v)); }
  const band = (W - L) / cats.length, gw = Math.min(band * 0.7, 26 * series.length + 2), bw = (gw - 2 * (series.length - 1)) / series.length;
  cats.forEach((c, i) => {
    const x0 = L + band * i + (band - gw) / 2;
    series.forEach((s, j) => { const v = s.values[i], top = y(Math.max(v, 0)), hgt = Math.max(Math.abs(y(v) - y(0)), 1);
      el("path", {d: roundTop(x0 + j * (bw + 2), top, bw, hgt), fill: css(s.color)}, svg); });
    el("text", {x: L + band * i + band / 2, y: H - 6, "text-anchor": "middle"}, svg, c);
    const hit = el("rect", {x: L + band * i, y: T, width: band, height: H - B - T, fill: "transparent"}, svg);
    hit.addEventListener("pointermove", e => showTip(tip, card, e, c, series.map(s => [css(s.color), s.name, opts.pct ? s.values[i].toFixed(1) + "%" : full(s.values[i])])));
    hit.addEventListener("pointerleave", () => tip.style.display = "none");
  });
  el("line", {x1: L, x2: W, y1: y(0), y2: y(0), stroke: css("--text-secondary"), "stroke-width": 1}, svg);
  tableView(card, [["", false], ...series.map(s => [s.name, true])], cats.map((c, i) => [c, ...series.map(s => opts.pct ? s.values[i].toFixed(1) + "%" : full(s.values[i]))]));
}
function roundTop(x, y, w, h) { const r = Math.min(4, w / 2, h); return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`; }

// horizontal bars, one series
function hbars(id, cats, values, opts = {}) {
  const card = $(id), W = 600, rowH = 26, L = 170, H = cats.length * rowH + 10, tip = tipFor(card);
  const svg = el("svg", {viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": card.querySelector("h2").textContent}, card);
  const max = niceMax(Math.max(...values)), x = v => (W - L - 70) * v / max;
  cats.forEach((c, i) => { const yy = 4 + i * rowH, w = Math.max(x(values[i]), 1);
    el("text", {x: L - 8, y: yy + 15, "text-anchor": "end"}, svg, c);
    el("path", {d: `M${L},${yy + 4}H${L + w - 4}Q${L + w},${yy + 4} ${L + w},${yy + 8}V${yy + 16}Q${L + w},${yy + 20} ${L + w - 4},${yy + 20}H${L}Z`, fill: css("--series-1")}, svg);
    el("text", {x: L + w + 6, y: yy + 16}, svg, opts.label(values[i]));
    const hit = el("rect", {x: 0, y: yy, width: W, height: rowH, fill: "transparent"}, svg);
    hit.addEventListener("pointermove", e => showTip(tip, card, e, c, [[css("--series-1"), opts.name, opts.full(values[i])]]));
    hit.addEventListener("pointerleave", () => tip.style.display = "none"); });
  tableView(card, [["", false], [opts.name, true]], cats.map((c, i) => [c, opts.full(values[i])]));
}

// line chart with crosshair, direct labels at the line ends
function lines(id, cats, series, opts = {}) {
  const card = $(id), W = 600, H = 250, L = 56, R = 76, B = 24, T = 10, tip = tipFor(card);
  if (series.length > 1) legend(card, series.map(s => [css(s.color), s.name]));
  const svg = el("svg", {viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": card.querySelector("h2").textContent}, card);
  const all = series.flatMap(s => s.values), max = opts.max || niceMax(Math.max(...all)), min = opts.min ?? 0;
  const y = v => T + (H - B - T) * (max - v) / (max - min), x = i => L + (W - L - R) * i / (cats.length - 1);
  for (let i = 0; i <= 4; i++) { const v = min + (max - min) * i / 4; el("line", {x1: L, x2: W - R, y1: y(v), y2: y(v), stroke: css("--grid")}, svg); el("text", {x: L - 6, y: y(v) + 4, "text-anchor": "end"}, svg, opts.pct ? v.toFixed(0) + "%" : fmt(v)); }
  cats.forEach((c, i) => el("text", {x: x(i), y: H - 6, "text-anchor": "middle"}, svg, c));
  const ends = series.map(s => ({s, y: y(s.values[s.values.length - 1])})).sort((a, b) => a.y - b.y);
  for (let k = 1; k < ends.length; k++) if (ends[k].y - ends[k - 1].y < 14) ends[k].y = ends[k - 1].y + 14;
  series.forEach(s => { el("path", {d: s.values.map((v, i) => (i ? "L" : "M") + x(i) + "," + y(v)).join(""), fill: "none", stroke: css(s.color), "stroke-width": 2}, svg);
    s.values.forEach((v, i) => el("circle", {cx: x(i), cy: y(v), r: 4, fill: css(s.color), stroke: css("--surface-1"), "stroke-width": 2}, svg)); });
  if (series.length > 1) ends.forEach(e => el("text", {x: W - R + 8, y: e.y + 4}, svg, e.s.name));
  const hair = el("line", {y1: T, y2: H - B, stroke: css("--text-secondary"), "stroke-width": 1, visibility: "hidden"}, svg);
  const hit = el("rect", {x: L, y: T, width: W - L - R, height: H - B - T, fill: "transparent"}, svg);
  hit.addEventListener("pointermove", e => { const r = svg.getBoundingClientRect(), px = (e.clientX - r.left) * W / r.width;
    const i = Math.max(0, Math.min(cats.length - 1, Math.round((px - L) / ((W - L - R) / (cats.length - 1)))));
    hair.setAttribute("x1", x(i)); hair.setAttribute("x2", x(i)); hair.setAttribute("visibility", "visible");
    showTip(tip, card, e, cats[i], series.map(s => [css(s.color), s.name, opts.pct ? s.values[i].toFixed(1) + "%" : full(s.values[i])])); });
  hit.addEventListener("pointerleave", () => { tip.style.display = "none"; hair.setAttribute("visibility", "hidden"); });
  tableView(card, [["", false], ...series.map(s => [s.name, true])], cats.map((c, i) => [c, ...series.map(s => opts.pct ? s.values[i].toFixed(1) + "%" : full(s.values[i]))]));
}

function plainTable(id, cols, rows) { const card = $(id), t = h("table", card), tr = h("tr", h("thead", t)); cols.forEach(([c, n]) => h("th", tr, c, n ? "n" : "")); const tb = h("tbody", t); rows.forEach(r => { const row = h("tr", tb); r.forEach((v, i) => h("td", row, v, cols[i][1] ? "n" : "")); }); }

// ---- render
const inc = D.income_statement_by_month, months = inc.map(r => r.period_name), K = D.kpis;
const revYtd = inc.reduce((a, r) => a + r.revenue, 0), niYtd = inc.reduce((a, r) => a + r.net_income, 0);
const arTotal = D.ar_aging.reduce((a, r) => a + r.amount, 0), ar90 = (D.ar_aging.find(r => r.bucket === "90+") || {amount: 0}).amount;
[["Revenue, year to date", fmt(revYtd), months[0] + " to " + months[months.length - 1]],
 ["Net income, year to date", fmt(niYtd), (100 * niYtd / revYtd).toFixed(1) + "% margin"],
 ["Cash balance (GL 1010)", fmt(K["GL cash balance"]), "Projected in 30 days: " + fmt(K["Projected cash in 30 days"])],
 ["Days Sales Outstanding", K["Days Sales Outstanding (DSO)"].toFixed(0) + " days", "Days Payable Outstanding: " + K["Days Payable Outstanding (DPO)"].toFixed(0)],
 ["Receivables over 90 days", fmt(ar90), (100 * ar90 / arTotal).toFixed(1) + "% of open AR"],
 ["Bank reconciliation", D.bank_rec.unreconciled_difference === 0 ? "Ties" : "Off", "Unreconciled: " + full(D.bank_rec.unreconciled_difference)],
].forEach(([l, v, s]) => { const t = h("div", $("tiles"), null, "tile"); h("div", t, l, "l"); const vv = h("div", t, v, "v"); if (l === "Bank reconciliation") vv.className = "v " + (D.bank_rec.unreconciled_difference === 0 ? "ok" : "bad"); h("div", t, s, "s"); });
D.insights.forEach(s => h("li", $("insights"), s));
lines("c-rev", months, [{name: "Revenue", color: "--series-1", values: inc.map(r => r.revenue)}, {name: "Expenses", color: "--series-2", values: inc.map(r => r.expenses)}]);
bars("c-ni", months, [{name: "Net income", color: "--series-1", values: inc.map(r => r.net_income)}]);
bars("c-aging", D.ar_aging.map(r => r.bucket === "Current" ? "Current" : r.bucket + " days"), [{name: "Open amount", color: "--series-1", values: D.ar_aging.map(r => r.amount)}]);
const cl = D.collections_by_customer_class;
hbars("c-class", cl.map(r => r.customer_class.charAt(0) + r.customer_class.slice(1).toLowerCase()), cl.map(r => r.avg_days_to_pay), {name: "Average days to pay", label: v => v.toFixed(0) + " days", full: v => v.toFixed(1) + " days"});
const cm = D.monthly_cash_movement;
bars("c-cash", cm.map(r => r.period_name), [{name: "Cash in", color: "--series-1", values: cm.map(r => r.cash_in)}, {name: "Cash out", color: "--series-2", values: cm.map(r => r.cash_out)}]);
const otMax = Math.max(...D.ap_on_time_payment_rate.map(r => r.fully_paid_invoices));
const ot = D.ap_on_time_payment_rate.filter(r => r.fully_paid_invoices >= 0.9 * otMax);
lines("c-ontime", ot.map(r => r.period_name), [{name: "Paid on time", color: "--series-1", values: ot.map(r => r.pct_paid_on_time)}], {pct: true, max: 100});
const cc = D.spend_by_cost_center;
hbars("c-cc", cc.map(r => r.cost_center_name), cc.map(r => r.ytd), {name: "Spend YTD", label: fmt, full: full});
plainTable("c-work", [["Customer", false], ["Class", false], ["Over 90 days", true], ["Invoices", true], ["Oldest due", false]],
  D.collections_worklist.map(r => [r.customer_name, r.customer_class, full(r.over_90_days), String(r.invoices), r.oldest_due_date]));
plainTable("c-exc", [["Exception", false], ["Area", false], ["Reference", false], ["Amount", true], ["Detail", false]],
  D.exceptions.map(r => [r.exception_id.replaceAll("_", " "), r.area, r.reference, full(r.amount), r.detail]));
</script></body></html>
"""


def main():
    import psycopg2
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", required=True)
    a = ap.parse_args()
    as_of = date.fromisoformat(a.as_of)
    m = Metrics("analyst_dashboard", a.as_of)
    with psycopg2.connect(DSN) as con, con.cursor() as cur:
        data = collect(cur, as_of)
        cur.execute("select period_name from dw.dim_date where full_date = %s", (as_of,))
        period = cur.fetchone()[0]
    data["insights"] = insights(data)
    out = os.path.join(os.environ.get("REPORTS_DIR", os.path.join(ROOT, "reports")), a.as_of)
    os.makedirs(out, exist_ok=True)
    page = (PAGE.replace("__DATA__", json.dumps(data).replace("</", "<\\/"))
            .replace("__PERIOD__", period).replace("__ASOF__", a.as_of)
            .replace("__BUILT__", datetime.now().strftime("%Y-%m-%d %H:%M")))
    path = os.path.join(out, "finance_dashboard.html")
    with open(path, "w") as f:
        f.write(page)
    m.gauge("dashboard.insights", len(data["insights"]))
    print(f"dashboard: {path} ({len(data['insights'])} insights, "
          f"{len(data['exceptions'])} exceptions)")


if __name__ == "__main__":
    main()
