"""
Data science on the warehouse, run by Airflow after every load. Three models, each judged against a simple
baseline on data it did not train on, and each writing its results back to the warehouse (schema dw_ds) so the
dashboard and collections team can use them.

 1. Late-payment risk (classification)
    Which open customer invoices will be paid late? Features known when the invoice is issued: customer class,
    payment terms, invoice size, the customer's own late-payment history from earlier months (no look-ahead),
    and the invoice month. Time-based split: train on invoices issued Jan-Mar, test on April.
    Baseline: each customer class's historical late rate. Gradient boosting must beat it on ROC AUC or the scores
    are not published. Open invoices are scored into dw_ds.ar_late_risk: a collections priority list ranked by
    expected late dollars (probability x open amount).

 2. Anomaly detection
    a. Benford's law on supplier invoice amounts: first-digit distribution vs Benford, with chi-square and
       mean absolute deviation (Nigrini's conformity thresholds).
    b. Journal-entry testing: risk points for the classic red flags (unposted, manual, round amount, weekend,
       last days of the month, unusual size for its source), with an Isolation Forest score over the same
       features breaking ties, to rank the journals an auditor should look at first. Written to
       dw_ds.journal_anomalies.

 3. Cash forecast
    Daily net bank cash flow, modeled on weekday and month-end effects, the cash flow on the same weekday one,
    two and three weeks earlier, and the AR and AP amounts that fell due in the previous week, month and two
    months (ridge regression). Due dates are known in advance, so the model
    only uses information a treasury analyst has on the forecast date.
    Backtest: train through May, forecast June, compare with a seasonal-naive baseline (same weekday last week).
    Then refit on everything and forecast the next 30 days into dw_ds.cash_forecast.

    python jobs/data_science.py --as-of 2026-06-30
"""
import argparse
import json
import os
from datetime import date, timedelta

import numpy as np
import pandas as pd

from common import Metrics

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DSN = os.environ.get("DW_DSN", "host=localhost port=5433 dbname=finance_dw user=finance")
SEED = 7
BENFORD = np.log10(1 + 1 / np.arange(1, 10))


def read(con, sql, **params):
    return pd.read_sql_query(sql, con, params=params)


# --------------------------------------------------------------------------------------------- 1. late payment

def late_payment(con, as_of):
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.metrics import average_precision_score, confusion_matrix, roc_auc_score

    inv = read(con, """
        select f.customer_trx_id, f.trx_number, f.customer_key, c.customer_name, c.customer_class,
               g.full_date gl_date, d.full_date due_date, f.invoice_amount, f.open_amount, f.last_receipt_date
        from dw.fact_ar_invoice f join dw.dim_customer c using (customer_key)
        join dw.dim_date g on g.date_key = f.gl_date_key join dw.dim_date d on d.date_key = f.due_date_key
        where g.full_date <= %(as_of)s""", as_of=as_of)
    for col in ("gl_date", "due_date", "last_receipt_date"):
        inv[col] = pd.to_datetime(inv[col])
    inv["paid"] = inv["open_amount"] == 0
    inv["late"] = (inv["last_receipt_date"] > inv["due_date"]).astype(int)
    inv["days_late"] = (inv["last_receipt_date"] - inv["due_date"]).dt.days
    inv["issue_month"] = inv["gl_date"].dt.to_period("M")
    inv["receipt_month"] = inv["last_receipt_date"].dt.to_period("M")

    # customer history from invoices settled in EARLIER months only (no look-ahead)
    paid = inv[inv["paid"]]
    hist = (paid.groupby(["customer_key", "receipt_month"])
            .agg(n=("late", "size"), n_late=("late", "sum"), sum_days_late=("days_late", "sum")).reset_index())
    months = pd.period_range(inv["issue_month"].min(), inv["issue_month"].max(), freq="M")
    rows = []
    for ck, g in hist.groupby("customer_key"):
        g = g.set_index("receipt_month").reindex(months, fill_value=0)
        cum = g[["n", "n_late", "sum_days_late"]].cumsum().shift(1, fill_value=0)
        cum["customer_key"], cum["issue_month"] = ck, cum.index
        rows.append(cum.reset_index(drop=True))
    hist = pd.concat(rows)
    df = inv.merge(hist, on=["customer_key", "issue_month"], how="left").fillna({"n": 0, "n_late": 0, "sum_days_late": 0})
    df["cust_late_rate"] = np.where(df["n"] > 0, df["n_late"] / df["n"].clip(lower=1), np.nan)
    df["cust_avg_days_late"] = np.where(df["n"] > 0, df["sum_days_late"] / df["n"].clip(lower=1), np.nan)
    df["cust_history_n"] = df["n"]
    df["terms_days"] = (df["due_date"] - df["gl_date"]).dt.days
    df["log_amount"] = np.log1p(df["invoice_amount"].astype(float))
    df["month"] = df["gl_date"].dt.month
    df["class_code"] = df["customer_class"].map({"COMMERCIAL": 0, "INDUSTRIAL": 1, "MUNICIPAL": 2})
    feats = ["class_code", "terms_days", "log_amount", "month", "cust_late_rate", "cust_avg_days_late", "cust_history_n"]

    train = df[df["paid"] & (df["gl_date"] < "2026-04-01")]
    test = df[df["paid"] & (df["gl_date"] >= "2026-04-01") & (df["gl_date"] < "2026-05-01")]
    model = HistGradientBoostingClassifier(max_iter=200, learning_rate=0.08, random_state=SEED,
                                           categorical_features=[0])
    model.fit(train[feats], train["late"])
    p = model.predict_proba(test[feats])[:, 1]
    class_rate = train.groupby("customer_class")["late"].mean()
    p_base = test["customer_class"].map(class_rate).fillna(train["late"].mean())
    auc, auc_base = roc_auc_score(test["late"], p), roc_auc_score(test["late"], p_base)
    ap, ap_base = average_precision_score(test["late"], p), average_precision_score(test["late"], p_base)
    tn, fp, fn, tp = confusion_matrix(test["late"], (p >= 0.5).astype(int)).ravel()
    # permutation importance on the test month: how much AUC drops when one feature is shuffled
    rng = np.random.default_rng(SEED)
    importance = {}
    for f_ in feats:
        x = test[feats].copy()
        x[f_] = rng.permutation(x[f_].values)
        importance[f_] = round(auc - roc_auc_score(test["late"], model.predict_proba(x)[:, 1]), 4)

    metrics = dict(train_rows=len(train), test_rows=len(test), late_rate_test=round(test["late"].mean(), 4),
                   roc_auc=round(auc, 4), roc_auc_baseline=round(auc_base, 4), avg_precision=round(ap, 4),
                   avg_precision_baseline=round(ap_base, 4), precision_at_0_5=round(tp / max(tp + fp, 1), 4),
                   recall_at_0_5=round(tp / max(tp + fn, 1), 4), confusion=dict(tn=int(tn), fp=int(fp), fn=int(fn), tp=int(tp)),
                   importance=dict(sorted(importance.items(), key=lambda kv: -kv[1])))
    beats = auc > auc_base

    # refit on every paid invoice and score the open ones
    full = df[df["paid"]]
    model.fit(full[feats], full["late"])
    open_ = df[~df["paid"]].copy()
    open_["late_probability"] = model.predict_proba(open_[feats])[:, 1]
    open_["expected_late_amount"] = open_["late_probability"] * open_["open_amount"].astype(float)
    open_ = open_.sort_values("expected_late_amount", ascending=False)
    return metrics, beats, open_[["customer_trx_id", "trx_number", "customer_key", "customer_name", "customer_class",
                                  "due_date", "open_amount", "late_probability", "expected_late_amount"]]


# --------------------------------------------------------------------------------------------- 2. anomalies

def benford(con, as_of):
    amt = read(con, """select f.invoice_amount from dw.fact_ap_invoice f join dw.dim_date d on d.date_key = f.gl_date_key
                       where d.full_date <= %(as_of)s and f.invoice_amount >= 10""", as_of=as_of)["invoice_amount"].astype(float)
    first = amt.astype(str).str.lstrip("0.").str[0].astype(int)
    obs = first.value_counts(normalize=True).reindex(range(1, 10), fill_value=0).values
    n = len(first)
    chi2 = float(n * np.sum((obs - BENFORD) ** 2 / BENFORD))
    mad = float(np.mean(np.abs(obs - BENFORD)))
    verdict = ("close conformity" if mad < 0.006 else "acceptable conformity" if mad < 0.012
               else "marginal conformity" if mad < 0.015 else "nonconformity")
    return dict(n=n, chi_square=round(chi2, 1), chi_square_critical_5pct=15.51, mad=round(mad, 4), verdict=verdict,
                observed=[round(x, 4) for x in obs], expected=[round(x, 4) for x in BENFORD])


def journal_anomalies(con, as_of, top=25):
    from sklearn.ensemble import IsolationForest
    j = read(con, """
        select f.je_header_id, min(f.je_source) je_source, min(f.je_category) je_category, min(f.journal_status) status,
               min(d.full_date) je_date, bool_or(d.is_weekend) weekend, count(*) lines, sum(f.debit) total,
               max(f.reference) reference
        from dw.fact_gl_journal_line f join dw.dim_date d using (date_key)
        where d.full_date <= %(as_of)s group by 1""", as_of=as_of)
    j["total"] = j["total"].astype(float)
    j["log_total"] = np.log1p(j["total"])
    j["round_thousand"] = ((j["total"] % 1000) == 0).astype(int)
    j["manual"] = (j["je_source"] == "Manual").astype(int)
    j["unposted"] = (j["status"] != "P").astype(int)
    j["weekend"] = j["weekend"].astype(int)
    src_freq = j["je_source"].map(j["je_source"].value_counts(normalize=True))
    j["source_rarity"] = -np.log(src_freq)
    z = j.groupby("je_source")["log_total"].transform(lambda s: (s - s.mean()) / (s.std() or 1))
    j["size_z"] = z.fillna(0)
    feats = ["log_total", "lines", "round_thousand", "manual", "unposted", "weekend", "source_rarity", "size_z"]
    iso = IsolationForest(n_estimators=200, contamination="auto", random_state=SEED).fit(j[feats])
    j["anomaly_score"] = -iso.score_samples(j[feats])
    # journal-entry testing (as in audit standards on management override): risk points from the classic red flags,
    # with the Isolation Forest score breaking ties among journals that carry the same flags
    je_date = pd.to_datetime(j["je_date"])
    j["period_end"] = (je_date.dt.days_in_month - je_date.dt.day < 3).astype(int)
    j["risk_points"] = (3 * j["unposted"] + 2 * j["manual"] + j["round_thousand"] + j["weekend"] + j["period_end"]
                        + (j["size_z"].abs() > 3).astype(int))
    j = j.sort_values(["risk_points", "anomaly_score"], ascending=False)

    def why(r):
        out = []
        if r.unposted: out.append("unposted")
        if r.manual: out.append("manual entry")
        if r.round_thousand: out.append("round amount")
        if r.weekend: out.append("dated on a weekend")
        if abs(r.size_z) > 3: out.append(f"size {r.size_z:+.1f} std devs vs its source")
        if r.source_rarity > 6: out.append("rare source")
        if r.period_end: out.append("posted in the last days of the month")
        return ", ".join(out) or "unusual combination"
    j["reasons"] = j.apply(why, axis=1)
    return j.head(top)[["je_header_id", "je_source", "je_category", "status", "je_date", "lines", "total", "reference",
                        "risk_points", "anomaly_score", "reasons"]], len(j)


# --------------------------------------------------------------------------------------------- 3. cash forecast

def _features(days, due, hist=None):
    """Calendar effects plus scheduled AR and AP due amounts. Every due amount comes from an invoice issued at
    least 30 days earlier (shortest payment terms), so it is known before the day being forecast."""
    d = pd.DatetimeIndex(days)
    x = pd.DataFrame(index=d)
    for k in range(7):
        x[f"dow_{k}"] = (d.dayofweek == k).astype(int)
    x["month_end"] = d.is_month_end.astype(int)
    x["first_week"] = (d.day <= 7).astype(int)
    for side in ("ar", "ap"):
        s = due[side]
        for name, lo, hi in (("w0", 0, 6), ("w1", 7, 29), ("w2", 30, 59)):
            x[f"{side}_due_{name}"] = [s.loc[day - pd.Timedelta(days=hi): day - pd.Timedelta(days=lo)].sum() / 1e6 for day in d]
    if hist is not None:   # the same weekly history the seasonal-naive baseline uses
        for lag in (7, 14, 21):
            x[f"lag_{lag}"] = [hist.get(day - pd.Timedelta(days=lag), 0.0) / 1e6 for day in d]
    return x


def cash_forecast(con, as_of, horizon=30):
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    s = read(con, """select d.full_date as day, sum(b.amount) as net from dw.fact_bank_line b join dw.dim_date d using (date_key)
                     where d.full_date <= %(as_of)s group by 1 order by 1""", as_of=as_of)
    s["day"] = pd.to_datetime(s["day"])
    s = s.set_index("day")["net"].astype(float)
    s = s.reindex(pd.date_range("2026-02-01", as_of), fill_value=0.0)   # January is the opening ramp-up month
    span = pd.date_range("2025-11-01", pd.Timestamp(as_of) + timedelta(days=horizon))
    due = {}
    for side, tbl in (("ar", "fact_ar_invoice"), ("ap", "fact_ap_invoice")):
        q = read(con, f"""select d.full_date as day, sum(f.invoice_amount) as amt from dw.{tbl} f
                          join dw.dim_date d on d.date_key = f.due_date_key join dw.dim_date g on g.date_key = f.gl_date_key
                          where g.full_date <= %(as_of)s group by 1""", as_of=as_of)
        due[side] = q.set_index(pd.to_datetime(q["day"]))["amt"].astype(float).reindex(span, fill_value=0.0)
    cut = pd.Timestamp(as_of).replace(day=1)
    tr, te = s[s.index < cut], s[s.index >= cut]
    model = lambda: make_pipeline(StandardScaler(), Ridge(alpha=3.0))
    hist = s.to_dict()
    fit_from = tr.index[21:]                       # first three weeks only seed the lags
    m = model().fit(_features(fit_from, due, hist), tr.loc[fit_from].values)
    pred = m.predict(_features(te.index, due, hist))
    naive = s.shift(7).loc[te.index].values
    mae, mae_naive = float(np.mean(np.abs(pred - te.values))), float(np.mean(np.abs(naive - te.values)))
    total_err = float(abs(pred.sum() - te.sum()) / max(abs(te.sum()), 1))
    naive_total_err = float(abs(naive.sum() - te.sum()) / max(abs(te.sum()), 1))
    m = model().fit(_features(s.index[21:], due, hist), s.iloc[21:].values)
    resid_sd = float(np.std(s.iloc[21:].values - m.predict(_features(s.index[21:], due, hist))))
    # the next 30 days, one day at a time: each forecast becomes history for the lags of the days after it
    future = pd.date_range(pd.Timestamp(as_of) + timedelta(days=1), periods=horizon)
    vals = []
    for day in future:
        v = float(m.predict(_features([day], due, hist))[0])
        hist[day] = v
        vals.append(v)
    fc = pd.DataFrame({"day": future.date, "forecast_net_cash": vals})
    fc["low_80"], fc["high_80"] = fc["forecast_net_cash"] - 1.28 * resid_sd, fc["forecast_net_cash"] + 1.28 * resid_sd
    back = pd.DataFrame({"day": te.index.date, "actual": te.values, "forecast": pred, "naive": naive})
    return dict(backtest_month=str(cut.date())[:7], mae=round(mae, 2), mae_seasonal_naive=round(mae_naive, 2),
                month_total_error_pct=round(100 * total_err, 2), naive_month_total_error_pct=round(100 * naive_total_err, 2),
                beats_baseline=bool(mae < mae_naive),
                next_30_days_net=round(float(fc["forecast_net_cash"].sum()), 2)), fc, back


# --------------------------------------------------------------------------------------------- report

def svg_bars(labels, a, b, names, h=180, w=560, pct=False):
    step = 0.05 if pct else 10 ** np.floor(np.log10(max(max(a), max(b))))
    n = int(np.ceil(max(max(a), max(b)) * 1.05 / step))
    mx = n * step
    bw, gap = (w - 60) / len(labels), 3
    out = [f'<svg viewBox="0 0 {w} {h + 30}" role="img" style="width:100%;max-width:{w}px">']
    for i in range(n + 1):
        y = 10 + h * i / n
        out.append(f'<line x1="50" x2="{w}" y1="{y}" y2="{y}" stroke="#eceef1"/><text x="44" y="{y + 4}" text-anchor="end" font-size="10" fill="#666">{(mx - i * step) * (100 if pct else 1):.0f}{"%" if pct else ""}</text>')
    for i, lab in enumerate(labels):
        x = 50 + i * bw + 6
        for k, (v, color) in enumerate(((a[i], "#257de0"), (b[i], "#f47230"))):
            hh = h * v / mx
            out.append(f'<rect x="{x + k * (bw - 12) / 2 + (gap if k else 0)}" y="{10 + h - hh}" width="{(bw - 12) / 2 - gap}" height="{hh}" rx="2" fill="{color}"><title>{lab}: {names[k]} {v * (100 if pct else 1):.1f}{"%" if pct else ""}</title></rect>')
        out.append(f'<text x="{x + (bw - 12) / 2}" y="{h + 26}" text-anchor="middle" font-size="11" fill="#666">{lab}</text>')
    out.append("</svg>")
    leg = "".join(f'<span style="margin-right:14px;font-size:12px;color:#666"><span style="display:inline-block;width:14px;height:2px;background:{c};vertical-align:middle;margin-right:5px"></span>{n}</span>'
                  for n, c in zip(names, ("#257de0", "#f47230")))
    return f"<div>{leg}</div>" + "".join(out)


def write_report(out, as_of, lp, beats, risk, bf, anomalies, n_journals, cf, fc, back):
    def tbl(df, money=(), pct=()):
        head = "".join(f"<th>{c.replace('_', ' ')}</th>" for c in df.columns)
        body = ""
        for _, r in df.iterrows():
            cells = []
            for c in df.columns:
                v = r[c]
                if c in money:
                    cells.append(f'<td class="n">${float(v):,.2f}</td>')
                elif c in pct:
                    cells.append(f'<td class="n">{100 * float(v):.1f}%</td>')
                elif isinstance(v, float):
                    cells.append(f'<td class="n">{v:,.3f}</td>')
                else:
                    cells.append(f"<td>{v}</td>")
            body += "<tr>" + "".join(cells) + "</tr>"
        return f"<table><tr>{head}</tr>{body}</table>"
    imp = "".join(f"<tr><td>{k.replace('_', ' ')}</td><td class='n'>{v:.4f}</td></tr>" for k, v in lp["importance"].items())
    c = lp["confusion"]
    page = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Data Science Report</title><style>
body{{font-family:-apple-system,Segoe UI,Helvetica,Arial,sans-serif;margin:24px;color:#191919;background:#f4f5f7}}
h1{{font-size:22px;margin:0 0 4px}}h2{{font-size:16px;margin:0 0 6px}}p{{font-size:13px;line-height:1.5}}.sub{{color:#666;margin:0 0 12px}}
.card{{background:#fff;border:1px solid #dfe2e6;border-radius:8px;padding:16px;margin-bottom:16px}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin:10px 0}}
.k{{border:1px solid #dfe2e6;border-radius:6px;padding:10px}}.k b{{display:block;font-size:20px}}.k span{{font-size:12px;color:#666}}
table{{border-collapse:collapse;width:100%;font-size:12px}}th,td{{padding:4px 8px;border-bottom:1px solid #eceef1;text-align:left}}
th{{background:#f0f2f5}}td.n{{text-align:right;font-variant-numeric:tabular-nums}}</style></head><body>
<h1>Data Science Report</h1><p class="sub">Warehouse finance_dw · as of {as_of} · models judged on data they did not train on, against a simple baseline</p>

<div class="card"><h2>1. Which open invoices will be paid late?</h2>
<p>Gradient boosting trained on invoices issued January to March and tested on April ({lp['test_rows']:,} invoices, {100 * lp['late_rate_test']:.1f}% paid late).
The baseline guesses each customer class's historical late rate. {'The model beats the baseline, so its scores are published.' if beats else 'The model did NOT beat the baseline, so scores were not published.'}</p>
<div class="grid"><div class="k"><b>{lp['roc_auc']:.3f}</b><span>ROC AUC (baseline {lp['roc_auc_baseline']:.3f})</span></div>
<div class="k"><b>{lp['avg_precision']:.3f}</b><span>Average precision (baseline {lp['avg_precision_baseline']:.3f})</span></div>
<div class="k"><b>{100 * lp['precision_at_0_5']:.1f}%</b><span>Precision at 0.5</span></div>
<div class="k"><b>{100 * lp['recall_at_0_5']:.1f}%</b><span>Recall at 0.5</span></div></div>
<p>Confusion matrix at 0.5 on the April test month: {c['tp']:,} late invoices caught, {c['fn']:,} missed, {c['fp']:,} false alarms, {c['tn']:,} correctly cleared.</p>
<table style="max-width:420px"><tr><th>Feature</th><th class="n">AUC drop when shuffled</th></tr>{imp}</table>
<h2 style="margin-top:14px">Collections priority: open invoices ranked by expected late dollars</h2>
{tbl(risk.head(15).assign(due_date=lambda d: d.due_date.dt.date)[['trx_number', 'customer_name', 'customer_class', 'due_date', 'open_amount', 'late_probability', 'expected_late_amount']], money=('open_amount', 'expected_late_amount'), pct=('late_probability',))}</div>

<div class="card"><h2>2a. Benford's law on supplier invoice amounts</h2>
<p>{bf['n']:,} invoices. Mean absolute deviation {bf['mad']:.4f}: <b>{bf['verdict']}</b> (Nigrini: under 0.006 close, under 0.012 acceptable, under 0.015 marginal).
Chi-square {bf['chi_square']:,.1f} against a 5% critical value of 15.51; with this many invoices chi-square flags even tiny departures, which is why MAD is the better guide.</p>
{svg_bars([str(i) for i in range(1, 10)], bf['observed'], bf['expected'], ['Observed share', "Benford's law"], pct=True)}</div>

<div class="card"><h2>2b. Journals an auditor should look at first</h2>
<p>{n_journals:,} journals scored. Risk points for the classic journal-entry red flags (unposted 3, manual 2, and 1 each for a round amount, weekend date, last days of the month and unusual size for its source), with an Isolation Forest anomaly score breaking ties. Top 15 shown, with the reasons.</p>
{tbl(anomalies.assign(je_date=lambda d: pd.to_datetime(d.je_date).dt.date)[['je_header_id', 'je_source', 'je_category', 'status', 'je_date', 'lines', 'total', 'risk_points', 'anomaly_score', 'reasons']].head(15), money=('total',))}</div>

<div class="card"><h2>3. Cash forecast</h2>
<p>Daily net bank cash flow modeled on weekday and month-end effects, the same weekday one to three weeks earlier, and the customer and supplier invoice amounts that fell due over the previous week, month and two months (known in advance from due dates). Backtest on {cf['backtest_month']}: mean absolute error {cf['mae']:,.0f} a day
against {cf['mae_seasonal_naive']:,.0f} for the seasonal-naive baseline (same weekday last week); the month's total was off by {cf['month_total_error_pct']:.1f}% (naive: {cf['naive_month_total_error_pct']:.1f}%).
Forecast net cash flow for the next 30 days: <b>${cf['next_30_days_net']:,.0f}</b> (daily values with an 80% range in cash_forecast.csv).</p>
{tbl(back.assign(week=pd.to_datetime(back.day).dt.isocalendar().week).groupby('week', as_index=False)[['actual', 'forecast', 'naive']].sum(), money=('actual', 'forecast', 'naive'))}
<p class="sub">Backtest by ISO week: actual vs model vs seasonal naive.</p></div>
</body></html>"""
    with open(os.path.join(out, "data_science_report.html"), "w") as fh:
        fh.write(page)


def main():
    import psycopg2
    from psycopg2.extras import execute_values
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", required=True)
    a = ap.parse_args()
    as_of = date.fromisoformat(a.as_of)
    m = Metrics("data_science", a.as_of)
    out = os.path.join(os.environ.get("REPORTS_DIR", os.path.join(ROOT, "reports")), a.as_of, "data_science")
    os.makedirs(out, exist_ok=True)
    con = psycopg2.connect(DSN)
    import warnings
    warnings.filterwarnings("ignore", message=".*pandas only supports SQLAlchemy.*")

    lp, beats, risk = late_payment(con, as_of)
    bf = benford(con, as_of)
    anomalies, n_journals = journal_anomalies(con, as_of)
    cf, fc, back = cash_forecast(con, as_of)

    cur = con.cursor()
    cur.execute("""create schema if not exists dw_ds;
        create table if not exists dw_ds.ar_late_risk (as_of date, customer_trx_id bigint, trx_number varchar(30),
          customer_key bigint, customer_class varchar(20), due_date date, open_amount numeric(14,2),
          late_probability numeric(6,4), expected_late_amount numeric(14,2));
        create table if not exists dw_ds.journal_anomalies (as_of date, je_header_id bigint, je_source varchar(40),
          je_category varchar(40), status char(1), je_date date, lines int, total numeric(16,2),
          risk_points int, anomaly_score numeric(8,5), reasons varchar(200));
        create table if not exists dw_ds.cash_forecast (as_of date, day date, forecast_net_cash numeric(16,2),
          low_80 numeric(16,2), high_80 numeric(16,2));
        create table if not exists dw_ds.model_runs (as_of date primary key, metrics jsonb);""")
    for t in ("ar_late_risk", "journal_anomalies", "cash_forecast"):
        cur.execute(f"delete from dw_ds.{t} where as_of = %s", (as_of,))
    if beats:
        execute_values(cur, "insert into dw_ds.ar_late_risk values %s",
                       [(as_of, int(r.customer_trx_id), r.trx_number, int(r.customer_key), r.customer_class, r.due_date.date(),
                         float(r.open_amount), float(r.late_probability), float(r.expected_late_amount)) for r in risk.itertuples()])
    execute_values(cur, "insert into dw_ds.journal_anomalies values %s",
                   [(as_of, int(r.je_header_id), r.je_source, r.je_category, r.status, r.je_date, int(r.lines), float(r.total),
                     int(r.risk_points), float(r.anomaly_score), r.reasons) for r in anomalies.itertuples()])
    execute_values(cur, "insert into dw_ds.cash_forecast values %s",
                   [(as_of, r.day, float(r.forecast_net_cash), float(r.low_80), float(r.high_80)) for r in fc.itertuples()])
    summary = dict(late_payment=lp, late_payment_published=bool(beats), benford=bf, cash_forecast=cf,
                   top_anomalies=anomalies.head(5)[["je_header_id", "je_source", "total", "reasons"]].astype(str).to_dict("records"))
    cur.execute("insert into dw_ds.model_runs values (%s, %s) on conflict (as_of) do update set metrics = excluded.metrics",
                (as_of, json.dumps(summary, default=str)))
    con.commit()
    con.close()

    risk.to_csv(os.path.join(out, "ar_late_risk.csv"), index=False)
    anomalies.to_csv(os.path.join(out, "journal_anomalies.csv"), index=False)
    fc.to_csv(os.path.join(out, "cash_forecast.csv"), index=False)
    with open(os.path.join(out, "model_metrics.json"), "w") as fh:
        json.dump(summary, fh, indent=2, default=str)
    write_report(out, a.as_of, lp, beats, risk, bf, anomalies, n_journals, cf, fc, back)

    m.gauge("ds.late_payment_auc", lp["roc_auc"])
    m.gauge("ds.late_payment_auc_lift", round(lp["roc_auc"] - lp["roc_auc_baseline"], 4))
    m.gauge("ds.benford_mad", bf["mad"])
    m.gauge("ds.cash_forecast_mae", cf["mae"])
    print(f"data science: late-payment AUC {lp['roc_auc']:.3f} vs baseline {lp['roc_auc_baseline']:.3f} "
          f"({'published' if beats else 'NOT published'}); Benford MAD {bf['mad']:.4f} ({bf['verdict']}); "
          f"cash forecast MAE {cf['mae']:,.0f} vs naive {cf['mae_seasonal_naive']:,.0f}; "
          f"top anomaly: journal {anomalies.iloc[0].je_header_id} ({anomalies.iloc[0].reasons})")
    if not beats:
        m.event("Late-payment model did not beat its baseline", json.dumps(lp), alert_type="warning")


if __name__ == "__main__":
    main()
