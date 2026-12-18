"""
finance_close: daily month-end close pipeline, from the operational database to the warehouse.

    source_ready >> extract_oltp >> build_silver >> data_quality_gate >> build_gold
                                                                          ├─> publish_close_pack
                                                                          └─> load_warehouse ─┬─> build_close_report   ─┐
                                                                                              ├─> build_oracle_reports ─┤
                                                                                              ├─> build_dashboard      ─┼─> uat_traceability
                                                                                              ├─> data_governance      ─┤
                                                                                              └─> data_science         ─┘

- source_ready waits until the operational database holds the day's transactions.
- extract_oltp pulls only rows changed since the last watermark (PySpark over JDBC) into the data lake.
- The data quality gate fails the run (and stops everything after it) if any integrity check fails.
- build_gold fails the run if the bank reconciliation does not tie to zero.
- load_warehouse publishes the star schema in one transaction and fails if counts don't match the lake.
- build_oracle_reports writes Oracle Fusion-style GL, AP, AR and Cash Management reports (PDF + Excel) and fails if
  any report's control check fails (trial balance out of balance, aging not equal to the subledger, bank rec off).
- build_dashboard writes the analyst dashboard (KPIs, charts, worklist, exceptions, written insights).
- data_governance checks the catalog against the warehouse, scores 23 DQ rules, keeps the issue log, finds duplicate
  suppliers/customers and refreshes the masked analyst schema.
- data_science scores open invoices for late-payment risk, flags unusual journals, runs Benford's test and forecasts cash.
- uat_traceability runs the 16 acceptance tests against this run's outputs and writes the traceability matrix.
- Each Spark step retries twice with exponential backoff and has a 45-minute timeout.
- Every task failure and every finished run sends an event and metrics to Datadog (DogStatsD, port 8125).
"""
import json
import os
import shutil
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "jobs"))
RUN = f"{ROOT}/bin/run_job.sh"
LAKE = os.environ.get("FINANCE_LAKE", os.path.join(ROOT, "lake"))
# run_date = the extract folder to process; as_of = the period-end date the close pack is run for.
# Both default to the scheduled date and can be overridden when triggering, e.g. {"run_date": "2026-06-30"}.
RUN_DATE = "{{ dag_run.conf.get('run_date', ds) if dag_run and dag_run.conf else ds }}"
AS_OF = "{{ dag_run.conf.get('as_of', ds) if dag_run and dag_run.conf else ds }}"


def _metrics(context):
    from common import Metrics
    return Metrics("airflow", context["ds"])


def on_task_failure(context):
    ti = context["task_instance"]
    m = _metrics(context)
    m.count("airflow.task_failures", tags=[f"task:{ti.task_id}", f"dag:{ti.dag_id}"])
    m.event(f"finance_close failed at {ti.task_id}",
            f"Try {ti.try_number}, run {context['run_id']}. Log: {ti.log_url}", alert_type="error",
            tags=[f"task:{ti.task_id}"])
    m.client.flush()


def on_task_retry(context):
    ti = context["task_instance"]
    _metrics(context).count("airflow.task_retries", tags=[f"task:{ti.task_id}"])


def on_dag_success(context):
    m = _metrics(context)
    dr = context["dag_run"]
    # Earliest task start (or end, when `airflow dags test` leaves start_date empty).
    # dag_run.start_date can't be used: in test mode it is the logical date, months ago.
    stamps = [ti.start_date or ti.end_date for ti in dr.get_task_instances() if ti.start_date or ti.end_date]
    first = min(stamps) if stamps else dr.start_date
    secs = (datetime.now(first.tzinfo) - first).total_seconds()
    m.gauge("airflow.dag_duration_seconds", secs)
    m.count("airflow.dag_runs", tags=["status:success"])
    m.event("finance_close succeeded", f"Run {dr.run_id} finished in {secs:.0f}s", alert_type="success")
    m.client.flush()


def on_dag_failure(context):
    m = _metrics(context)
    m.count("airflow.dag_runs", tags=["status:failure"])
    m.client.flush()


OLTP_DSN = os.environ.get("OLTP_DSN", "host=localhost port=5433 dbname=fusion_oltp user=finance")


def source_ready(run_date, **_):
    """True once the operational database is reachable and holds GL activity for the run date."""
    import psycopg2
    try:
        con = psycopg2.connect(OLTP_DSN, connect_timeout=10)
    except psycopg2.OperationalError as e:
        print(f"operational database not reachable yet: {e}")
        return False
    with con, con.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM fusion.gl_je_lines WHERE last_update_date::date = %s", (run_date,))
        n = cur.fetchone()[0]
    con.close()
    print(f"{n:,} GL lines for {run_date} in the operational database")
    return n > 0


def publish(run_date, as_of, **_):
    """Copy the gold CSVs into reports/<as_of>/ with a short summary for the close team."""
    import csv
    import glob
    dest = os.path.join(ROOT, "reports", as_of)
    os.makedirs(dest, exist_ok=True)
    for d in glob.glob(os.path.join(LAKE, "gold_csv", "*")):
        part = glob.glob(os.path.join(d, "part-*.csv"))[0]
        shutil.copy(part, os.path.join(dest, os.path.basename(d) + ".csv"))
    exc = list(csv.DictReader(open(os.path.join(dest, "exceptions.csv"))))
    rec = next(csv.DictReader(open(os.path.join(dest, "bank_rec.csv"))))
    kpis = {r["kpi"]: r["value"] for r in csv.DictReader(open(os.path.join(dest, "kpis.csv")))}
    summary = {"as_of": as_of, "run_date": run_date, "exceptions": len(exc),
               "exceptions_by_type": {k: sum(1 for e in exc if e["exception_id"] == k) for k in {e["exception_id"] for e in exc}},
               "bank_rec_unexplained": float(rec["unreconciled_difference"]), "kpis": kpis}
    json.dump(summary, open(os.path.join(dest, "summary.json"), "w"), indent=2)
    print(json.dumps(summary, indent=2))


default_args = {
    "owner": "finance-data",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": on_task_failure,
    "on_retry_callback": on_task_retry,
}

with DAG(
    dag_id="finance_close",
    description="Operational DB to lake to warehouse: Oracle Fusion-style GL/AP/AR/Cash close on Spark",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * 1-5",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    on_success_callback=on_dag_success,
    on_failure_callback=on_dag_failure,
    tags=["finance", "spark", "oracle-fusion", "warehouse"],
    doc_md=__doc__,
) as dag:

    ready = PythonSensor(
        task_id="source_ready",
        python_callable=source_ready,
        op_kwargs={"run_date": RUN_DATE},
        poke_interval=300, timeout=3 * 3600, mode="reschedule", retries=0,
    )
    extract = BashOperator(task_id="extract_oltp", bash_command=f"'{RUN}' extract_oltp --run-date {RUN_DATE}")
    silver = BashOperator(task_id="build_silver", bash_command=f"'{RUN}' build_silver --run-date {RUN_DATE}")
    dq = BashOperator(task_id="data_quality_gate", bash_command=f"'{RUN}' data_quality --run-date {RUN_DATE}",
                      retries=0)  # a failed check will fail again; retrying only delays the alert
    gold = BashOperator(task_id="build_gold",
                        bash_command=f"'{RUN}' build_gold --as-of {AS_OF} --run-date {RUN_DATE}")
    pub = PythonOperator(task_id="publish_close_pack", python_callable=publish,
                         op_kwargs={"run_date": RUN_DATE, "as_of": AS_OF})
    dw = BashOperator(task_id="load_warehouse",
                      bash_command=f"'{RUN}' load_warehouse --as-of {AS_OF} --run-date {RUN_DATE}")
    report = BashOperator(task_id="build_close_report",
                          bash_command=f"'{ROOT}/.venv/bin/python' '{ROOT}/jobs/warehouse_report.py' --as-of {AS_OF}")

    oracle = BashOperator(task_id="build_oracle_reports",
                          bash_command=f"'{ROOT}/.venv/bin/python' '{ROOT}/jobs/oracle_reports.py' --as-of {AS_OF}")
    dash = BashOperator(task_id="build_dashboard",
                        bash_command=f"'{ROOT}/.venv/bin/python' '{ROOT}/jobs/analyst_dashboard.py' --as-of {AS_OF}")

    gov = BashOperator(task_id="data_governance",
                       bash_command=f"'{ROOT}/.venv/bin/python' '{ROOT}/jobs/governance.py' --as-of {AS_OF}")
    ds = BashOperator(task_id="data_science",
                      bash_command=f"'{ROOT}/.venv/bin/python' '{ROOT}/jobs/data_science.py' --as-of {AS_OF}")
    uat = BashOperator(task_id="uat_traceability", retries=0,
                       bash_command=f"'{ROOT}/.venv/bin/python' '{ROOT}/jobs/uat_traceability.py' --as-of {AS_OF} --run-date {RUN_DATE}")

    ready >> extract >> silver >> dq >> gold >> [pub, dw]
    dw >> [report, oracle, dash, gov, ds]
    [pub, report, oracle, dash, gov, ds] >> uat
