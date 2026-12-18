"""
End-to-end tests for the Spark + Airflow pipeline.

  test_dag_loads              the DAG imports cleanly and its tasks are wired in the expected order
  test_full_run_finds_planted generate data, run all four Spark jobs, and check the gold exceptions
                              equal the planted issues exactly, with the bank rec tied to zero
  test_dq_gate_blocks_bad_data corrupt one journal line and confirm the data quality gate fails the run
  test_mid_month_bank_rec_ties the bank rec ties on a date that isn't a month-end
  test_incremental_extract_to_warehouse  load the operational database, extract in two incremental runs,
                              load the warehouse, and check every source row arrives exactly once and the
                              warehouse's exceptions equal the planted issues

Run with:  JAVA_HOME=/opt/homebrew/opt/openjdk@17 .venv/bin/python -m pytest -q
"""
import csv
import glob
import json
import os
import subprocess
import sys
from collections import Counter

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUN = os.path.join(ROOT, "bin", "run_job.sh")
DATE = "2026-06-30"


def env_for(tmp):
    e = dict(os.environ, FINANCE_LAKE=str(tmp / "lake"), FINANCE_LANDING=str(tmp / "landing"),
             SPARK_SHUFFLE_PARTITIONS="4", SPARK_DRIVER_MEMORY="2g")
    e.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")
    return e


def job(env, *args, check=True):
    return subprocess.run([RUN, *args], env=env, cwd=ROOT, check=check, capture_output=True, text=True)


def generate(tmp, seed):
    subprocess.run([sys.executable, "generator/generate_data.py", "--out", str(tmp / "landing" / DATE),
                    "--scale", "2", "--seed", str(seed)], cwd=ROOT, check=True, capture_output=True)
    return json.load(open(tmp / "landing" / DATE / "planted_issues.json"))


def test_dag_loads():
    os.environ.setdefault("AIRFLOW_HOME", os.path.join(ROOT, "airflow_home"))
    from airflow.models import DagBag
    bag = DagBag(dag_folder=os.path.join(ROOT, "dags"), include_examples=False)
    assert not bag.import_errors
    dag = bag.get_dag("finance_close")
    up = {t.task_id: sorted(t.upstream_task_ids) for t in dag.tasks}
    assert up == {
        "source_ready": [], "extract_oltp": ["source_ready"], "build_silver": ["extract_oltp"],
        "data_quality_gate": ["build_silver"], "build_gold": ["data_quality_gate"],
        "publish_close_pack": ["build_gold"], "load_warehouse": ["build_gold"],
        "build_close_report": ["load_warehouse"], "build_oracle_reports": ["load_warehouse"],
        "build_dashboard": ["load_warehouse"], "data_governance": ["load_warehouse"], "data_science": ["load_warehouse"],
        "uat_traceability": sorted(["publish_close_pack", "build_close_report", "build_oracle_reports", "build_dashboard",
                                    "data_governance", "data_science"])}


@pytest.mark.parametrize("seed", [11, 2026])
def test_full_run_finds_planted(tmp_path, seed):
    planted = generate(tmp_path, seed)
    env = env_for(tmp_path)
    for args in (["ingest_bronze", "--run-date", DATE], ["build_silver", "--run-date", DATE],
                 ["data_quality", "--run-date", DATE], ["build_gold", "--as-of", DATE, "--run-date", DATE]):
        job(env, *args)
    rows = list(csv.DictReader(open(glob.glob(str(tmp_path / "lake/gold_csv/exceptions/part-*.csv"))[0])))
    expected = Counter()
    for p in planted:
        expected[p["id"]] += len(p["invoice_ids"]) if p["id"] == "AP_NOT_TRANSFERRED_TO_GL" else 1
    assert Counter(r["exception_id"] for r in rows) == expected
    rec = next(csv.DictReader(open(glob.glob(str(tmp_path / "lake/gold_csv/bank_rec/part-*.csv"))[0])))
    assert float(rec["unreconciled_difference"]) == 0.0


def test_dq_gate_blocks_bad_data(tmp_path):
    generate(tmp_path, 5)
    path = tmp_path / "landing" / DATE / "GL_JE_LINES.csv"
    lines = path.read_text().splitlines()
    cols = lines[0].split(",")
    row = lines[1].split(",")
    row[cols.index("CODE_COMBINATION_ID")] = "99999999"   # account combination that does not exist
    lines[1] = ",".join(row)
    path.write_text("\n".join(lines) + "\n")
    env = env_for(tmp_path)
    job(env, "ingest_bronze", "--run-date", DATE)
    job(env, "build_silver", "--run-date", DATE)
    r = job(env, "data_quality", "--run-date", DATE, check=False)
    assert r.returncode != 0
    assert "gl_lines_valid_account" in r.stdout + r.stderr


def test_mid_month_bank_rec_ties(tmp_path):
    """Bank rec must tie on any date, not only month-ends (regression test)."""
    generate(tmp_path, 3)
    env = env_for(tmp_path)
    for args in (["ingest_bronze", "--run-date", DATE], ["build_silver", "--run-date", DATE],
                 ["build_gold", "--as-of", "2026-05-29", "--run-date", DATE]):
        job(env, *args)
    rec = next(csv.DictReader(open(glob.glob(str(tmp_path / "lake/gold_csv/bank_rec/part-*.csv"))[0])))
    assert float(rec["unreconciled_difference"]) == 0.0


# ---------- operational database -> lake -> warehouse (needs the local PostgreSQL on port 5433) ----------
PG = dict(host="localhost", port=5433, user="finance")


def _pg_up():
    try:
        import psycopg2
        psycopg2.connect(dbname="postgres", connect_timeout=3, **PG).close()
        return True
    except Exception:
        return False


@pytest.mark.skipif(not _pg_up(), reason="local PostgreSQL on port 5433 is not running")
def test_incremental_extract_to_warehouse(tmp_path):
    import psycopg2
    admin = psycopg2.connect(dbname="postgres", **PG)
    admin.autocommit = True
    with admin.cursor() as cur:
        for db in ("fusion_oltp_test", "finance_dw_test"):
            cur.execute(f"DROP DATABASE IF EXISTS {db}")
            cur.execute(f"CREATE DATABASE {db}")
    admin.close()

    planted = generate(tmp_path, 21)
    env = env_for(tmp_path)
    env.update(OLTP_DSN="host=localhost port=5433 dbname=fusion_oltp_test user=finance",
               OLTP_JDBC_URL="jdbc:postgresql://localhost:5433/fusion_oltp_test",
               DW_JDBC_URL="jdbc:postgresql://localhost:5433/finance_dw_test")
    subprocess.run([sys.executable, "oltp/load_oltp.py", "--csv", str(tmp_path / "landing" / DATE)],
                   env=env, cwd=ROOT, check=True, capture_output=True)

    # two incremental extracts: everything through May 31, then only June
    job(env, "extract_oltp", "--run-date", "2026-05-31")
    job(env, "extract_oltp", "--run-date", DATE)
    for args in (["build_silver", "--run-date", DATE], ["data_quality", "--run-date", DATE],
                 ["build_gold", "--as-of", DATE, "--run-date", DATE],
                 ["load_warehouse", "--as-of", DATE, "--run-date", DATE]):
        job(env, *args)

    oltp = psycopg2.connect(dbname="fusion_oltp_test", **PG)
    dw = psycopg2.connect(dbname="finance_dw_test", **PG)
    with oltp.cursor() as o, dw.cursor() as w:
        o.execute("SELECT COUNT(*) FROM fusion.gl_je_lines")
        w.execute("SELECT COUNT(*), COUNT(DISTINCT (je_header_id, line_num)) FROM dw.fact_gl_journal_line")
        total, distinct = w.fetchone()
        assert total == distinct == o.fetchone()[0]          # every source row, once
        w.execute("SELECT exception_id, COUNT(*) FROM dw.rpt_exceptions GROUP BY 1")
        expected = Counter()
        for p in planted:
            expected[p["id"]] += len(p["invoice_ids"]) if p["id"] == "AP_NOT_TRANSFERRED_TO_GL" else 1
        assert dict(w.fetchall()) == dict(expected)
        w.execute("SELECT unreconciled_difference FROM dw.rpt_bank_rec")
        assert float(w.fetchone()[0]) == 0.0
    oltp.close()

    # Oracle-style reports and the analyst dashboard read the warehouse; both exit non-zero if a control check fails
    env.update(DW_DSN="host=localhost port=5433 dbname=finance_dw_test user=finance", REPORTS_DIR=str(tmp_path / "reports"))
    for script in ("oracle_reports.py", "analyst_dashboard.py"):
        subprocess.run([sys.executable, f"jobs/{script}", "--as-of", DATE], env=env, cwd=ROOT, check=True,
                       capture_output=True)
    pdfs = sorted(p.name.split("_")[0] for p in (tmp_path / "reports" / DATE / "oracle").glob("*.pdf"))
    assert pdfs == ["AP-AGE", "AR-AGE", "CE-REC", "GL-IS", "GL-JE", "GL-TB"]
    assert list((tmp_path / "reports" / DATE / "oracle").glob("*.xlsx"))
    assert "Close exceptions" in (tmp_path / "reports" / DATE / "finance_dashboard.html").read_text()
    dw.close()

    # governance, data science, then every acceptance test against this run's outputs
    for args in (["governance.py", "--as-of", DATE], ["data_science.py", "--as-of", DATE],
                 ["uat_traceability.py", "--as-of", DATE, "--run-date", DATE]):
        r = subprocess.run([sys.executable, f"jobs/{args[0]}", *args[1:]], env=env, cwd=ROOT, capture_output=True, text=True)
        assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]
    uat = json.loads((tmp_path / "reports" / DATE / "uat" / "uat_results.json").read_text())
    assert [t["test"] for t in uat if t["result"] != "PASS"] == []
    gov = json.loads((tmp_path / "reports" / DATE / "governance" / "governance_summary.json").read_text())
    assert gov["undocumented_columns"] == [] and gov["supplier_duplicate_groups"] == 3 and gov["customer_duplicate_groups"] == 2
