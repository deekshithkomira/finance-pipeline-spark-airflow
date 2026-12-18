"""Shared helpers: Spark session, lake paths, and Datadog metrics."""
import os
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LAKE = os.environ.get("FINANCE_LAKE", os.path.join(ROOT, "lake"))
LANDING = os.environ.get("FINANCE_LANDING", os.path.join(ROOT, "landing"))

TABLES = [
    "GL_CODE_COMBINATIONS", "GL_PERIODS", "GL_JE_HEADERS", "GL_JE_LINES",
    "POZ_SUPPLIERS", "AP_INVOICES_ALL", "AP_CHECKS_ALL", "AP_INVOICE_PAYMENTS_ALL",
    "HZ_CUST_ACCOUNTS", "RA_CUSTOMER_TRX_ALL", "AR_CASH_RECEIPTS_ALL", "AR_RECEIVABLE_APPLICATIONS_ALL",
    "CE_BANK_ACCOUNTS", "CE_STATEMENT_HEADERS", "CE_STATEMENT_LINES",
]


def path(layer, table):
    return os.path.join(LAKE, layer, table.lower())


def spark(app):
    return (SparkSession.builder
            .appName(app)
            .master(os.environ.get("SPARK_MASTER", "local[*]"))
            .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


class Metrics:
    """
    Sends pipeline metrics in DogStatsD format (UDP, port 8125), which the Datadog Agent listens for.
    With no Agent running the packets are simply dropped, so jobs never fail because monitoring is down.
    tools/statsd_listener.py stands in for the Agent locally and prints what Datadog would receive.
    """

    def __init__(self, job, run_date):
        from datadog.dogstatsd import DogStatsd
        self.client = DogStatsd(host=os.environ.get("DD_AGENT_HOST", "127.0.0.1"),
                                port=int(os.environ.get("DD_DOGSTATSD_PORT", "8125")),
                                namespace="finance_pipeline",
                                constant_tags=[f"job:{job}", f"run_date:{run_date}",
                                               f"env:{os.environ.get('DD_ENV', 'local')}"])

    def gauge(self, name, value, tags=None):
        self.client.gauge(name, float(value), tags=tags or [])

    def count(self, name, value=1, tags=None):
        self.client.increment(name, value, tags=tags or [])

    def event(self, title, text, alert_type="info", tags=None):
        self.client.event(title, text, alert_type=alert_type, tags=tags or [])

    @contextmanager
    def timed(self, name, tags=None):
        t0 = time.perf_counter()
        status = "success"
        try:
            yield
        except Exception:
            status = "failure"
            raise
        finally:
            self.client.histogram(f"{name}.duration_seconds", time.perf_counter() - t0,
                                  tags=(tags or []) + [f"status:{status}"])
            self.client.increment(f"{name}.runs", tags=(tags or []) + [f"status:{status}"])
            self.client.flush()
