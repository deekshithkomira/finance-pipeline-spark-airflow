#!/usr/bin/env bash
# Run one Spark job: bin/run_job.sh <job_name> [args...]
# Used by the Airflow DAG and for running a step by hand.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
JOB="$1"; shift
export JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk@17}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-$ROOT/.venv/bin/python}"
export PYTHONPATH="$ROOT/jobs${PYTHONPATH:+:$PYTHONPATH}"
cd "$ROOT"
exec "$ROOT/.venv/bin/spark-submit" \
  --master "${SPARK_MASTER:-local[*]}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-4g}" \
  --packages "${SPARK_PACKAGES:-org.postgresql:postgresql:42.7.4}" \
  --conf spark.ui.showConsoleProgress=false \
  --conf "spark.driver.extraJavaOptions=-Dlog4j2.level=WARN -Duser.timezone=UTC" \
  --conf "spark.executor.extraJavaOptions=-Duser.timezone=UTC" \
  "jobs/${JOB}.py" "$@"
