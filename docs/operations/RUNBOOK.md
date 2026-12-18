# Support Runbook: finance_close pipeline

What to do when a Datadog alert fires, or a finance user reports a problem. Each alert names its metric; find it
below. Severity follows the governance policy: **P1** stops the close, **P2** degrades a report, **P3** is a
data-quality follow-up.

## Daily checks (5 minutes, before 8:00)

1. Airflow: today's `finance_close` run is green (all 13 tasks).
2. `reports/<date>/uat/uat_traceability.html`: 16 of 16 acceptance tests passed.
3. `reports/<date>/governance/dq_scorecard.html`: score at or above 95; any new issue has an owner.
4. Datadog dashboard "Finance close pipeline": no monitor in alert.

## Alerts

| Alert (metric) | Sev | Likely cause | What to do |
|---|---|---|---|
| DAG run failed (`airflow.dag_runs{status:failure}`) | P1 | A task failed | Open the failed task's log in Airflow. Fix the cause and clear the task; downstream tasks rerun on their own. Every task can be rerun safely. |
| No successful run in 26h (`airflow.dag_runs{status:success}`) | P1 | Scheduler down, or the run is stuck | Check that the scheduler is up and that `source_ready` is not stuck waiting for the source. |
| Data quality gate failed (`dq.checks_failed`) | P1 | Bad source data, such as an unbalanced journal or an orphan line | Look up `lake/dq/run_date=<date>` for the failing check. Ask the steward to fix it in Fusion, then rerun from `extract_oltp`. **Never** edit the warehouse to make it pass. |
| Bank rec unexplained (`gold.bank_rec_unexplained`) | P1 | A new kind of reconciling item | Look up `bank_rec.csv` and `cash_match.csv`. Classify the item with the Cash Accountant. |
| Rows quarantined (`silver.quarantined_rows`) | P2 | Rows failed type or key rules | Look up `lake/quarantine/<table>` for the `_reject_reason`, then raise it with the owning steward. |
| Warehouse load mismatch (`warehouse.load_mismatches`) | P1 | A partial load | The publish is atomic, so the old data is still live. Rerun `load_warehouse`. |
| Watermark lag over 48h (`extract.oldest_watermark_lag_hours`) | P2 | A source table stopped changing | Confirm with Finance Systems whether the table really had no activity. |
| Run over 30 min (`airflow.dag_duration_seconds`) | P3 | Volume growth | Compare task durations in Datadog. Tune Spark partitions or the driver memory. |
| Oracle report control check failed (`oracle_reports.failed_checks`) | P1 | A report does not tie, such as a TB that is out of balance | Open the report PDF and read its control check footer. It names the check and the difference. |
| DQ score below 95 (`governance.dq_score`) | P2 | One or more rules failing | Look up `issue_log.csv` for the issue, its owner and its due date. Chase overdue High issues the same day. |
| UAT test failed (`uat.tests_failed`) | P1 | A requirement is not met | Look up `Requirements_Traceability_Matrix.xlsx` for the failing test and its evidence. |
| Late-payment model below baseline (`ds.late_payment_auc_lift`) | P3 | Data drift or a change in behaviour | Scores were not published, so collections falls back to the aging report. Retrain and review the features. |

## Common user requests

| Request | Answer |
|---|---|
| "The TB doesn't match Fusion" | Check that the as-of date and the period are the same. Then look for unposted journals (exception GL_UNPOSTED_JOURNAL); the warehouse TB shows posted journals only, as Fusion's does. |
| "A supplier is missing" | Look it up in `dim_supplier`. If it is new since the last run, it arrives in the next run. If it is inactive, it shows only in exceptions. |
| "I need supplier names in my analysis" | Analysts get masked names (`dw_analyst`). Raise an access request to the data owner (AP Manager); access to `dw` needs their approval. |
| "Add a column to a report" | Make the change request with the definition. The column must be added to `governance/metadata.py` in the same change, or the governance task fails. |
| "Rerun yesterday" | `airflow dags test finance_close <date>`. Extracts are incremental and idempotent, so a rerun does not duplicate rows. |

## Escalation

On-call finance data engineer → Finance Systems Lead (source issues) → Controller (anything that delays the close).
