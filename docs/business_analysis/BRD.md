# Business Requirements Document: Automated Month-End Close Data Platform

*Fictional company: Utility Services Co. All data is synthetic. Systems are modeled on Oracle Fusion Cloud ERP
(General Ledger, Payables, Receivables, Cash Management).*

## 1. Business problem

The close team rebuilds the same reports by hand every month. Analysts export Fusion reports to Excel,
reconcile the AP and AR subledgers to the GL and the bank to the GL cash account by eye, and email the results.
That takes days, errors surface late (a duplicate invoice or an unposted accrual is found after the books close),
nobody owns the data definitions, and collections and treasury have no forward view.

## 2. Objectives and success measures

| Objective | Measure | Target |
|---|---|---|
| Close data ready every weekday morning | Daily run finishes before 7:00 | under 15 minutes per run |
| Problems found before the books close | Known close exceptions detected automatically | 100% of planted test cases |
| Reconciliations proven, not eyeballed | Bank rec and subledger recons unexplained difference | 0.00 |
| One trusted set of definitions | Warehouse columns with a definition, owner and steward | 100% |
| Collections starts with the riskiest dollars | Late-payment model beats the current rule of thumb (customer class) | ROC AUC above baseline |

## 3. Scope

**In scope:** GL journals and balances, supplier invoices and payments, customer invoices and receipts, bank
statements; reconciliations; close exceptions; Fusion-style financial reports; warehouse and dashboard; data
governance; late-payment risk, cash forecast and journal anomaly detection; monitoring and alerting.

**Out of scope:** writing back to Fusion, fixed assets, payroll detail, multi-currency revaluation, budgets.

## 4. Stakeholders

| Stakeholder | Interest | Role in RACI |
|---|---|---|
| Controller | Accurate, on-time close | Accountable for close data (data owner, GL) |
| AP Manager / AR Manager / Treasury Manager | Their subledger and the bank tie out | Data owners for AP, AR, Cash |
| GL Accountant, AP Specialist, Collections Analyst, Cash Accountant | Fix issues in their area | Data stewards (Responsible) |
| Finance Data Engineer | Pipeline runs and is monitored | Responsible for the platform |
| FP&A and finance analysts | Self-service analysis | Consulted; read masked data |
| Internal Audit | Evidence and anomalies | Informed; read-only access |

## 5. Current-state process

```mermaid
flowchart LR
  A[Fusion: run reports by hand] --> B[Export to Excel]
  B --> C[Reconcile AP/AR to GL by eye]
  B --> D[Tick bank statement against GL]
  C --> E[Email results to Controller]
  D --> E
  E --> F{Issue found?}
  F -- after close --> G[Reopen period / adjust next month]
```

## 6. Future-state process

```mermaid
flowchart LR
  A[(Fusion operational DB)] -->|06:00 Airflow, PySpark incremental extract| B[Data lake: bronze / silver / gold]
  B --> Q{15-check quality gate}
  Q -- fail --> X[Run stops, Datadog alert to on-call]
  Q -- pass --> R[Reconciliations + close exceptions]
  R --> W[(Star-schema warehouse)]
  W --> O[Fusion-style reports PDF/Excel]
  W --> D[Analyst dashboard]
  W --> G[Governance: catalog, DQ scorecard, issue log, MDM]
  W --> S[Data science: late-payment risk, cash forecast, anomalies]
  O & D & G & S --> U[UAT + traceability matrix]
  G -->|issues with SLA| ST[Data stewards]
```

## 7. Functional and non-functional requirements

The requirements (FR-01 to FR-14, NFR-01 and NFR-02), their user stories and acceptance tests are kept as data in
[`governance/requirements.py`](../../governance/requirements.py), so the same list drives the documentation and the
automated tests. Every pipeline run writes the **requirements traceability matrix** to
`reports/<date>/uat/` (HTML and Excel): requirement, user story, acceptance criterion, PASS/FAIL and the evidence
value from that run.

## 8. Data requirements

- **Source-to-target mapping:** every warehouse column's Fusion source column and transformation rule is in
  [`governance/metadata.py`](../../governance/metadata.py) and published each run in the data catalog and the
  "Source-to-Target Map" sheet of the governance workbook.
- **Classification:** supplier and customer names are Confidential and masked for analysts; bank account numbers are
  Restricted and never leave the operational database.
- **Retention:** bronze keeps every extract batch (audit trail); the warehouse keeps the latest published load;
  governance and model results keep history by run date.

## 9. Assumptions and constraints

- Payment terms are at least 30 days, so invoice due dates for the next 30 days are known on the forecast date.
- The local build uses PostgreSQL for the warehouse; the Redshift DDL is provided but has not been run on a cluster.
- No real Datadog account: metrics go to a local DogStatsD listener; dashboard and monitors are importable JSON.

## 10. Risks

| Risk | Mitigation |
|---|---|
| Source schema changes break reports silently | Catalog check fails the run on any undocumented column |
| Model scores trusted when the model is weak | Scores are published only if the model beats its baseline; Datadog alert otherwise |
| Analysts see counterparty names they don't need | Masked `dw_analyst` schema; `analyst_ro` role cannot read `dw` |
| Duplicate suppliers cause duplicate payments | MDM matching each run, with a steward queue and golden-record proposal |
