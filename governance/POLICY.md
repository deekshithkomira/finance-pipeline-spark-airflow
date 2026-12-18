# Finance Data Governance Policy

*Applies to the finance_dw warehouse and the data lake that feeds it. Fictional company, synthetic data.*

## Roles

| Role | Responsibility |
|---|---|
| **Data owner** (Controller, AP Manager, AR / Credit Manager, Treasury Manager, Finance Systems Lead) | Accountable for a domain's data: approves definitions, access and quality targets |
| **Data steward** (GL Accountant, AP Specialist, Collections Analyst, Cash Accountant, Finance Data Analyst) | Keeps definitions current, works the issue log for the domain, confirms MDM golden records |
| **Data custodian** (Finance Data Engineer) | Runs the platform: pipelines, access controls, monitoring, backups |
| **Data consumer** (FP&A, analysts, audit) | Uses data within its classification; reports suspected quality problems |

Owner and steward per table are in [`metadata.py`](metadata.py) (`OWNERS`, each table's `domain`).

## Classification

| Level | Examples | Who can read |
|---|---|---|
| Public | Published financial statements | Anyone |
| Internal | Journals, balances, invoice amounts, aging | Finance employees (`dw`) and analysts (`dw_analyst`) |
| Confidential | Supplier and customer names, exception references | Finance employees (`dw`); masked in `dw_analyst` |
| Restricted | Bank account numbers, personal data | Operational system only; never extracted to the warehouse |

Every column's level is recorded in the catalog. `jobs/governance.py` rebuilds the masked `dw_analyst` views from
it on every run, and the `analyst_ro` role can read only `dw_analyst`.

## Data quality

Six dimensions, each with rules in `metadata.DQ_RULES`:

| Dimension | Question it answers | Example rule |
|---|---|---|
| Completeness | Is required data present? | Every journal line has an account, date and period |
| Uniqueness | Is each thing recorded once? | No supplier has the same invoice number twice |
| Validity | Is the value allowed? | Journal status is P or U |
| Accuracy | Does it agree with the truth? | Every posted journal balances; the bank rec ties |
| Consistency | Does it agree across tables? | Every invoice's supplier exists in dim_supplier |
| Timeliness | Is it current and in period? | No journal dated after the as-of date |

Score per rule = 100 x (1 - failing rows / rows checked). Target overall score: **95**. A Datadog monitor alerts
below 95 (warning below 97).

## Issue management

- A failing rule opens an issue automatically, assigned to the table's steward, with severity by dimension
  (Accuracy and Uniqueness: High; others: Medium).
- SLA to resolve: **High 2 days, Medium 5 days, Low 10 days**.
- The issue stays open while the rule keeps failing and closes itself on the first run where it passes.
- Root causes are fixed at the source (Fusion), never patched in the warehouse.

## Master data

Supplier and customer names are normalized (case, punctuation, legal suffixes) and compared on every run. Each
match group gets a proposed golden record (the version with the most activity). The steward confirms the merge in
Fusion and end-dates the duplicate; until then the AP duplicate-invoice and duplicate-supplier rules stay open.

## Change control

Any new or changed warehouse column must be added to the catalog in the same change. The governance task fails the
run on undocumented schema drift, so an unreviewed change never reaches a report.
