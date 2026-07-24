
# Regulatory Reporting Data Mart — Microsoft Fabric

A risk/finance data mart on Microsoft Fabric built from real Czech bank data (Berka),
following a medallion architecture (bronze/silver/gold) with automated quality gates,
a balance reconciliation control, a dimensional star schema, and a Power BI report.

The point of the project is **not** the model or the charts — it's demonstrating
data quality, lineage, reconciliation, and auditability: the things a bank's data
team actually screens for.

## What you'll have at the end

- A Fabric Lakehouse with three schemas: `bronze`, `silver`, `gold`.
- Automated quality gate that **blocks** promotion when hard checks fail.
- A balance reconciliation that independently recomputes each account balance
  from the transaction ledger and flags breaks.
- A star schema: `fact_loan`, `fact_account_balance` + `dim_client`, `dim_account`,
  `dim_district`, `dim_date`.
- An append-only `quality_log` table = your audit trail over every run.
- A Power BI report on top of `gold`.

## Prerequisites

1. Microsoft Fabric trial: sign in at app.fabric.microsoft.com, activate the free
   60-day trial from the account manager (F64 capacity, 1 TB OneLake, no card needed
   on the personal-email path). Start it when you have a clear run — it expires in 60 days.
2. Create a **Workspace** assigned to the trial capacity.
3. Create a **Lakehouse** in that workspace.
4. Get the Berka dataset (8 CSVs) — search Kaggle for "Czech banking Berka" or use the
   original relational.fit.cvut.cz mirror. Files: account, client, disp, trans, loan,
   card, order, district. They are `;`-delimited.

## Setup

1. In the Lakehouse **Files** area, create a folder `berka_raw/` and upload the 8 CSVs.
2. Create three notebooks and paste in the cells from:
   - `01_bronze_ingest.py`
   - `02_silver_transform.py`
   - `03_gold_star_schema.py`
     Each `# --- CELL n` comment marks a separate notebook cell.
3. Attach each notebook to your Lakehouse (Explorer panel → add Lakehouse).

## Run order

1. `01_bronze_ingest` — loads raw CSVs to `bronze.*` Delta tables, untouched, with
   `_load_ts` / `_source_file` for traceability.
2. `02_silver_transform` — types and cleans into `silver.*`, then runs the quality
   gate. If a hard check fails it **raises** and stops — that's intended.
3. `03_gold_star_schema` — builds the star schema, runs the balance reconciliation,
   and writes a reporting table `gold.rpt_portfolio_by_region`.

## Power BI report (build last)

Create a report on the `gold` schema (Fabric gives Lakehouse tables a SQL endpoint,
so Power BI connects with DirectLake — no import needed).

Suggested pages:

- **Portfolio overview**: total exposure (sum of `fact_loan.amount`), loan count,
  overall default rate (avg of `is_default`), amount at risk (defaulted exposure).
- **Geographic concentration**: exposure and default rate by `region` / `district`
  — this is the "concentration risk" story. A bar chart of top districts by exposure
  plus their default rate makes the point instantly.
- **Origination trend**: exposure and default rate over time using `dim_date`
  (by year/quarter).
- **Data quality panel**: read `silver.quality_log` — show latest run's checks,
  pass/fail, and the reconciliation break count. This page is what sets the project
  apart; most portfolios have no notion of proving their own correctness.

## The star schema (relationships)

```
                dim_date
                   |
   dim_client --- fact_loan --- dim_account --- dim_district
```

`fact_account_balance` and `reconciliation_balance` join to `dim_account` on
`account_id`.

## Notes on realism / honesty

- This is a *simplified* regulatory reporting exercise. Don't claim you built actual
  Basel / IFRS 9 / Bank Al-Maghrib returns. The defensible claim is: "a risk data mart
  with the governance controls that regulatory reporting depends on — quality gates,
  balance reconciliation, lineage, and an audit trail."
- The reconciliation is the strongest single talking point: you independently
  recompute balances from the ledger rather than trusting the reported figure, and you
  log every break. That's exactly the mindset a bank's reconciliation/controls team wants.

## One-line interview pitch

"A risk data mart on Fabric where every promotion between layers passes a quality gate,
account balances are independently reconciled against the transaction ledger, and every
check is logged to an audit trail — so the reporting figures are provably correct, not
just computed."
