# Design decisions

This document records the decisions the pipeline is built on and the reason for each.
The evidence for every number quoted here is in
[`profiling/profiling_report.md`](../profiling/profiling_report.md).

## 1. Decisions

### D1. How a loan repayment is recognised

**Decision.** A transaction is a loan repayment when it is on the loan's account, has
`k_symbol = UVER` (loan payment), is dated on or after the loan date, and its amount is
within 1 CZK of `loan.payments`.

**Why.**

- The source has no repayment table, so repayments must be found in the transactions.
- Only 54% of payments equal `loan.payments` to the cent. The rest differ by 0.20 to
  0.50 CZK, because the transaction carries the standing-order amount, which is rounded
  differently. An exact match would miss half the payments.
- With a 1 CZK tolerance, 13,579 of 13,580 payments match. The remaining one is 8 CZK off.
- The loan date itself is included because 22 loans were granted on a 12th and paid
  their first installment the same day.

### D2. Delinquency is derived from matched repayments

**Decision.** Days past due, stage and the derived default flag are computed by comparing
the installments due with the repayments actually matched.

**Why.** The source gives only one final status per loan, with no payment history. All
682 loans have matched repayments (100%), so the comparison is reliable for every loan.

### D3. When an installment is due

**Decision.** The first installment is due on the first 12th of a month on or after the
loan date, then on every following 12th, up to `duration` installments.

**Why.**

- Every one of the 13,580 loan payments is dated the 12th.
- Loans granted up to the 12th pay their first installment in the origination month
  (279 loans); the others pay it the following month.
- A simpler rule, "first installment in the month after origination", would make 150
  running loans look one installment ahead, which would hide a first missed payment.

### D4. Reporting cut-off

**Decision.** The last reporting month is December 1998. Account-flow tables flag
December 1998 as missing statement fees.

**Why.**

- Transactions run to 1998-12-31, with interest postings and all 440 loan payments of
  the month, so the loan figures for December are complete.
- There are no statement-fee postings (`SLUZBY`) in December, against about 4,370 in
  every other month. Stopping at November would discard a month of valid loan history
  for a gap that only affects account fees.

### D5. Definition of derived default

**Decision.** A loan is in derived default when it has 3 or more installments in arrears
(90 days past due or more).

**Why.** Ninety days past due is the standard convention for default in credit risk
reporting. It is stricter than the bank's own status; section 2 quantifies the gap.

### D6. Borrower geography

**Decision.** The borrower's region is the district of the account owner, not the
district of the account.

**Why.** Regional concentration should reflect where the borrower lives. The account
district is the branch, and it differs from the owner's district for 60 of 682 loans (9%).
The account district is kept as a branch attribute.

### D7. Loan amount is the total amount repayable

**Decision.** Balances are described as "contractual amount outstanding", not principal.

**Why.** `amount = duration x payments` holds exactly for all 682 loans, so the amount
already includes interest and the source has no principal and interest split.

### D8. Technical stack

**Decision.** PostgreSQL for storage, PySpark for transformations, Great Expectations for
data quality, Airflow for orchestration, Superset for reporting.

**Why.** These are the tools chosen for the project. Spark runs in local mode because the
data is small (about one million transactions) and a cluster would add nothing.

### D9. A rounding remainder is not a balance

**Decision.** A loan is paid off when what remains (`amount - actual paid`) is at most
1 CZK per installment of its duration. Its outstanding balance is then zero.

**Why.** Installments are often paid 0.20 to 0.50 CZK short (see D1). A loan that has
paid every installment therefore ends with a few CZK unpaid. Without this rule, 43 fully
repaid loans would stay "active" for years with an exposure of a few koruna, which
would inflate the number of active loans.

### D10. Account balances are computed from the movements

**Decision.** In the monthly account table, opening and closing balances are the running
sum of the transactions. The balance recorded by the bank is kept next to them as
`source_closing_balance`.

**Why.**

- Several transactions can share a day and `trans_id` does not give their order, so "the
  last recorded balance of the month" cannot be read directly. The recorded balance
  closest to the computed one is taken as the day's closing balance.
- The bank's balance differs from the sum of the movements by small rounding amounts
  (at most 2.80 CZK per account). Computing the balance keeps the identity
  "opening + inflow - outflow = closing" exact; keeping the bank's figure makes the
  difference visible.

## 2. Derived default versus the bank's status

The bank's final status marks 76 loans as bad (B: finished, not paid; D: running, client
in debt). At the cut-off, under D1 and D3:

- every one of the 76 has at least one installment in arrears;
- 48 of them (20 B, 28 D) have 3 or more and are in derived default;
- 3 loans the bank considers good (2 A, 1 C) have 3 or more.

The derived flag therefore agrees with the official status for 651 of 682 loans (95.5%).
The gap is a difference of definition, not an error: the bank flags a loan from the
first missed payment, while the derived flag follows the 90-days-past-due convention.
As a consequence, the point-in-time default rate in the report is lower than the 11%
share of officially bad loans. Both figures are shown and labelled.

Rule DQ-G06 (agreement at the final snapshot) uses a threshold of 95% and stays at
warn level.

## 3. Definitions as implemented

| Term                    | Definition                                                                                                                                                                                                                             |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Reporting date          | Month-end. Snapshots run from the first origination month to December 1998.                                                                                                                                                            |
| Expected paid           | Number of installments due at the reporting date (D3), capped at `duration`, times `payments`.                                                                                                                                     |
| Actual paid             | Sum of matched repayments (D1) up to the reporting date.                                                                                                                                                                               |
| Outstanding balance     | `max(amount - actual paid, 0)`.                                                                                                                                                                                                      |
| Snapshot range          | From the origination month-end to the month-end at which outstanding reaches zero (included), or the cut-off. Loans unpaid after maturity keep rows until the cut-off.                                                                 |
| Active loan             | Originated on or before the reporting date, with outstanding balance above zero.                                                                                                                                                       |
| Exposure                | Contractual amount outstanding of active loans at the reporting date.                                                                                                                                                                  |
| Arrears                 | `max(expected paid - actual paid, 0)`.                                                                                                                                                                                               |
| Installments in arrears | `ceiling(arrears / payments)`, after the 1 CZK tolerance per installment.                                                                                                                                                            |
| Days past due (derived) | `30 x installments in arrears`. An approximation in 30-day steps.                                                                                                                                                                    |
| Delinquency buckets     | Current (0), 1-29, 30-59, 60-89, 90+. The 1-29 bucket is always empty because of the 30-day steps; it is kept for format.                                                                                                              |
| Stage (simplified)      | Stage 1: below 30 days past due. Stage 2: 30 to 89. Stage 3: 90 or more. Loans can move back with no probation period.                                                                                                                 |
| Default (derived)       | 90 or more days past due at the reporting date (D5). Used for point-in-time KPIs.                                                                                                                                                      |
| Default (official)      | Final `loan.status` in B or D. Used for vintage analysis and for the DQ-G06 control only.                                                                                                                                            |
| Default rate            | Point-in-time: loans in derived default / active loans. Vintage: loans with official default / loans in the cohort.                                                                                                                    |
| NPL ratio               | Exposure of loans in derived default / total exposure.                                                                                                                                                                                 |
| Borrower                | Owner of the loan's account (D6). One loan per account and one account per owner, so borrower = loan.                                                                                                                                  |
| Segments                | Fixed at origination. Age band: under 30, 30-44, 45-59, 60+. Amount band: quartiles of `loan.amount` with bounds 66,696 / 116,832 / 210,744 CZK. Duration: 12, 24, 36, 48, 60 months. Region: the 8 regions of the owner's district. |
| Concentration           | Top-10 borrower share of exposure; HHI = sum over the 8 regions of squared exposure shares x 10,000 (floor 1,250); illustrative limit of 20% per region.                                                                               |
| Vintage                 | Origination year. The 1997 and 1998 cohorts are right-censored.                                                                                                                                                                        |

## 4. Open items

- **Running-balance control (DQ-G04).** The check is done per account and day, which
  does not depend on the order of transactions within a day: previous day's closing
  balance plus the day's movements must equal the day's closing balance, within 0.10 CZK
  per transaction. About 50 of 814,768 account-days fail; the rule stays at warn level.
- **One extra payment (DQ-G13).** 10 loans granted on the 11th or 12th made one payment
  more than their number of installments. The extra payment falls after the payoff month
  and is not counted in the snapshot.
- **Paid loans with a balance (DQ-G10).** 2 loans the bank marks as finished and paid (A)
  have unpaid installments in the transactions. They keep a balance until the cut-off.
- **Young borrowers.** 30 borrowers were under 18 at the loan date (youngest 13). They
  fall in the "under 30" age band; rule DQ-S08 reports them at warn level.

## 5. Limits

- 682 loans only: rates by segment are noisy, so counts are shown next to rates.
- No days past due, schedule or status history in the source: delinquency is derived.
- Retail loans only; no sector or obligor-group concentration.
- District attributes are 1995 and 1996 figures, used as static descriptors.
- This is regulatory-style reporting, not a Basel capital or IFRS 9 calculation.
