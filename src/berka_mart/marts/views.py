"""The report views: one per question the dashboards answer.

Each view lives in the `reports` schema and reads only Gold (or the data quality
tables). All business calculations are done here, in SQL, so the dashboards only
display: a figure on a chart is a column of a view.

Rates and shares are stored as percentages (12.28 means 12.28%).
Views are listed in creation order: a view may read the ones before it.
"""

SNAPSHOT = "gold.fact_loan_snapshot"
# Illustrative concentration limit: share of exposure allowed in one region (percent).
REGION_LIMIT_PCT = 20

VIEWS = {
    # Q1, Q5, Q6, Q10: the portfolio at each month-end.
    "reports.portfolio_monthly": f"""
        with base as (
            select snapshot_date,
                   count(*) filter (where is_active) as active_loans,
                   sum(outstanding_balance) as exposure,
                   count(*) filter (where is_active and default_flag_derived) as defaulted_loans,
                   coalesce(sum(outstanding_balance) filter (where default_flag_derived), 0)
                       as defaulted_exposure
            from {SNAPSHOT}
            group by snapshot_date
        ), ranked as (
            select snapshot_date, outstanding_balance,
                   row_number() over (partition by snapshot_date
                                      order by outstanding_balance desc, loan_id) as position
            from {SNAPSHOT}
            where is_active
        ), top10 as (
            select snapshot_date, sum(outstanding_balance) as top10_exposure
            from ranked where position <= 10
            group by snapshot_date
        ), region as (
            select f.snapshot_date, g.region, sum(f.outstanding_balance) as exposure
            from {SNAPSHOT} f join gold.dim_geography g using (district_id)
            where f.is_active
            group by f.snapshot_date, g.region
        ), concentration as (
            select r.snapshot_date,
                   round(sum(power(100.0 * r.exposure / b.exposure, 2))) as hhi,
                   count(*) filter (where 100.0 * r.exposure / b.exposure > {REGION_LIMIT_PCT})
                       as regions_over_limit
            from region r join base b using (snapshot_date)
            where b.exposure > 0
            group by r.snapshot_date
        )
        select b.snapshot_date,
               b.active_loans,
               b.exposure,
               b.defaulted_loans,
               b.defaulted_exposure,
               round(100.0 * b.defaulted_loans / nullif(b.active_loans, 0), 2) as default_rate_pct,
               round(100.0 * b.defaulted_exposure / nullif(b.exposure, 0), 2) as npl_ratio_pct,
               round(100.0 * t.top10_exposure / nullif(b.exposure, 0), 2) as top10_share_pct,
               c.hhi,
               c.regions_over_limit,
               round(100.0 * (b.exposure / nullif(lag(b.exposure) over months, 0) - 1), 2)
                   as exposure_mom_pct,
               round(100.0 * (b.exposure / nullif(lag(b.exposure, 12) over months, 0) - 1), 2)
                   as exposure_yoy_pct,
               b.snapshot_date = max(b.snapshot_date) over () as is_latest
        from base b
        left join top10 t using (snapshot_date)
        left join concentration c using (snapshot_date)
        window months as (order by b.snapshot_date)
    """,
    # Q2, Q3, Q5: exposure, share, growth and default by segment. One row per
    # month-end, dimension (age band, amount band, duration, region) and segment.
    "reports.exposure_by_segment": f"""
        with loan_segments as (
            select f.snapshot_date, f.outstanding_balance, f.default_flag_derived,
                   s.dimension, s.segment, s.segment_order
            from {SNAPSHOT} f
            join gold.dim_loan l using (loan_id)
            left join gold.dim_geography g on g.district_id = f.district_id
            left join ref.amount_band b on b.amount_band = l.amount_band
            cross join lateral (values
                ('Age band', l.age_band,
                 case l.age_band when 'Under 30' then 1 when '30-44' then 2
                                 when '45-59' then 3 when '60+' then 4 else 5 end),
                ('Amount band', l.amount_band, b.band_order),
                ('Duration', l.duration_band, l.duration),
                ('Region', coalesce(g.region, 'Unknown'), 0)
            ) as s(dimension, segment, segment_order)
            where f.is_active
        ), totals as (
            select snapshot_date, dimension, segment,
                   min(segment_order) as segment_order,
                   count(*) as active_loans,
                   sum(outstanding_balance) as exposure,
                   count(*) filter (where default_flag_derived) as defaulted_loans,
                   coalesce(sum(outstanding_balance) filter (where default_flag_derived), 0)
                       as defaulted_exposure
            from loan_segments
            group by snapshot_date, dimension, segment
        )
        select t.snapshot_date, t.dimension, t.segment, t.segment_order,
               t.active_loans, t.exposure,
               round(100.0 * t.exposure
                     / sum(t.exposure) over (partition by t.snapshot_date, t.dimension), 2)
                   as share_pct,
               t.defaulted_loans,
               round(100.0 * t.defaulted_loans / nullif(t.active_loans, 0), 2) as default_rate_pct,
               round(100.0 * t.defaulted_exposure / nullif(t.exposure, 0), 2) as npl_ratio_pct,
               round(100.0 * (t.exposure / nullif(p.exposure, 0) - 1), 2) as exposure_yoy_pct,
               t.snapshot_date = max(t.snapshot_date) over () as is_latest
        from totals t
        left join totals p
          on p.dimension = t.dimension and p.segment = t.segment
         and date_trunc('month', p.snapshot_date)
             = date_trunc('month', t.snapshot_date) - interval '1 year'
    """,
    # Q4: exposure by remaining maturity.
    "reports.exposure_by_maturity": f"""
        with bucketed as (
            select snapshot_date, outstanding_balance,
                   case when months_remaining <= 12 then '0-12 months'
                        when months_remaining <= 36 then '13-36 months'
                        else '37+ months' end as maturity_bucket,
                   case when months_remaining <= 12 then 1
                        when months_remaining <= 36 then 2 else 3 end as bucket_order
            from {SNAPSHOT}
            where is_active
        )
        select snapshot_date, maturity_bucket, bucket_order,
               count(*) as active_loans,
               sum(outstanding_balance) as exposure,
               round(100.0 * sum(outstanding_balance)
                     / sum(sum(outstanding_balance)) over (partition by snapshot_date), 2)
                   as share_pct,
               snapshot_date = max(snapshot_date) over () as is_latest
        from bucketed
        group by snapshot_date, maturity_bucket, bucket_order
    """,
    # Q7: loans and exposure by delinquency bucket. Every bucket is listed for
    # every month, including the 1-29 bucket, which is always empty by design.
    "reports.delinquency_buckets": f"""
        with buckets(delinquency_bucket, bucket_order, stage) as (
            values ('Current', 1, 'Stage 1'), ('1-29', 2, 'Stage 1'), ('30-59', 3, 'Stage 2'),
                   ('60-89', 4, 'Stage 2'), ('90+', 5, 'Stage 3')
        ), months as (
            select distinct snapshot_date from {SNAPSHOT}
        ), counted as (
            select snapshot_date, delinquency_bucket,
                   count(*) as active_loans, sum(outstanding_balance) as exposure
            from {SNAPSHOT}
            where is_active
            group by snapshot_date, delinquency_bucket
        )
        select m.snapshot_date, b.delinquency_bucket, b.bucket_order, b.stage,
               coalesce(c.active_loans, 0) as active_loans,
               coalesce(c.exposure, 0) as exposure,
               round(100.0 * coalesce(c.exposure, 0)
                     / nullif(sum(c.exposure) over (partition by m.snapshot_date), 0), 2)
                   as share_pct,
               m.snapshot_date = max(m.snapshot_date) over () as is_latest
        from months m
        cross join buckets b
        left join counted c
          on c.snapshot_date = m.snapshot_date and c.delinquency_bucket = b.delinquency_bucket
    """,
    # Q8: how loans move between stages from one month-end to the next.
    "reports.stage_migration": f"""
        select t.snapshot_date,
               'Stage ' || p.stage as from_stage,
               case when t.is_active then 'Stage ' || t.stage else 'Repaid' end as to_stage,
               case when not t.is_active then 'Repaid'
                    when t.stage > p.stage then 'Deterioration'
                    when t.stage < p.stage then 'Cure'
                    else 'Stable' end as movement,
               count(*) as loans,
               t.snapshot_date = max(t.snapshot_date) over () as is_latest
        from {SNAPSHOT} t
        join {SNAPSHOT} p
          on p.loan_id = t.loan_id and p.months_on_book = t.months_on_book - 1
        group by t.snapshot_date, p.stage, t.stage, t.is_active
    """,
    # Q9: default by origination year, on the bank's final status.
    "reports.vintage_default": f"""
        with first_default as (
            select loan_id, min(months_on_book) as months_to_default
            from {SNAPSHOT}
            where default_flag_derived
            group by loan_id
        )
        select l.vintage_year,
               l.vintage_year::text as vintage,
               count(*) as loans,
               sum(l.amount) as original_amount,
               count(*) filter (where l.default_flag_official) as official_defaults,
               round(100.0 * count(*) filter (where l.default_flag_official) / count(*), 2)
                   as official_default_rate_pct,
               count(d.loan_id) as derived_defaults,
               round(100.0 * count(d.loan_id) / count(*), 2) as derived_default_rate_pct
        from gold.dim_loan l
        left join first_default d using (loan_id)
        group by l.vintage_year
    """,
    # Q9: share of each vintage that has reached derived default, by months on
    # book. A vintage is shown only up to the age every one of its loans has
    # reached, so that young vintages are compared at equal age.
    "reports.vintage_curve": f"""
        with first_default as (
            select loan_id, min(months_on_book) as months_to_default
            from {SNAPSHOT}
            where default_flag_derived
            group by loan_id
        ), cutoff as (
            select max(snapshot_date) as snapshot_date from {SNAPSHOT}
        ), vintages as (
            select l.vintage_year,
                   count(*) as loans,
                   (extract(year from c.snapshot_date)::int - l.vintage_year) * 12
                       as observed_months
            from gold.dim_loan l cross join cutoff c
            group by l.vintage_year, c.snapshot_date
        )
        select v.vintage_year,
               v.vintage_year::text as vintage,
               m.months_on_book,
               v.loans,
               count(d.loan_id) as cumulative_defaults,
               round(100.0 * count(d.loan_id) / v.loans, 2) as cumulative_default_rate_pct
        from vintages v
        cross join lateral generate_series(0, v.observed_months) as m(months_on_book)
        join gold.dim_loan l on l.vintage_year = v.vintage_year
        left join first_default d
          on d.loan_id = l.loan_id and d.months_to_default <= m.months_on_book
        group by v.vintage_year, m.months_on_book, v.loans
    """,
    # Q10: share of exposure per region against the limit.
    "reports.concentration_by_region": f"""
        select snapshot_date, segment as region, active_loans, exposure, share_pct,
               {REGION_LIMIT_PCT} as limit_pct,
               share_pct > {REGION_LIMIT_PCT} as over_limit,
               case when share_pct > {REGION_LIMIT_PCT} then 'Over limit' else 'Within limit' end
                   as limit_status,
               is_latest
        from reports.exposure_by_segment
        where dimension = 'Region'
    """,
    # Q10: the twenty largest exposures at the latest month-end.
    "reports.top_borrowers": f"""
        with latest as (
            select f.*, sum(f.outstanding_balance) over () as total_exposure,
                   row_number() over (order by f.outstanding_balance desc, f.loan_id) as position
            from {SNAPSHOT} f
            where f.is_active and f.snapshot_date = (select max(snapshot_date) from {SNAPSHOT})
        )
        select x.position, x.loan_id, x.client_id, g.district_name, g.region,
               l.loan_date, l.amount as original_amount, l.duration,
               x.outstanding_balance as exposure,
               round(100.0 * x.outstanding_balance / x.total_exposure, 2) as share_pct,
               l.status_label as bank_status,
               x.delinquency_bucket, 'Stage ' || x.stage as stage
        from latest x
        join gold.dim_loan l using (loan_id)
        left join gold.dim_geography g on g.district_id = x.district_id
        where x.position <= 20
    """,
    # Q12: every rule of the latest pipeline run.
    "reports.dq_results_latest": """
        select r.run_id, r.run_ts, r.gate, r.layer, r.rule_id, r.table_name, r.severity,
               r.status, r.failed_count, r.total_count, r.description, r.details,
               case when r.status = 'pass' then 'Passed'
                    when r.severity = 'error' then 'Failed (blocking)'
                    else 'Failed (warning)' end as outcome
        from dq.dq_results r
        where r.run_id = (select run_id from dq.dq_results order by run_ts desc limit 1)
    """,
    # Q12: pass rate per run and layer, to follow quality over time.
    "reports.dq_run_summary": """
        select run_id, layer, min(run_ts) as run_ts,
               count(*) as rules_checked,
               count(*) filter (where status = 'pass') as passed,
               count(*) filter (where status = 'fail') as failed,
               count(*) filter (where status = 'fail' and severity = 'error') as blocking_failures,
               round(100.0 * count(*) filter (where status = 'pass') / count(*), 2) as pass_rate_pct
        from dq.dq_results
        group by run_id, layer
    """,
    # Q12: headline quality figures of the latest run (always one row).
    "reports.dq_overview": """
        select max(run_id) as run_id, max(run_ts) as run_ts,
               count(*) as rules_checked,
               count(*) filter (where status = 'pass') as passed,
               count(*) filter (where status = 'fail' and severity = 'error') as blocking_failures,
               count(*) filter (where status = 'fail' and severity = 'warn') as warnings,
               round(100.0 * count(*) filter (where status = 'pass') / nullif(count(*), 0), 2)
                   as pass_rate_pct,
               (select count(*) from silver.rejected
                where _batch_id = (select _batch_id from silver.loan limit 1)) as rejected_rows
        from reports.dq_results_latest
    """,
    # Q12: rejected rows by table and reason, for the batch Silver holds.
    "reports.dq_rejects": """
        select _batch_id, table_name, reason_code, rule_id, count(*) as rejected_rows
        from silver.rejected
        where _batch_id = (select _batch_id from silver.loan limit 1)
        group by _batch_id, table_name, reason_code, rule_id
    """,
    # Q11: the same figure counted in two layers, side by side.
    "reports.layer_reconciliation": f"""
        with batch as (
            select _batch_id from silver.loan limit 1
        ), checks(position, control, source_value, target_value) as (
            select 1, 'Loans: Silver = Gold snapshot',
                   (select count(*) from silver.loan)::numeric,
                   (select count(distinct loan_id) from {SNAPSHOT})::numeric
            union all
            select 2, 'Original loan amount: Silver = Gold snapshot',
                   (select sum(amount) from silver.loan),
                   (select sum(loan_amount) from {SNAPSHOT} where months_on_book = 0)
            union all
            select 3, 'Matched repayments (CZK): Silver = Gold transactions',
                   (select sum(amount) from silver.loan_repayment where is_matched),
                   (select sum(amount) from gold.fact_transaction where is_loan_repayment)
            union all
            select 4, 'Transactions: Silver = Gold',
                   (select count(*) from silver.trans)::numeric,
                   (select count(*) from gold.fact_transaction)::numeric
            union all
            select 5, 'Transactions: Gold = sum of account months',
                   (select count(*) from gold.fact_transaction)::numeric,
                   (select sum(transaction_count) from gold.fact_account_month)::numeric
            union all
            select 6, 'Loans: Bronze = Silver + rejected',
                   (select count(*) from bronze.loan
                    where _batch_id = (select _batch_id from batch))::numeric,
                   (select count(*) from silver.loan)::numeric
                   + (select count(*) from silver.rejected
                      where table_name = 'silver.loan'
                        and _batch_id = (select _batch_id from batch))::numeric
        )
        select position, control, source_value, target_value,
               coalesce(source_value, 0) - coalesce(target_value, 0) as difference,
               case when source_value is not distinct from target_value
                    then 'Reconciled' else 'Break' end as status
        from checks
    """,
}
