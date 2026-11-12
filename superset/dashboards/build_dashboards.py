"""Create (or update) the Superset dashboards from code.

Run inside the Superset container (see `make dashboards`):

    python /app/dashboards/build_dashboards.py          # build and import
    python /app/dashboards/build_dashboards.py --check  # only test the chart queries

The dashboards are described below as plain Python data: datasets (one per report
view), charts and page layouts. The script turns that description into the file
bundle Superset uses for its own export/import, then imports it with the
standard `superset import-dashboards` command. Running it again updates the
existing dashboards in place.

No calculation happens here: every chart only reads columns of a `reports` view.
"""

import json
import os
import subprocess
import sys
import tempfile
import uuid
import zipfile
from pathlib import Path

import yaml
from sqlalchemy import create_engine, inspect, text

DATABASE_NAME = "Berka warehouse"
SCHEMA = "reports"
# Fixed namespace: the same name always gives the same id, so a re-import
# updates a chart instead of creating a copy.
NAMESPACE = uuid.UUID("6f1c2a54-3c57-4b0e-9d0a-5a1b2c3d4e5f")


def uid(kind: str, name: str) -> str:
    return str(uuid.uuid5(NAMESPACE, f"{kind}:{name}"))


# --- Small helpers to describe charts ----------------------------------------


def metric(expression: str, label: str) -> dict:
    return {
        "expressionType": "SQL",
        "sqlExpression": expression,
        "label": label,
        "hasCustomLabel": True,
        "optionName": "metric_" + uuid.uuid5(NAMESPACE, expression + label).hex[:12],
    }


def where(expression: str) -> dict:
    return {
        "expressionType": "SQL",
        "clause": "WHERE",
        "sqlExpression": expression,
        "filterOptionName": "filter_" + uuid.uuid5(NAMESPACE, expression).hex[:12],
    }


LATEST = where("is_latest")
MONEY = ",.0f"
PERCENT = ",.2f"


def kpi(dataset: str, expression: str, label: str, note: str, number_format: str = MONEY) -> dict:
    """One big number, read at the latest month-end."""
    filters = [LATEST] if dataset != "dq_overview" else []
    return {
        "dataset": dataset,
        "viz_type": "big_number_total",
        "params": {
            "metric": metric(expression, label),
            "adhoc_filters": filters,
            "subheader": note,
            "y_axis_format": number_format,
            "header_font_size": 0.4,
            "subheader_font_size": 0.15,
        },
    }


def trend(dataset: str, metrics: list, series: str | None = None, **options) -> dict:
    """A line, area or bar chart over the month-ends."""
    viz = options.pop("viz", "echarts_timeseries_line")
    filters = options.pop("filters", [])
    return {
        "dataset": dataset,
        "viz_type": viz,
        "params": {
            "x_axis": "snapshot_date",
            "time_grain_sqla": "P1M",
            "metrics": metrics,
            "groupby": [series] if series else [],
            "adhoc_filters": filters,
            "row_limit": 10000,
            "show_legend": True,
            "rich_tooltip": True,
            "x_axis_time_format": "%b %Y",
            "y_axis_format": options.pop("number_format", "SMART_NUMBER"),
            "truncateYAxis": False,
            **options,
        },
    }


def bars(dataset: str, category: str, metrics: list, filters: list, **options) -> dict:
    """A bar chart with one bar (or stack) per category."""
    return {
        "dataset": dataset,
        "viz_type": "echarts_timeseries_bar",
        "params": {
            "x_axis": category,
            "metrics": metrics,
            "groupby": options.pop("series", []),
            "adhoc_filters": filters,
            "row_limit": 1000,
            "show_legend": options.pop("show_legend", False),
            "show_value": True,
            "rich_tooltip": True,
            "orientation": "vertical",
            "y_axis_format": options.pop("number_format", "SMART_NUMBER"),
            **options,
        },
    }


def table(
    dataset: str, columns: list, filters: list, order: list, formats: dict | None = None
) -> dict:
    """A plain table of view rows. `order` is a list of (column, ascending)."""
    return {
        "dataset": dataset,
        "viz_type": "table",
        "params": {
            "query_mode": "raw",
            "all_columns": columns,
            "adhoc_filters": filters,
            "order_by_cols": [json.dumps([column, ascending]) for column, ascending in order],
            "row_limit": 1000,
            "page_length": 25,
            "include_search": False,
            "show_cell_bars": False,
            "table_timestamp_format": "%Y-%m-%d",
            "column_config": {
                column: {"d3NumberFormat": number_format}
                for column, number_format in (formats or {}).items()
            },
        },
    }


def pivot(dataset: str, rows: str, columns: str, value: dict, aggregate: str, fmt: str) -> dict:
    return {
        "dataset": dataset,
        "viz_type": "pivot_table_v2",
        "params": {
            "groupbyRows": [rows],
            "groupbyColumns": [columns],
            "metrics": [value],
            "metricsLayout": "COLUMNS",
            "aggregateFunction": aggregate,
            "valueFormat": fmt,
            "rowTotals": True,
            "colTotals": False,
            "adhoc_filters": [],
            "row_limit": 1000,
            "order_desc": False,
            "rowOrder": "key_a_to_z",
            "colOrder": "key_a_to_z",
        },
    }


def pie(dataset: str, category: str, value: dict, filters: list) -> dict:
    return {
        "dataset": dataset,
        "viz_type": "pie",
        "params": {
            "groupby": [category],
            "metric": value,
            "adhoc_filters": filters,
            "row_limit": 20,
            "show_labels": True,
            "show_legend": True,
            "label_type": "key_percent",
            "number_format": "SMART_NUMBER",
            "donut": True,
            "innerRadius": 40,
            "outerRadius": 70,
        },
    }


def segment_bar(dimension: str) -> dict:
    return bars(
        "exposure_by_segment",
        "segment",
        [metric("SUM(exposure)", "Exposure (CZK)")],
        [LATEST, where(f"dimension = '{dimension}'")],
    )


# --- Charts -------------------------------------------------------------------

EXPOSURE = metric("SUM(exposure)", "Exposure (CZK)")

CHARTS = {
    # Portfolio headline figures
    "Total exposure": kpi(
        "portfolio_monthly", "MAX(exposure)", "Exposure", "CZK outstanding at the latest month-end"
    ),
    "Active loans": kpi(
        "portfolio_monthly", "MAX(active_loans)", "Active loans", "loans with a balance to repay"
    ),
    "NPL ratio": kpi(
        "portfolio_monthly",
        "MAX(npl_ratio_pct)",
        "NPL ratio",
        "% of exposure on loans 90+ days past due",
        PERCENT,
    ),
    "Default rate": kpi(
        "portfolio_monthly",
        "MAX(default_rate_pct)",
        "Default rate",
        "% of active loans 90+ days past due",
        PERCENT,
    ),
    "Top-10 share": kpi(
        "portfolio_monthly",
        "MAX(top10_share_pct)",
        "Top-10 share",
        "% of exposure on the 10 largest loans",
        PERCENT,
    ),
    "Exposure by month-end": trend(
        "portfolio_monthly", [EXPOSURE], viz="echarts_area", number_format=MONEY, opacity=0.3
    ),
    "Active loans by month-end": trend(
        "portfolio_monthly", [metric("SUM(active_loans)", "Active loans")]
    ),
    "NPL ratio and default rate": trend(
        "portfolio_monthly",
        [
            metric("MAX(npl_ratio_pct)", "NPL ratio (%)"),
            metric("MAX(default_rate_pct)", "Default rate (%)"),
        ],
        number_format=PERCENT,
    ),
    "Exposure growth, year on year": trend(
        "portfolio_monthly",
        [metric("MAX(exposure_yoy_pct)", "Growth vs same month last year (%)")],
        viz="echarts_timeseries_bar",
        filters=[where("exposure_yoy_pct IS NOT NULL")],
        number_format=PERCENT,
    ),
    # Segments
    "Exposure by age band": segment_bar("Age band"),
    "Exposure by loan amount band": segment_bar("Amount band"),
    "Exposure by duration": segment_bar("Duration"),
    "Exposure by region": segment_bar("Region"),
    "Segment shares and growth": table(
        "exposure_by_segment",
        ["dimension", "segment", "active_loans", "exposure", "share_pct", "exposure_yoy_pct"],
        [LATEST],
        [("dimension", True), ("segment_order", True), ("segment", True)],
        {"exposure": MONEY, "share_pct": PERCENT, "exposure_yoy_pct": PERCENT},
    ),
    "Exposure by amount band over time": trend(
        "exposure_by_segment",
        [EXPOSURE],
        "segment",
        viz="echarts_area",
        filters=[where("dimension = 'Amount band'")],
        stack="Stack",
        number_format=MONEY,
    ),
    "Exposure by remaining maturity": pie(
        "exposure_by_maturity", "maturity_bucket", EXPOSURE, [LATEST]
    ),
    "Remaining maturity over time": trend(
        "exposure_by_maturity",
        [EXPOSURE],
        "maturity_bucket",
        viz="echarts_timeseries_bar",
        stack="Stack",
        number_format=MONEY,
    ),
    # Default and migration
    "Loans by delinquency bucket": bars(
        "delinquency_buckets",
        "delinquency_bucket",
        [metric("SUM(active_loans)", "Active loans")],
        [LATEST],
    ),
    "Exposure past due over time": trend(
        "delinquency_buckets",
        [EXPOSURE],
        "delinquency_bucket",
        viz="echarts_timeseries_bar",
        filters=[where("delinquency_bucket <> 'Current'")],
        stack="Stack",
        number_format=MONEY,
    ),
    "Default rate by segment": table(
        "exposure_by_segment",
        [
            "dimension",
            "segment",
            "active_loans",
            "defaulted_loans",
            "default_rate_pct",
            "npl_ratio_pct",
        ],
        [LATEST],
        [("dimension", True), ("segment_order", True), ("segment", True)],
        {"default_rate_pct": PERCENT, "npl_ratio_pct": PERCENT},
    ),
    "Stage migration, loan-months": pivot(
        "stage_migration", "from_stage", "to_stage", metric("SUM(loans)", "Loans"), "Sum", MONEY
    ),
    "Stage migration, share of each starting stage": pivot(
        "stage_migration",
        "from_stage",
        "to_stage",
        metric("SUM(loans)", "Loans"),
        "Sum as Fraction of Rows",
        ".1%",
    ),
    "Deteriorations and cures by month": trend(
        "stage_migration",
        [metric("SUM(loans)", "Loans")],
        "movement",
        viz="echarts_timeseries_bar",
        filters=[where("movement IN ('Deterioration', 'Cure')")],
        stack="Stack",
    ),
    "Official default rate by origination year": bars(
        "vintage_default",
        "vintage",
        [metric("MAX(official_default_rate_pct)", "Official default rate (%)")],
        [],
        number_format=PERCENT,
    ),
    "Vintages in figures": table(
        "vintage_default",
        [
            "vintage",
            "loans",
            "original_amount",
            "official_defaults",
            "official_default_rate_pct",
            "derived_defaults",
            "derived_default_rate_pct",
        ],
        [],
        [("vintage", True)],
        {
            "original_amount": MONEY,
            "official_default_rate_pct": PERCENT,
            "derived_default_rate_pct": PERCENT,
        },
    ),
    "Cumulative default by months on book": {
        "dataset": "vintage_curve",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "x_axis": "months_on_book",
            "metrics": [metric("MAX(cumulative_default_rate_pct)", "Cumulative default rate (%)")],
            "groupby": ["vintage"],
            "adhoc_filters": [],
            "row_limit": 10000,
            "show_legend": True,
            "rich_tooltip": True,
            "y_axis_format": PERCENT,
            "x_axis_title": "Months since origination",
            "x_axis_title_margin": 30,
        },
    },
    # Concentration
    "Regional concentration (HHI)": kpi(
        "portfolio_monthly",
        "MAX(hhi)",
        "HHI",
        "1,250 = even split over 8 regions; 10,000 = one region",
    ),
    "Regions over the 20% limit": kpi(
        "portfolio_monthly",
        "MAX(regions_over_limit)",
        "Regions over limit",
        "regions holding more than 20% of exposure",
    ),
    "Share of exposure by region": bars(
        "concentration_by_region",
        "region",
        [metric("MAX(share_pct)", "Share of exposure (%)")],
        [LATEST],
        number_format=PERCENT,
    ),
    "Regional shares over time": trend(
        "concentration_by_region",
        [metric("MAX(share_pct)", "Share of exposure (%)")],
        "region",
        number_format=PERCENT,
    ),
    "HHI over time": trend("portfolio_monthly", [metric("MAX(hhi)", "HHI")], number_format=MONEY),
    "Top-10 share over time": trend(
        "portfolio_monthly",
        [metric("MAX(top10_share_pct)", "Top-10 share (%)")],
        number_format=PERCENT,
    ),
    "Largest exposures": table(
        "top_borrowers",
        [
            "position",
            "loan_id",
            "region",
            "district_name",
            "loan_date",
            "original_amount",
            "exposure",
            "share_pct",
            "bank_status",
            "stage",
        ],
        [],
        [("position", True)],
        {"original_amount": MONEY, "exposure": MONEY, "share_pct": PERCENT, "loan_id": "d"},
    ),
    # Data quality
    "Rules checked": kpi("dq_overview", "MAX(rules_checked)", "Rules", "results in the latest run"),
    "Pass rate": kpi("dq_overview", "MAX(pass_rate_pct)", "Pass rate", "% of results", PERCENT),
    "Blocking failures": kpi(
        "dq_overview", "MAX(blocking_failures)", "Blocking", "error-level rules that failed"
    ),
    "Warnings": kpi("dq_overview", "MAX(warnings)", "Warnings", "warn-level rules that failed"),
    "Rejected rows": kpi(
        "dq_overview", "MAX(rejected_rows)", "Rejected", "rows set aside by Silver"
    ),
    "Results by layer": bars(
        "dq_results_latest",
        "layer",
        [metric("COUNT(*)", "Results")],
        [],
        series=["outcome"],
        show_legend=True,
        stack="Stack",
    ),
    "Rules that failed": table(
        "dq_results_latest",
        [
            "rule_id",
            "table_name",
            "severity",
            "failed_count",
            "total_count",
            "description",
            "details",
        ],
        [where("status = 'fail'")],
        [("rule_id", True), ("table_name", True)],
        {"failed_count": MONEY, "total_count": MONEY},
    ),
    "Reconciliation between layers": table(
        "layer_reconciliation",
        ["control", "source_value", "target_value", "difference", "status"],
        [],
        [("position", True)],
        {"source_value": ",.2f", "target_value": ",.2f", "difference": ",.2f"},
    ),
    "All rules, latest run": table(
        "dq_results_latest",
        [
            "rule_id",
            "layer",
            "table_name",
            "severity",
            "status",
            "failed_count",
            "total_count",
            "description",
        ],
        [],
        [("rule_id", True), ("table_name", True)],
        {"failed_count": MONEY, "total_count": MONEY},
    ),
    "Pass rate by run": table(
        "dq_run_summary",
        [
            "run_ts",
            "run_id",
            "layer",
            "rules_checked",
            "passed",
            "failed",
            "blocking_failures",
            "pass_rate_pct",
        ],
        [],
        [("run_ts", False), ("layer", True)],
        {"pass_rate_pct": PERCENT},
    ),
    "Rejected rows by reason": table(
        "dq_rejects",
        ["table_name", "reason_code", "rule_id", "rejected_rows"],
        [],
        [("table_name", True), ("reason_code", True)],
    ),
}

# --- Dashboards ---------------------------------------------------------------
# A dashboard is a list of rows. A row is a list of (chart name, width) pairs,
# widths adding up to 12, or a single text note.

KPI_HEIGHT = 20
CHART_HEIGHT = 50

DEFINITIONS = (
    "**Exposure** is the contractual amount still to be repaid on active loans (it includes "
    "interest). A loan is in **derived default** when it is 3 or more installments behind "
    "(90+ days past due), measured from the repayments found in the transactions."
)

DASHBOARDS = [
    {
        "title": "1. Executive overview",
        "slug": "berka-overview",
        "rows": [
            DEFINITIONS,
            [
                ("Total exposure", 3),
                ("Active loans", 2),
                ("NPL ratio", 2),
                ("Default rate", 2),
                ("Top-10 share", 3),
            ],
            [("Exposure by month-end", 6), ("NPL ratio and default rate", 6)],
            [("Active loans by month-end", 6), ("Exposure growth, year on year", 6)],
        ],
    },
    {
        "title": "2. Exposure by segment",
        "slug": "berka-segments",
        "rows": [
            "Segments are fixed when the loan is granted: the borrower's age band at that date, "
            "the loan amount band (quartiles of all loan amounts), the duration, and the region "
            "where the borrower lives. Bars show the latest month-end.",
            [("Exposure by age band", 6), ("Exposure by loan amount band", 6)],
            [("Exposure by duration", 6), ("Exposure by region", 6)],
            [("Segment shares and growth", 12)],
            [("Exposure by amount band over time", 12)],
            [("Exposure by remaining maturity", 4), ("Remaining maturity over time", 8)],
        ],
    },
    {
        "title": "3. Default and migration",
        "slug": "berka-default",
        "rows": [
            DEFINITIONS + " Days past due move in steps of 30, so the 1-29 bucket is always empty. "
            "**Stages**: 1 = less than 30 days past due, 2 = 30 to 89, 3 = 90 or more. "
            "With 682 loans, rates by segment rest on small counts: read them with the counts.",
            [("Default rate", 3), ("NPL ratio", 3), ("NPL ratio and default rate", 6)],
            [("Loans by delinquency bucket", 5), ("Exposure past due over time", 7)],
            [("Default rate by segment", 12)],
            [
                ("Stage migration, loan-months", 6),
                ("Stage migration, share of each starting stage", 6),
            ],
            [("Deteriorations and cures by month", 12)],
            "**Vintages.** The official default rate uses the bank's final status (B or D). "
            "Loans granted in 1997 and 1998 have had little time to go bad, so their rate looks "
            "low. The curve compares vintages at the same age, on the derived default flag.",
            [("Official default rate by origination year", 5), ("Vintages in figures", 7)],
            [("Cumulative default by months on book", 12)],
        ],
    },
    {
        "title": "4. Concentration",
        "slug": "berka-concentration",
        "rows": [
            "**HHI** (Herfindahl-Hirschman index) is the sum of the squared regional shares of "
            "exposure, in points: 1,250 when the 8 regions hold equal shares, 10,000 when one "
            "region holds everything. The 20% limit per region is an illustrative assumption, "
            "not a regulatory figure. Each borrower has one loan, so top borrowers are top loans.",
            [
                ("Regional concentration (HHI)", 4),
                ("Top-10 share", 4),
                ("Regions over the 20% limit", 4),
            ],
            [("Share of exposure by region", 6), ("Regional shares over time", 6)],
            [("HHI over time", 6), ("Top-10 share over time", 6)],
            [("Largest exposures", 12)],
        ],
    },
    {
        "title": "5. Data quality and controls",
        "slug": "berka-data-quality",
        "rows": [
            "Every pipeline run checks the data after each layer. **Blocking** failures stop "
            "the pipeline; **warnings** are recorded and shown here. One result = one rule on "
            "one table.",
            [
                ("Rules checked", 3),
                ("Pass rate", 2),
                ("Blocking failures", 2),
                ("Warnings", 2),
                ("Rejected rows", 3),
            ],
            [("Results by layer", 4), ("Rules that failed", 8)],
            [("Reconciliation between layers", 7), ("Rejected rows by reason", 5)],
            [("Pass rate by run", 12)],
            [("All rules, latest run", 12)],
        ],
    },
]


# --- Turning the description into Superset's import files ---------------------


def file_name(name: str) -> str:
    return "".join(c if c.isalnum() else "_" for c in name)


def dataset_file(engine, view: str, database_uuid: str) -> dict:
    """The dataset for one view, with its columns read from the warehouse."""
    columns = []
    main_date = None
    for column in inspect(engine).get_columns(view, schema=SCHEMA):
        type_name = str(column["type"]).upper()
        is_date = type_name.startswith(("DATE", "TIMESTAMP"))
        if is_date and main_date is None:
            main_date = column["name"]
        columns.append(
            {
                "column_name": column["name"],
                "verbose_name": None,
                "is_dttm": is_date,
                "is_active": True,
                "type": type_name,
                "groupby": True,
                "filterable": True,
                "expression": None,
                "description": None,
                "python_date_format": None,
                "extra": None,
            }
        )
    if not columns:
        raise SystemExit(f"View {SCHEMA}.{view} not found: run the report views build first")
    return {
        "table_name": view,
        "main_dttm_col": main_date,
        "description": None,
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "schema": SCHEMA,
        "sql": None,
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "uuid": uid("dataset", view),
        "metrics": [
            {
                "metric_name": "count",
                "verbose_name": "COUNT(*)",
                "metric_type": "count",
                "expression": "COUNT(*)",
                "description": None,
                "d3format": None,
                "extra": None,
                "warning_text": None,
            }
        ],
        "columns": columns,
        "version": "1.0.0",
        "database_uuid": database_uuid,
    }


def chart_file(name: str, chart: dict) -> dict:
    return {
        "slice_name": name,
        "description": None,
        "certified_by": None,
        "certification_details": None,
        "viz_type": chart["viz_type"],
        "params": {"viz_type": chart["viz_type"], **chart["params"]},
        "query_context": None,
        "cache_timeout": None,
        "uuid": uid("chart", name),
        "version": "1.0.0",
        "dataset_uuid": uid("dataset", chart["dataset"]),
    }


def dashboard_file(dashboard: dict) -> dict:
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": dashboard["title"]}},
    }
    for r, row in enumerate(dashboard["rows"]):
        row_id = f"ROW-{dashboard['slug']}-{r}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        parents = ["ROOT_ID", "GRID_ID", row_id]
        if isinstance(row, str):
            item_id = f"MARKDOWN-{dashboard['slug']}-{r}"
            position[item_id] = {
                "type": "MARKDOWN",
                "id": item_id,
                "children": [],
                "parents": parents,
                "meta": {"code": row, "width": 12, "height": 12},
            }
            position[row_id]["children"].append(item_id)
            continue
        for c, (name, width) in enumerate(row):
            chart = CHARTS[name]
            item_id = f"CHART-{dashboard['slug']}-{r}-{c}"
            position[item_id] = {
                "type": "CHART",
                "id": item_id,
                "children": [],
                "parents": parents,
                "meta": {
                    "chartId": 0,  # replaced by Superset on import, from the uuid
                    "uuid": uid("chart", name),
                    "sliceName": name,
                    "width": width,
                    "height": (
                        KPI_HEIGHT if chart["viz_type"] == "big_number_total" else CHART_HEIGHT
                    ),
                },
            }
            position[row_id]["children"].append(item_id)
    return {
        "dashboard_title": dashboard["title"],
        "description": None,
        "css": "",
        "slug": dashboard["slug"],
        "certified_by": None,
        "certification_details": None,
        "published": True,
        "uuid": uid("dashboard", dashboard["slug"]),
        "position": position,
        "metadata": {
            "color_scheme": "supersetColors",
            "cross_filters_enabled": True,
            "native_filter_configuration": [],
        },
        "version": "1.0.0",
    }


def warehouse_uuid() -> str:
    """The id Superset gave to the warehouse connection when it was registered."""
    metadata = create_engine(os.environ["SUPERSET_DB_URI"])
    with metadata.connect() as conn:
        row = conn.execute(
            text("select uuid from dbs where database_name = :name"), {"name": DATABASE_NAME}
        ).fetchone()
    if row is None:
        raise SystemExit(f'Superset has no "{DATABASE_NAME}" connection: start the stack first')
    value = row[0]
    return str(value if isinstance(value, uuid.UUID) else uuid.UUID(bytes=bytes(value)))


def chart_query(chart: dict) -> str:
    """A plain SQL equivalent of a chart, used only to test that it can run."""
    p = chart["params"]
    columns = list(p.get("all_columns", []))
    for key in ("groupby", "groupbyRows", "groupbyColumns"):
        columns += p.get(key, [])
    if p.get("x_axis"):
        columns.append(p["x_axis"])
    columns += [json.loads(item)[0] for item in p.get("order_by_cols", [])]
    metrics = p.get("metrics", []) + ([p["metric"]] if p.get("metric") else [])
    selected = list(dict.fromkeys(columns)) + [m["sqlExpression"] for m in metrics]
    query = f"select {', '.join(selected)} from {SCHEMA}.{chart['dataset']}"
    conditions = [f["sqlExpression"] for f in p.get("adhoc_filters", [])]
    if conditions:
        query += " where " + " and ".join(f"({c})" for c in conditions)
    if metrics and columns:
        query += " group by " + ", ".join(dict.fromkeys(columns))
    return query


def check(engine) -> int:
    """Run every chart's query once and report the ones that fail or return nothing."""
    problems = 0
    with engine.connect() as conn:
        for name, chart in CHARTS.items():
            try:
                rows = conn.execute(text(chart_query(chart))).fetchall()
                status = f"{len(rows)} rows" if rows else "NO ROWS"
            except Exception as error:  # noqa: BLE001
                conn.rollback()
                status = f"ERROR {str(error).splitlines()[0]}"
                problems += 1
            print(f"  {name}: {status}")
    used = {
        name for d in DASHBOARDS for row in d["rows"] if not isinstance(row, str) for name, _ in row
    }
    for name in sorted(set(CHARTS) - used):
        print(f"  {name}: not placed on any dashboard")
    return problems


def main() -> int:
    warehouse_uri = os.environ["WAREHOUSE_URI"]
    engine = create_engine(warehouse_uri)
    if "--check" in sys.argv:
        return 1 if check(engine) else 0

    database_uuid = warehouse_uuid()
    files = {
        "metadata.yaml": {
            "version": "1.0.0",
            "type": "Dashboard",
            "timestamp": "2026-01-01T00:00:00",
        },
        f"databases/{file_name(DATABASE_NAME)}.yaml": {
            "database_name": DATABASE_NAME,
            "sqlalchemy_uri": warehouse_uri,
            "cache_timeout": None,
            "expose_in_sqllab": True,
            "allow_run_async": False,
            "allow_ctas": False,
            "allow_cvas": False,
            "allow_dml": False,
            "allow_file_upload": False,
            "extra": {"allows_virtual_table_explore": True},
            "uuid": database_uuid,
            "version": "1.0.0",
        },
    }
    for view in sorted({chart["dataset"] for chart in CHARTS.values()}):
        path = f"datasets/{file_name(DATABASE_NAME)}/{view}.yaml"
        files[path] = dataset_file(engine, view, database_uuid)
    for name, chart in CHARTS.items():
        files[f"charts/{file_name(name)}.yaml"] = chart_file(name, chart)
    for dashboard in DASHBOARDS:
        files[f"dashboards/{dashboard['slug']}.yaml"] = dashboard_file(dashboard)

    with tempfile.TemporaryDirectory() as folder:
        bundle = Path(folder) / "berka_dashboards.zip"
        with zipfile.ZipFile(bundle, "w") as archive:
            for path, content in files.items():
                archive.writestr(
                    f"berka_dashboards/{path}", yaml.safe_dump(content, sort_keys=False)
                )
        command = ["superset", "import-dashboards", "-p", str(bundle)]
        if os.environ.get("SUPERSET_ADMIN_USER"):
            command += ["-u", os.environ["SUPERSET_ADMIN_USER"]]
        result = subprocess.run(command, check=False)
    if result.returncode == 0:
        print(f"Imported {len(DASHBOARDS)} dashboards and {len(CHARTS)} charts")
    return result.returncode


if __name__ == "__main__":
    sys.exit(main())
