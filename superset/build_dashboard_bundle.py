"""Generate the NYC Taxi dashboard as a Superset import bundle (dashboard-as-code).

The bundle is the same ZIP/YAML format Superset produces on "Export", built
from the compact definitions below. UUIDs are derived deterministically from
names, so re-importing updates objects in place instead of duplicating them.

    python build_dashboard_bundle.py --output bundle.zip
    superset import-dashboards --path bundle.zip --username admin
"""

from __future__ import annotations

import argparse
import os
import uuid
import zipfile
from datetime import datetime, timezone

import yaml

NAMESPACE = uuid.UUID("6f1c1a52-6b8e-4b7a-9d3e-6b1a6e2f0c11")
VERSION = "1.0.0"


def uid(kind: str, name: str) -> str:
    return str(uuid.uuid5(NAMESPACE, f"{kind}:{name}"))


# --------------------------------------------------------------------------- database
DATABASE_NAME = "NYC Taxi Warehouse"
DATABASE_UUID = uid("database", DATABASE_NAME)
DATABASE = {
    "database_name": DATABASE_NAME,
    "sqlalchemy_uri": os.environ["SUPERSET_WAREHOUSE_URI"],
    "cache_timeout": None,
    "expose_in_sqllab": True,
    "allow_run_async": False,
    "allow_ctas": False,
    "allow_cvas": False,
    "allow_dml": False,
    "allow_file_upload": False,
    "extra": {"allows_virtual_table_explore": True},
    "uuid": DATABASE_UUID,
    "version": VERSION,
}

# --------------------------------------------------------------------------- datasets
# columns: (name, type, is_dttm[, sql expression for calculated columns])
DATASETS = {
    "mv_daily_trip_summary": {
        "schema": "mart",
        "main_dttm_col": "pickup_date",
        "columns": [
            ("pickup_date", "DATE", True), ("year_month", "TEXT", False), ("day_name", "TEXT", False),
            ("is_weekend", "BOOLEAN", False), ("trip_count", "BIGINT", False),
            ("total_revenue", "NUMERIC", False), ("total_fare", "NUMERIC", False),
            ("total_tips", "NUMERIC", False), ("total_distance_miles", "NUMERIC", False),
            ("total_duration_minutes", "NUMERIC", False), ("fare_for_per_mile", "NUMERIC", False),
            ("distance_for_per_mile", "NUMERIC", False),
        ],
        "metrics": {
            "trips": ("Trips", "SUM(trip_count)", ",d"),
            "revenue": ("Revenue", "SUM(total_revenue)", "$,.0f"),
            "fare_per_mile": ("Avg Fare per Mile",
                              "SUM(fare_for_per_mile) / NULLIF(SUM(distance_for_per_mile), 0)", "$,.2f"),
            "revenue_per_trip": ("Avg Revenue per Trip",
                                 "SUM(total_revenue) / NULLIF(SUM(trip_count), 0)", "$,.2f"),
        },
    },
    "mv_hourly_demand": {
        "schema": "mart",
        "columns": [
            ("year_month", "TEXT", False), ("day_of_week", "SMALLINT", False), ("day_name", "TEXT", False),
            ("is_weekend", "BOOLEAN", False), ("pickup_hour", "SMALLINT", False),
            ("hour_label", "TEXT", False), ("day_part", "TEXT", False), ("is_rush_hour", "BOOLEAN", False),
            ("trip_count", "BIGINT", False), ("total_revenue", "NUMERIC", False),
            ("total_duration_minutes", "NUMERIC", False),
            # sortable weekday label for the heatmap axis, e.g. "1 Mon"
            ("weekday", "TEXT", False, "day_of_week || ' ' || left(day_name, 3)"),
        ],
        "metrics": {
            "trips": ("Trips", "SUM(trip_count)", ",d"),
        },
    },
    "mv_revenue_by_payment_type": {
        "schema": "mart",
        "columns": [
            ("year_month", "TEXT", False), ("payment_type_name", "TEXT", False), ("is_revenue", "BOOLEAN", False),
            ("trip_count", "BIGINT", False), ("total_revenue", "NUMERIC", False),
            ("total_fare", "NUMERIC", False), ("total_tips", "NUMERIC", False),
            # HTML label with a colour dot (rendered by the table chart, styled by DASHBOARD_CSS)
            ("payment_mode", "TEXT", False,
             "'<span class=\"tlc-dot tlc-dot--' || lower(replace(payment_type_name, ' ', '-')) || '\"></span>'"
             " || payment_type_name"),
        ],
        "verbose": {"payment_mode": "Payment mode"},
        "metrics": {
            "trips": ("Trips Vol", "SUM(trip_count)", ",d"),
            "revenue": ("Gross Revenue", "SUM(total_revenue)", "$,.0f"),
            "avg_ticket": ("Avg Ticket", "SUM(total_revenue) / NULLIF(SUM(trip_count), 0)", "$,.2f"),
        },
    },
    "mv_fare_per_mile_by_borough": {
        "schema": "mart",
        "columns": [
            ("year_month", "TEXT", False), ("pickup_borough", "TEXT", False), ("trip_count", "BIGINT", False),
            ("fare_for_per_mile", "NUMERIC", False), ("distance_for_per_mile", "NUMERIC", False),
        ],
        "metrics": {
            "fare_per_mile": ("Avg Fare per Mile",
                              "SUM(fare_for_per_mile) / NULLIF(SUM(distance_for_per_mile), 0)", "$,.2f"),
        },
    },
    "pipeline_runs": {
        "schema": "etl_audit",
        "main_dttm_col": "started_at",
        "columns": [
            ("run_id", "TEXT", False), ("step_name", "TEXT", False), ("source_file", "TEXT", False),
            ("status", "TEXT", False), ("started_at", "TIMESTAMPTZ", True), ("finished_at", "TIMESTAMPTZ", True),
            ("duration_seconds", "NUMERIC", False), ("rows_in", "BIGINT", False), ("rows_out", "BIGINT", False),
            ("rows_rejected", "BIGINT", False), ("error_message", "TEXT", False),
            ("status_badge", "TEXT", False,
             "'<span class=\"tlc-pill tlc-pill--' || status || '\">' || status || '</span>'"),
        ],
        "verbose": {"status_badge": "status", "duration_seconds": "duration (s)"},
        "metrics": {},
    },
    # Virtual dataset behind the KPI tiles: one row per month, with the previous
    # month's figures attached (LAG runs over all months, before any dashboard
    # filter), so month-over-month changes stay correct under the Month filter.
    "kpi_monthly": {
        "schema": "mart",
        "sql": """\
SELECT m.*,
       LAG(trips)     OVER w AS prev_trips,
       LAG(revenue)   OVER w AS prev_revenue,
       LAG(fpm_fare)  OVER w AS prev_fpm_fare,
       LAG(fpm_miles) OVER w AS prev_fpm_miles
FROM (
    SELECT year_month,
           SUM(trip_count)             AS trips,
           SUM(total_revenue)          AS revenue,
           SUM(total_tips)             AS tips,
           SUM(fare_for_per_mile)      AS fpm_fare,
           SUM(distance_for_per_mile)  AS fpm_miles,
           SUM(total_distance_miles)   AS distance_miles,
           SUM(total_duration_minutes) AS duration_minutes,
           COUNT(*)                    AS days,
           MAX(trip_count)             AS peak_day_trips
    FROM mart.mv_daily_trip_summary
    GROUP BY year_month
) m
WINDOW w AS (ORDER BY year_month)""",
        "columns": [
            ("year_month", "TEXT", False), ("trips", "NUMERIC", False), ("revenue", "NUMERIC", False),
            ("tips", "NUMERIC", False), ("fpm_fare", "NUMERIC", False), ("fpm_miles", "NUMERIC", False),
            ("distance_miles", "NUMERIC", False), ("duration_minutes", "NUMERIC", False),
            ("days", "BIGINT", False), ("peak_day_trips", "BIGINT", False), ("prev_trips", "NUMERIC", False),
            ("prev_revenue", "NUMERIC", False), ("prev_fpm_fare", "NUMERIC", False),
            ("prev_fpm_miles", "NUMERIC", False),
        ],
        "metrics": {},  # filled in below from KPI_METRICS
    },
    # Virtual dataset behind the Peak Hours chart: one display-ready row per
    # hour. Bar heights and colour bands are relative to the busiest hour, so the
    # Month filter is applied inside the query (filter_values + remove_filter)
    # rather than as an outer WHERE.
    "hourly_profile": {
        "schema": "mart",
        "sql": """\
WITH h AS (
    SELECT pickup_hour, SUM(trip_count) AS trips
    FROM mart.mv_hourly_demand
    {% set months = filter_values('year_month', remove_filter=True) %}
    {% if months %}WHERE year_month IN {{ months | where_in }}{% endif %}
    GROUP BY pickup_hour
), s AS (
    SELECT h.*,
           MAX(trips) OVER () AS max_trips,
           MIN(trips) OVER () AS min_trips,
           FIRST_VALUE(pickup_hour) OVER (ORDER BY trips DESC) AS peak_hour,
           FIRST_VALUE(pickup_hour) OVER (ORDER BY trips ASC)  AS quiet_hour
    FROM h
)
SELECT lpad(pickup_hour::text, 2, '0')                                  AS hour,
       trips,
       to_char(trips, 'FM999,999,990')                                  AS trips_fmt,
       (round(trips::numeric / NULLIF(max_trips, 0) * 50) * 2)::int     AS pct,
       CASE WHEN pickup_hour = peak_hour   THEN 'peak'
            WHEN trips >= 0.90 * max_trips THEN 'b6'
            WHEN trips >= 0.75 * max_trips THEN 'b5'
            WHEN trips >= 0.60 * max_trips THEN 'b4'
            WHEN trips >= 0.40 * max_trips THEN 'b3'
            WHEN trips >= 0.20 * max_trips THEN 'b2'
            ELSE 'b1' END                                               AS band,
       pickup_hour = peak_hour                                          AS is_peak,
       lpad(peak_hour::text, 2, '0')                                    AS peak_hour,
       lpad(quiet_hour::text, 2, '0')                                   AS quiet_hour,
       to_char(max_trips / 1000.0, 'FM990.0') || 'k'                    AS max_trips_k,
       to_char(min_trips / 1000.0, 'FM990.0') || 'k'                    AS min_trips_k
FROM s""",
        "columns": [
            ("hour", "TEXT", False), ("trips", "NUMERIC", False), ("trips_fmt", "TEXT", False),
            ("pct", "INTEGER", False), ("band", "TEXT", False), ("is_peak", "BOOLEAN", False),
            ("peak_hour", "TEXT", False), ("quiet_hour", "TEXT", False), ("max_trips_k", "TEXT", False),
            ("min_trips_k", "TEXT", False),
        ],
        "metrics": {},
    },
}


# KPI tile metrics return display-ready text (the Handlebars tiles only place
# them). "Latest" = the most recent month in the current filter selection.
def _latest(col: str) -> str:
    return f"(array_agg({col} ORDER BY year_month DESC))[1]"


def _change(cur: str, prev: str) -> str:
    return f"(({cur})::numeric / NULLIF(({prev})::numeric, 0) - 1)"


def _pct(expr: str) -> str:
    return f"COALESCE(to_char(({expr}) * 100, 'FMSG990.0') || '%', 'n/a')"


def _direction(expr: str) -> str:
    return f"CASE WHEN ({expr}) IS NULL THEN 'flat' WHEN ({expr}) >= 0 THEN 'up' ELSE 'down' END"


_TRIPS_CHG = _change(_latest("trips"), _latest("prev_trips"))
_REV_CHG = _change(_latest("revenue"), _latest("prev_revenue"))
_FPM_CHG = _change(f"{_latest('fpm_fare')} / NULLIF({_latest('fpm_miles')}, 0)",
                   f"{_latest('prev_fpm_fare')} / NULLIF({_latest('prev_fpm_miles')}, 0)")
_TICKET_CHG = _change(f"{_latest('revenue')} / NULLIF({_latest('trips')}, 0)",
                      f"{_latest('prev_revenue')} / NULLIF({_latest('prev_trips')}, 0)")
KPI_METRICS = {
    "k_trips": "to_char(SUM(trips), 'FM999,999,999,990')",
    "k_trips_chg": _pct(_TRIPS_CHG), "k_trips_dir": _direction(_TRIPS_CHG),
    "k_daily_avg": "to_char(SUM(trips) / NULLIF(SUM(days), 0) / 1000, 'FM990.0') || 'k'",
    "k_peak_day": "to_char(MAX(peak_day_trips) / 1000.0, 'FM990.0') || 'k'",
    "k_revenue": "'$' || to_char(SUM(revenue), 'FM999,999,999,990')",
    "k_revenue_chg": _pct(_REV_CHG), "k_revenue_dir": _direction(_REV_CHG),
    "k_tips_share": "to_char(SUM(tips) / NULLIF(SUM(revenue), 0) * 100, 'FM990.0') || '%'",
    "k_tips": "'$' || to_char(SUM(tips) / 1e6, 'FM990.00') || 'M'",
    "k_fpm": "'$' || to_char(SUM(fpm_fare) / NULLIF(SUM(fpm_miles), 0), 'FM990.00')",
    "k_fpm_chg": _pct(_FPM_CHG), "k_fpm_dir": _direction(_FPM_CHG),
    "k_fare_base": "'$' || to_char(SUM(fpm_fare) / 1e6, 'FM990.0') || 'M'",
    "k_miles": "to_char(SUM(fpm_miles) / 1e6, 'FM990.0') || 'M'",
    "k_ticket": "'$' || to_char(SUM(revenue) / NULLIF(SUM(trips), 0), 'FM990.00')",
    "k_ticket_chg": _pct(_TICKET_CHG), "k_ticket_dir": _direction(_TICKET_CHG),
    "k_trip_dist": "to_char(SUM(distance_miles) / NULLIF(SUM(trips), 0), 'FM990.00') || ' mi'",
    "k_trip_dur": "to_char(SUM(duration_minutes) / NULLIF(SUM(trips), 0), 'FM990.0') || ' min'",
}
DATASETS["kpi_monthly"]["metrics"] = {name: (name, expr, None) for name, expr in KPI_METRICS.items()}


def dataset_yaml(table: str, spec: dict) -> dict:
    columns = []
    verbose = spec.get("verbose", {})
    for col in spec["columns"]:
        name, col_type, is_dttm = col[:3]
        expression = col[3] if len(col) > 3 else None
        columns.append({
            "column_name": name, "verbose_name": verbose.get(name), "is_dttm": is_dttm, "is_active": True,
            "type": None if expression else col_type, "advanced_data_type": None, "groupby": True,
            "filterable": True, "expression": expression, "description": None,
            "python_date_format": None, "extra": {},
        })
    metrics = [
        {"metric_name": "count", "verbose_name": "COUNT(*)", "metric_type": "count", "expression": "COUNT(*)",
         "description": None, "d3format": None, "extra": {}, "warning_text": None},
    ]
    for name, (label, expression, d3format) in spec["metrics"].items():
        metrics.append({"metric_name": name, "verbose_name": label, "metric_type": None,
                        "expression": expression, "description": None, "d3format": d3format,
                        "extra": {}, "warning_text": None})
    return {
        "table_name": table, "main_dttm_col": spec.get("main_dttm_col"), "description": None,
        "default_endpoint": None, "offset": 0, "cache_timeout": None, "schema": spec["schema"],
        "sql": spec.get("sql"), "params": None, "template_params": None, "filter_select_enabled": True,
        "fetch_values_predicate": None, "extra": None, "normalize_columns": False,
        "always_filter_main_dttm": False, "uuid": uid("dataset", table), "metrics": metrics,
        "columns": columns, "version": VERSION, "database_uuid": DATABASE_UUID,
    }


# --------------------------------------------------------------------------- charts
# Palette shared with superset_config.py (Borough Pulse scheme).
INDIGO, TEAL, CORAL, ORCHID = "#6366F1", "#14B8A6", "#F43F5E", "#D946EF"
SLATE, SLATE_DARK = "#94A3B8", "#64748B"


def kpi_tile(icon: str, label: str, key: str, accent: str, caption: str,
             footer: list[tuple[str, str]]) -> dict:
    """KPI tile rendered by the Handlebars chart from the kpi_monthly text metrics.

    The HTML stays on few lines with no indentation, because the rendered
    template also goes through markdown (indented lines would become code).
    """
    foot = "".join(f'<span>{name} <b>{{{{{metric}}}}}</b></span>' for name, metric in footer)
    template = (
        "{{#with data.[0]}}"
        f'<div class="tlc-kpi tlc-kpi--{accent}">'
        f'<div class="tlc-kpi__head"><span class="tlc-ico tlc-ico--{icon}"></span>'
        f'<span class="tlc-kpi__label">{label}</span>'
        f'<span class="tlc-badge tlc-badge--{{{{k_{key}_dir}}}}">{{{{k_{key}_chg}}}} MoM</span></div>'
        f'<div class="tlc-kpi__value">{{{{k_{key}}}}}</div>'
        f'<div class="tlc-kpi__caption">{caption}</div>'
        f'<div class="tlc-kpi__foot">{foot}</div>'
        "</div>{{/with}}"
    )
    metrics = [f"k_{key}", f"k_{key}_chg", f"k_{key}_dir", *(metric for _, metric in footer)]
    return {"viz_type": "handlebars", "query_mode": "aggregate", "groupby": [], "metrics": metrics,
            "all_columns": [], "adhoc_filters": [], "row_limit": 1, "order_desc": True,
            "handlebarsTemplate": template, "styleTemplate": ""}


# Peak Hours chart body. One line per element and no indentation, because the
# rendered template also goes through markdown (indented lines become code).
PEAK_HOURS_TEMPLATE = (
    '<div class="tlc-peak">'
    '<div class="tlc-peak__head"><span class="tlc-peak__title">Peak Hours - Trips by Pickup Hour</span>'
    '<span class="tlc-tag">{{data.[0].peak_hour}}:00 RUSH PEAK</span></div>'
    '<div class="tlc-peak__sub">24-hour demand profile · bar shade = trip volume</div>'
    '<div class="tlc-peak__plot">'
    '{{#each data}}<div class="tlc-peak__col" title="{{hour}}:00 · {{trips_fmt}} trips">'
    '<div class="tlc-peak__bar tlc-h-{{pct}} tlc-band-{{band}}"></div>'
    '<span class="tlc-peak__x{{#if is_peak}} is-peak{{/if}}">{{hour}}</span></div>{{/each}}'
    '</div>'
    '<div class="tlc-peak__foot"><span>Min: {{data.[0].quiet_hour}}:00 ({{data.[0].min_trips_k}} trips)</span>'
    '<span class="tlc-peak__max">Max: {{data.[0].peak_hour}}:00 ({{data.[0].max_trips_k}} trips)</span></div>'
    '</div>'
)

# (key, title, subtitle, dataset, params). The key is fixed (it seeds the chart
# UUID), so titles can change without creating duplicate charts on re-import.
CHARTS = [
    ("Total Trips", "Total Trips", None, "kpi_monthly",
     kpi_tile("trips", "Total trips", "trips", "indigo", "completed rides in the reporting period",
              [("Daily avg", "k_daily_avg"), ("Peak day", "k_peak_day")])),
    ("Total Revenue", "Total Gross Revenue", None, "kpi_monthly",
     kpi_tile("revenue", "Total gross revenue", "revenue", "teal", "fares + MTA + surcharges + tips",
              [("Tips share", "k_tips_share"), ("Tips", "k_tips")])),
    ("Avg Fare per Mile", "Avg Fare per Mile", None, "kpi_monthly",
     kpi_tile("route", "Avg fare per mile", "fpm", "coral", "Σ fare ÷ Σ miles (trips ≥ 0.1 mi)",
              [("Fares", "k_fare_base"), ("Miles", "k_miles")])),
    ("Avg Revenue per Trip", "Avg Ticket / Trip", None, "kpi_monthly",
     kpi_tile("ticket", "Avg ticket / trip", "ticket", "orchid", "mean total_amount per transaction",
              [("Trip dist", "k_trip_dist"), ("Duration", "k_trip_dur")])),
    ("Daily Trips", "Daily Trips Timeline", "Completed trips per pickup day", "mv_daily_trip_summary", {
        "viz_type": "echarts_area", "x_axis": "pickup_date", "time_grain_sqla": "P1D",
        "metrics": ["trips"], "groupby": [], "adhoc_filters": [], "row_limit": 10000,
        "seriesType": "smooth", "opacity": 0.18, "show_legend": False, "rich_tooltip": True,
        "y_axis_format": "SMART_NUMBER", "x_axis_time_format": "%b %d", "markerEnabled": False,
        "truncateYAxis": False, "zoomable": False,
    }),
    ("Revenue by Payment Type", "Revenue by Payment Type", "Share of gross revenue by payment method",
     "mv_revenue_by_payment_type", {
         "viz_type": "pie", "groupby": ["payment_type_name"], "adhoc_filters": [],
         # inline metric: the pie tooltip shows the metric's label, not the saved metric's verbose name
         "metric": {"expressionType": "SQL", "sqlExpression": "SUM(total_revenue)", "label": "Revenue",
                    "hasCustomLabel": True, "optionName": "metric_revenue"},
         "row_limit": 10, "sort_by_metric": True, "show_labels": False, "show_total": True,
         "number_format": "$,.3s", "show_legend": True, "legendType": "plain", "legendOrientation": "bottom",
         "donut": True, "innerRadius": 62, "outerRadius": 82,
     }),
    ("Peak Hours - Trips by Pickup Hour", "Peak Hours - Trips by Pickup Hour", None, "hourly_profile", {
        # Drawn as HTML (Handlebars) to get per-bar colours by volume, a highlighted
        # peak and a min/max footer, none of which the ECharts bar chart offers.
        "viz_type": "handlebars", "query_mode": "raw",
        "all_columns": ["hour", "trips_fmt", "pct", "band", "is_peak", "peak_hour", "quiet_hour",
                        "max_trips_k", "min_trips_k"],
        "order_by_cols": ['["hour", true]'], "adhoc_filters": [], "row_limit": 24,
        "handlebarsTemplate": PEAK_HOURS_TEMPLATE, "styleTemplate": "",
    }),
    ("Peak Hours - Weekday x Hour Heatmap", "Peak Hours - Weekday × Hour Heatmap",
     "Trips per weekday and pickup hour", "mv_hourly_demand", {
         "viz_type": "heatmap_v2", "x_axis": "pickup_hour", "groupby": "weekday", "metric": "trips",
         "adhoc_filters": [], "row_limit": 10000, "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_desc",
         "normalize_across": "heatmap", "linear_color_scheme": "pulseHeat", "show_legend": True,
         "show_values": False, "y_axis_format": "SMART_NUMBER", "xscale_interval": 1, "yscale_interval": 1,
         "border_width": 1,
     }),
    ("Avg Fare per Mile by Pickup Borough", "Avg Fare per Mile by Pickup Borough",
     "Ranked by fare yield per mile", "mv_fare_per_mile_by_borough", {
         "viz_type": "echarts_timeseries_bar", "x_axis": "pickup_borough", "metrics": ["fare_per_mile"],
         "groupby": [], "adhoc_filters": [], "row_limit": 20, "orientation": "horizontal",
         "x_axis_sort": "fare_per_mile", "x_axis_sort_asc": True, "show_legend": False,
         "y_axis_format": "$,.2f", "show_value": True, "rich_tooltip": True,
     }),
    ("Revenue by Payment Type - Detail", "Revenue by Payment Type - Detail",
     "Trips, gross revenue and average ticket per TLC payment type", "mv_revenue_by_payment_type", {
         "viz_type": "table", "query_mode": "aggregate", "groupby": ["payment_mode"],
         "metrics": ["trips", "revenue", "avg_ticket"], "adhoc_filters": [], "row_limit": 20,
         "order_desc": True, "timeseries_limit_metric": "revenue", "show_cell_bars": False,
         "allow_render_html": True, "show_totals": True,
     }),
    ("ETL Pipeline Runs", "ETL Pipeline Runs · Airflow Execution Audit",
     "Every step of the monthly DAG, from etl_audit.pipeline_runs", "pipeline_runs", {
         "viz_type": "table", "query_mode": "raw",
         "all_columns": ["started_at", "run_id", "step_name", "source_file", "status_badge", "duration_seconds",
                         "rows_in", "rows_out", "rows_rejected", "error_message"],
         "order_by_cols": ['["started_at", false]'], "adhoc_filters": [], "row_limit": 100,
         "server_page_length": 10, "table_timestamp_format": "%Y-%m-%d %H:%M:%S",
         "show_cell_bars": False, "allow_render_html": True, "include_search": True,
         "column_config": {"duration_seconds": {"d3NumberFormat": ",.2f"},
                           **{c: {"d3NumberFormat": ",d"} for c in ("rows_in", "rows_out", "rows_rejected")}},
     }),
]

# Layout: rows of (chart key, width, height). Grid width is 12.
LAYOUT = [
    [("Total Trips", 3, 28), ("Total Revenue", 3, 28), ("Avg Fare per Mile", 3, 28), ("Avg Revenue per Trip", 3, 28)],
    [("Daily Trips", 8, 58), ("Revenue by Payment Type", 4, 58)],
    [("Peak Hours - Trips by Pickup Hour", 6, 60), ("Peak Hours - Weekday x Hour Heatmap", 6, 60)],
    [("Avg Fare per Mile by Pickup Borough", 6, 56), ("Revenue by Payment Type - Detail", 6, 56)],
    [("ETL Pipeline Runs", 12, 66)],
]

# Header card. Plain HTML with class names only (see HTML_SANITIZATION_SCHEMA_EXTENSIONS).
INTRO_MARKDOWN = """\
<div class="tlc-hero">
<div class="tlc-hero__title">NYC Yellow Taxi · Trip Analytics &amp; Star Schema
<span class="tlc-chip tlc-chip--sky">DAG: nyc_taxi_monthly_etl</span></div>
<div class="tlc-hero__chips">
<span class="tlc-chip tlc-chip--green">GRAIN: 1 ROW / TRIP</span>
<span class="tlc-chip">ENGINE: PostgreSQL 16</span>
<span class="tlc-chip">SERVING: 4 MATERIALIZED MARTS</span>
</div>
<p class="tlc-hero__text">Source: NYC TLC Yellow Taxi trip records, cleaned and loaded into the <code>dw</code> star schema.
<b>Revenue</b> = <code>total_amount</code>. <b>Fare/Mile</b> = <code>Σ fare ÷ Σ miles</code> across trips ≥ 0.1 mi.
Use the filters on the left to slice the dashboard.</p>
</div>"""

KPI_TITLES = ["Total Trips", "Total Gross Revenue", "Avg Fare per Mile", "Avg Ticket / Trip"]
_kpi = ", ".join(f'[data-test-chart-name="{t}"]' for t in KPI_TITLES)


def _icon(body: str) -> str:
    """Line icon (24px grid) used as a CSS mask, so it takes the tile's accent colour."""
    svg = ("<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='black' "
           f"stroke-width='1.8' stroke-linecap='round' stroke-linejoin='round'>{body}</svg>")
    return f'url("data:image/svg+xml;utf8,{svg}")'


ICONS = {
    "trips": _icon("<path d='M3 13l2-5a2 2 0 0 1 2-1h10a2 2 0 0 1 2 1l2 5v4a1 1 0 0 1-1 1h-2a1 1 0 0 1-1-1v-1H7v1"
                   "a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1z'/><path d='M3 13h18'/><path d='M10 4h4'/>"),
    "revenue": _icon("<rect x='2' y='6' width='20' height='12' rx='2'/><circle cx='12' cy='12' r='2.5'/>"
                     "<path d='M6 10v4M18 10v4'/>"),
    "route": _icon("<circle cx='6' cy='19' r='2'/><circle cx='18' cy='5' r='2'/>"
                   "<path d='M8 19h8.5a3.5 3.5 0 0 0 0-7h-9a3.5 3.5 0 0 1 0-7H16'/>"),
    "ticket": _icon("<path d='M5 3h14v18l-3-2-2 2-2-2-2 2-2-2-3 2z'/><path d='M9 8h6M9 12h6M9 16h3'/>"),
}
# Bar heights for the Peak Hours chart, in 2 % steps (sanitised HTML may not use inline styles).
_bar_heights = "\n".join(f".tlc-h-{n} {{ height: {n}%; }}" for n in range(0, 101, 2))
_icon_css = "\n".join(f".tlc-ico--{name} {{ --bp-icon: {url}; }}" for name, url in ICONS.items())

# Text in Plus Jakarta Sans (from the theme), figures and titles in Space Grotesk
# with tabular figures so columns line up. Colours that must change between
# light and dark mode come from the Superset theme (superset_config.py); this
# CSS only uses fixed accents and translucent tints that work on both backgrounds.
DISPLAY_FONT = "'Space Grotesk', 'Plus Jakarta Sans', sans-serif"
DASHBOARD_CSS = f"""
.dashboard {{ font-family: 'Plus Jakarta Sans', Helvetica, Arial, sans-serif; }}

/* cards: borderless, soft elevation, large radius */
.dashboard-component-chart-holder, .dashboard-markdown {{
  border: 0;
  border-radius: 18px;
  box-shadow: 0 1px 2px rgba(15, 23, 42, .06), 0 10px 30px -12px rgba(15, 23, 42, .18);
  overflow: hidden;
}}
.dashboard-component-chart-holder .header-title {{
  font-family: {DISPLAY_FONT}; font-weight: 600; letter-spacing: -.015em;
}}
/* subtitles: see SUBTITLE_CSS */
.dashboard-component-chart-holder .header-title::after {{
  display: block; font-family: 'Plus Jakarta Sans', sans-serif; font-size: 12px; font-weight: 500;
  letter-spacing: 0; opacity: .55; margin-top: 3px;
  white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
}}

/* KPI tiles (Handlebars charts): the tile draws its own label, so hide the chart header */
:is({_kpi}) [data-test="slice-header"] {{ display: none; }}
.tlc-kpi {{ position: relative; display: flex; flex-direction: column; height: 100%; font-variant-numeric: tabular-nums; }}
/* accent bar along the top edge of each KPI card */
.dashboard-component-chart-holder:has(.tlc-kpi) {{ position: relative; }}
.dashboard-component-chart-holder:has(.tlc-kpi)::before {{
  content: ""; position: absolute; top: 0; left: 0; right: 0; height: 4px; z-index: 3;
}}
.dashboard-component-chart-holder:has(.tlc-kpi--indigo)::before {{ background: {INDIGO}; }}
.dashboard-component-chart-holder:has(.tlc-kpi--teal)::before {{ background: {TEAL}; }}
.dashboard-component-chart-holder:has(.tlc-kpi--coral)::before {{ background: {CORAL}; }}
.dashboard-component-chart-holder:has(.tlc-kpi--orchid)::before {{ background: {ORCHID}; }}
.tlc-kpi {{ position: relative; display: flex; flex-direction: column; height: 100%; font-variant-numeric: tabular-nums; }}
/* accent bar along the top edge of each KPI card */
.dashboard-component-chart-holder:has(.tlc-kpi--indigo) {{ box-shadow: inset 0 4px 0 {INDIGO}, 0 1px 2px rgba(15, 23, 42, .06), 0 10px 30px -12px rgba(15, 23, 42, .18); }}
.dashboard-component-chart-holder:has(.tlc-kpi--teal) {{ box-shadow: inset 0 4px 0 {TEAL}, 0 1px 2px rgba(15, 23, 42, .06), 0 10px 30px -12px rgba(15, 23, 42, .18); }}
.dashboard-component-chart-holder:has(.tlc-kpi--coral) {{ box-shadow: inset 0 4px 0 {CORAL}, 0 1px 2px rgba(15, 23, 42, .06), 0 10px 30px -12px rgba(15, 23, 42, .18); }}
.dashboard-component-chart-holder:has(.tlc-kpi--orchid) {{ box-shadow: inset 0 4px 0 {ORCHID}, 0 1px 2px rgba(15, 23, 42, .06), 0 10px 30px -12px rgba(15, 23, 42, .18); }}
.tlc-kpi--indigo {{ --bp-accent: {INDIGO}; --bp-tint: rgba(99, 102, 241, .14); }}
.tlc-kpi--teal   {{ --bp-accent: {TEAL};   --bp-tint: rgba(20, 184, 166, .14); }}
.tlc-kpi--coral  {{ --bp-accent: {CORAL};  --bp-tint: rgba(244, 63, 94, .13); }}
.tlc-kpi--orchid {{ --bp-accent: {ORCHID}; --bp-tint: rgba(217, 70, 239, .13); }}
.tlc-kpi__head {{ display: flex; align-items: center; gap: 10px; margin-bottom: 12px; }}
.tlc-kpi__label {{ font-size: 12px; font-weight: 700; letter-spacing: .02em; opacity: .65; }}
.tlc-kpi__value {{
  font-family: {DISPLAY_FONT}; font-size: 34px; font-weight: 700; letter-spacing: -.03em; line-height: 1.1;
}}
.tlc-kpi__caption {{ font-size: 12px; opacity: .55; margin-top: 4px; }}
.tlc-kpi__foot {{
  display: flex; justify-content: space-between; gap: 8px; margin-top: auto; padding: 8px 12px;
  border-radius: 10px; background: var(--bp-tint); font-size: 12px;
}}
.tlc-kpi__foot span {{ opacity: .8; white-space: nowrap; }}
.tlc-kpi__foot b {{ font-family: {DISPLAY_FONT}; font-weight: 600; opacity: 1; }}
.tlc-ico {{
  width: 34px; height: 34px; flex: none; border-radius: 10px; position: relative;
  background: var(--bp-tint);
}}
.tlc-ico::after {{
  content: ""; position: absolute; inset: 8px; background-color: var(--bp-accent);
  -webkit-mask-size: contain; mask-size: contain; -webkit-mask-repeat: no-repeat; mask-repeat: no-repeat;
  -webkit-mask-image: var(--bp-icon); mask-image: var(--bp-icon);
}}
{_icon_css}
.tlc-badge {{
  margin-left: auto; padding: 2px 9px; border-radius: 999px; font-size: 11px; font-weight: 700; white-space: nowrap;
}}
.tlc-badge--up {{ color: #059669; background: rgba(16, 185, 129, .14); }}
.tlc-badge--down {{ color: #E11D48; background: rgba(244, 63, 94, .13); }}
.tlc-badge--flat {{ color: {SLATE}; background: rgba(148, 163, 184, .14); }}

/* Peak Hours (Handlebars): the template draws its own title, so only the
   chart menu is kept, floated over the top-right corner */
[data-test-chart-name="Peak Hours - Trips by Pickup Hour"] .chart-slice {{ position: relative; }}
[data-test-chart-name="Peak Hours - Trips by Pickup Hour"] [data-test="slice-header"] {{
  position: absolute; top: 24px; right: 0; z-index: 2;
}}
[data-test-chart-name="Peak Hours - Trips by Pickup Hour"] [data-test="slice-header"] .header-title {{ display: none; }}
.tlc-peak {{ display: flex; flex-direction: column; height: 100%; font-variant-numeric: tabular-nums; }}
.tlc-peak__head {{ display: flex; align-items: center; gap: 10px; padding-right: 36px; }}
.tlc-peak__title {{ font-family: {DISPLAY_FONT}; font-size: 16px; font-weight: 600; letter-spacing: -.015em; }}
.tlc-peak__sub {{ font-size: 12px; font-weight: 500; opacity: .55; margin: 3px 0 14px; }}
.tlc-tag {{
  padding: 2px 10px; border-radius: 999px; font-size: 11px; font-weight: 700; letter-spacing: .04em;
  color: #fff; background: {CORAL};
}}
.tlc-peak__plot {{ flex: 1; min-height: 120px; display: flex; align-items: stretch; gap: 5px; }}
.tlc-peak__col {{ flex: 1; display: flex; flex-direction: column; justify-content: flex-end; min-width: 0; }}
.tlc-peak__bar {{ border-radius: 999px 999px 4px 4px; min-height: 4px; transition: filter .15s; }}
.tlc-peak__col:hover .tlc-peak__bar {{ filter: brightness(1.15); }}
.tlc-peak__x {{ margin-top: 6px; font-size: 11px; text-align: center; opacity: .55; }}
.tlc-peak__x.is-peak {{ color: {CORAL}; font-weight: 700; opacity: 1; }}
.tlc-band-b1 {{ background: #C7D2FE; }}
.tlc-band-b2 {{ background: #A5B4FC; }}
.tlc-band-b3 {{ background: #818CF8; }}
.tlc-band-b4 {{ background: #6366F1; }}
.tlc-band-b5 {{ background: #4F46E5; }}
.tlc-band-b6 {{ background: #3730A3; }}
.tlc-band-peak {{ background: linear-gradient(180deg, #FB7185, {CORAL}); }}
{_bar_heights}
.tlc-peak__foot {{
  display: flex; justify-content: space-between; margin-top: 12px; padding: 8px 12px;
  border-radius: 10px; background: rgba(99, 102, 241, .10); font-size: 12px;
}}
.tlc-peak__max {{ color: {CORAL}; font-weight: 700; }}

/* header card: gradient banner */
.dashboard-markdown:has(.tlc-hero) {{
  background: linear-gradient(115deg, #0F766E 0%, #4338CA 70%, #6D28D9 100%) !important;
}}
.dashboard-markdown:has(.tlc-hero) * {{ background-color: transparent !important; }}
.tlc-hero {{ padding: 10px 8px; color: #fff; }}
.tlc-hero__title {{
  font-family: {DISPLAY_FONT}; font-size: 22px; font-weight: 700; letter-spacing: -.025em; margin-bottom: 10px; color: #fff;
}}
.tlc-hero__chips {{ margin-bottom: 10px; }}
.tlc-hero__text {{ font-size: 13px; color: rgba(255, 255, 255, .82); margin: 0; max-width: 1100px; }}
.tlc-hero__text b {{ color: #fff; }}
.tlc-hero code {{
  font-family: 'IBM Plex Mono', monospace; font-size: 12px; padding: 1px 6px; border-radius: 6px;
  color: #fff; background: rgba(255, 255, 255, .16) !important;
}}
.tlc-chip {{
  display: inline-block; margin: 0 6px 0 0; padding: 3px 11px; border-radius: 999px;
  font-size: 11px; font-weight: 700; letter-spacing: .04em; text-transform: uppercase; vertical-align: middle;
  color: #fff; background: rgba(255, 255, 255, .14) !important; border: 1px solid rgba(255, 255, 255, .22);
}}
.tlc-chip--sky {{ text-transform: none; margin-left: 8px; font-family: 'IBM Plex Mono', monospace; font-weight: 500; }}
.tlc-chip--green {{ color: #0F172A; background: #5EEAD4 !important; border-color: #5EEAD4; }}

/* tables: soft headers, tabular figures, status pills, payment dots */
.dashboard-component-chart-holder table th {{
  font-size: 11px; text-transform: uppercase; letter-spacing: .06em; font-weight: 700; opacity: .75;
}}
.dashboard-component-chart-holder table td {{ font-size: 13px; font-variant-numeric: tabular-nums; }}
[data-test-chart-name^="ETL Pipeline Runs"] td {{
  white-space: nowrap; max-width: 220px; overflow: hidden; text-overflow: ellipsis;
}}
.tlc-pill {{
  display: inline-block; padding: 0 10px; border-radius: 999px; font-size: 11px; font-weight: 700; line-height: 20px;
}}
.tlc-pill--success {{ color: #059669; background: rgba(16, 185, 129, .14); }}
.tlc-pill--failed {{ color: #E11D48; background: rgba(244, 63, 94, .13); }}
.tlc-pill--running {{ color: {INDIGO}; background: rgba(99, 102, 241, .14); }}
.tlc-dot {{ display: inline-block; width: 10px; height: 10px; border-radius: 3px; margin-right: 8px; background: {SLATE}; }}
.tlc-dot--credit-card {{ background: {INDIGO}; }}
.tlc-dot--cash {{ background: {TEAL}; }}
.tlc-dot--flex-fare {{ background: {CORAL}; }}
.tlc-dot--no-charge {{ background: {SLATE_DARK}; }}
"""

# Chart subtitles. Superset 6.1 does not render "expanded" chart descriptions on
# dashboards (the front end reads description_markdown, the API sends
# description_markeddown), so the subtitles are drawn from CSS instead.
SUBTITLE_CSS = "".join(
    f'[data-test-chart-name="{title}"] .header-title::after {{ content: "{subtitle}"; }}\n'
    for _, title, subtitle, _, _ in CHARTS if subtitle
)

# Fixed series colours, so a category has the same colour on every chart.
LABEL_COLORS = {
    "Credit Card": INDIGO, "Cash": TEAL, "Flex Fare": CORAL, "Dispute": SLATE, "No Charge": SLATE_DARK,
    "Unknown": "#CBD5E1", "Voided Trip": "#475569",
    "Trips": INDIGO, "trips": INDIGO, "Avg Fare per Mile": TEAL, "fare_per_mile": TEAL,
}


def chart_yaml(key: str, title: str, subtitle: str | None, dataset: str, params: dict, chart_id: int) -> dict:
    return {
        "slice_name": title, "description": subtitle, "certified_by": None, "certification_details": None,
        "viz_type": params["viz_type"],
        "params": {**params, "color_scheme": "boroughPulse", "datasource": f"{chart_id}__table",
                   "slice_id": chart_id},
        "query_context": None, "cache_timeout": None, "uuid": uid("chart", key),
        "version": VERSION, "dataset_uuid": uid("dataset", dataset),
    }


def select_filter(filter_id: str, name: str, description: str, dataset: str, column: str,
                  excluded: list[int]) -> dict:
    return {
        "id": filter_id, "name": name, "filterType": "filter_select", "type": "NATIVE_FILTER",
        "description": description,
        "targets": [{"datasetUuid": uid("dataset", dataset), "column": {"name": column}}],
        "controlValues": {"enableEmptyFilter": False, "defaultToFirstItem": False, "multiSelect": True,
                          "searchAllOptions": False, "inverseSelection": False, "sortAscending": True},
        "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
        "cascadeParentIds": [],
        "scope": {"rootPath": ["ROOT_ID"], "excluded": excluded},
    }


def dashboard_yaml(chart_ids: dict[str, int], titles: dict[str, str]) -> dict:
    position: dict = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "NYC Taxi - Trip Analytics"}},
    }
    rows = [[("__intro__", 12, 21)], *LAYOUT]
    for r, row in enumerate(rows):
        row_id = f"ROW-{r}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                            "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for key, width, height in row:
            parents = ["ROOT_ID", "GRID_ID", row_id]
            if key == "__intro__":
                node_id = "MARKDOWN-intro"
                position[node_id] = {"type": "MARKDOWN", "id": node_id, "children": [], "parents": parents,
                                     "meta": {"width": width, "height": height, "code": INTRO_MARKDOWN}}
            else:
                node_id = f"CHART-{chart_ids[key]}"
                position[node_id] = {"type": "CHART", "id": node_id, "children": [], "parents": parents,
                                     "meta": {"width": width, "height": height, "chartId": chart_ids[key],
                                              "sliceName": titles[key], "uuid": uid("chart", key)}}
            position[row_id]["children"].append(node_id)

    def all_but(*keys: str) -> list[int]:
        return [cid for key, cid in chart_ids.items() if key not in keys]

    payment_charts = ("Revenue by Payment Type", "Revenue by Payment Type - Detail")
    filters = [
        select_filter("NATIVE_FILTER-month", "Month", "Calendar month of pickup",
                      "mv_daily_trip_summary", "year_month", [chart_ids["ETL Pipeline Runs"]]),
        select_filter("NATIVE_FILTER-payment", "Payment Mode", "Applies to the payment-type charts",
                      "mv_revenue_by_payment_type", "payment_type_name", all_but(*payment_charts)),
        select_filter("NATIVE_FILTER-borough", "Pickup Borough", "Applies to the borough chart",
                      "mv_fare_per_mile_by_borough", "pickup_borough",
                      all_but("Avg Fare per Mile by Pickup Borough")),
    ]
    return {
        "dashboard_title": "NYC Taxi - Trip Analytics",
        "description": None, "css": DASHBOARD_CSS + SUBTITLE_CSS, "slug": "nyc-taxi", "certified_by": None,
        "certification_details": None, "published": True, "uuid": uid("dashboard", "nyc-taxi"),
        "position": position,
        "metadata": {
            "color_scheme": "boroughPulse", "refresh_frequency": 0,
            "expanded_slices": {},
            "label_colors": LABEL_COLORS, "shared_label_colors": [], "timed_refresh_immune_slices": [],
            "cross_filters_enabled": True, "default_filters": "{}", "chart_configuration": {},
            "native_filter_configuration": filters,
        },
        "version": VERSION,
    }


def build(output: str) -> None:
    root = "nyc_taxi_dashboard"
    chart_ids = {key: i for i, (key, *_) in enumerate(CHARTS, start=1)}
    titles = {key: title for key, title, *_ in CHARTS}
    files = {
        "metadata.yaml": {"version": VERSION, "type": "Dashboard",
                          "timestamp": datetime.now(timezone.utc).isoformat()},
        "databases/nyc_taxi_warehouse.yaml": DATABASE,
        "dashboards/nyc_taxi.yaml": dashboard_yaml(chart_ids, titles),
    }
    for table, spec in DATASETS.items():
        files[f"datasets/nyc_taxi_warehouse/{table}.yaml"] = dataset_yaml(table, spec)
    for key, title, subtitle, dataset, params in CHARTS:
        slug = "".join(c if c.isalnum() else "_" for c in key).strip("_")
        files[f"charts/{slug}_{chart_ids[key]}.yaml"] = chart_yaml(key, title, subtitle, dataset, params,
                                                                     chart_ids[key])

    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as bundle:
        for path, content in files.items():
            bundle.writestr(f"{root}/{path}", yaml.safe_dump(content, sort_keys=False, allow_unicode=True))
    print(f"wrote {output} ({len(files)} files)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    build(parser.parse_args().output)
