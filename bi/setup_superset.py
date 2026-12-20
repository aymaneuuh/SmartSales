import json
import os

from flask import g
from sqlalchemy.engine import URL
from superset.app import create_app
from superset.extensions import appbuilder, db


DASHBOARD_CSS = """
.dashboard-content {
    --smartsales-rule: color-mix(in srgb, currentColor 13%, transparent);
}
.dashboard-content .grid-row:has(a[href^="/superset/dashboard/smartsales-"]) {
    margin-bottom: 12px;
}
.dashboard-content div:has(> h2):has(> p a[href^="/superset/dashboard/smartsales-"]) {
    box-sizing: border-box;
    min-height: 158px;
    padding: 25px clamp(20px, 4vw, 44px);
    overflow: hidden;
    border: 1px solid #395368;
    border-radius: 18px;
    color: #eef8ff;
    background:
        radial-gradient(ellipse at 86% -65%, #447968 0%, transparent 66%),
        repeating-linear-gradient(116deg, transparent 0 43px, #a6ffd40d 44px 45px),
        linear-gradient(112deg, #10202f, #193e44);
}
.dashboard-content div:has(> p a[href^="/superset/dashboard/smartsales-"]) > h2 {
    margin: 0 0 6px;
    color: #f6fdff;
    font-family: "Geist", "Segoe UI", sans-serif;
    font-size: clamp(26px, 4.5vw, 44px);
    font-weight: 680;
    line-height: 1.1;
    letter-spacing: -.045em;
}
.dashboard-content div:has(> h2) > p:has(+ p a[href^="/superset/dashboard/smartsales-"]) {
    margin: 0 0 14px;
    color: #c5dddf;
    font-size: 14px;
}
.dashboard-content p:has(a[href^="/superset/dashboard/smartsales-"]) {
    margin: 0;
}
.dashboard-content p a[href^="/superset/dashboard/smartsales-"] {
    display: inline-block;
    padding: 6px 12px;
    border: 1px solid #90cbb47a;
    border-radius: 8px;
    background: #9fe1c625;
    color: #e6fff4;
    font-size: 13px;
    font-weight: 650;
    text-decoration: none;
}
.dashboard-content p a[href^="/superset/dashboard/smartsales-"]:hover,
.dashboard-content p a[href^="/superset/dashboard/smartsales-"]:focus-visible {
    background: #baf4dd;
    color: #14302b;
}
.dashboard-content .dashboard-component-chart-holder {
    border-radius: 16px;
    border: 1px solid var(--smartsales-rule);
    box-shadow: 0 4px 18px #111d2c12;
}
.dashboard-content .dashboard-component-chart-holder:has(.big_number_total) {
    border-top: 3px solid #54a68c;
    background-image: linear-gradient(115deg, #53ad991d, transparent 72%);
}
.dashboard-content .dragdroppable-column:nth-child(2) .dashboard-component-chart-holder:has(.big_number_total) {
    border-top-color: #6396ce;
    background-image: linear-gradient(115deg, #6396ce22, transparent 72%);
}
.dashboard-content .dragdroppable-column:nth-child(3) .dashboard-component-chart-holder:has(.big_number_total) {
    border-top-color: #c79a65;
    background-image: linear-gradient(115deg, #c79a6522, transparent 72%);
}
.dashboard-content .header-title {
    font-weight: 680;
}
.dashboard-content .big_number_total .header-line {
    font-family: "Geist", "Segoe UI", sans-serif;
    font-size: clamp(27px, 4vw, 48px) !important;
    font-weight: 700;
    font-variant-numeric: tabular-nums;
    letter-spacing: -.045em;
}
.dashboard-content .dashboard-component-chart-holder table thead th {
    background: color-mix(in srgb, currentColor 6%, transparent);
}
.dashboard-content .dashboard-component-chart-holder table tbody tr:nth-child(even) {
    background: color-mix(in srgb, currentColor 3%, transparent);
}
.dashboard-content .grid-row:has(.big_number_total) [data-test-viz-type="table"] thead,
.dashboard-content .grid-row:has(.big_number_total) [data-test-viz-type="table"] .dt-controls {
    display: none;
}
.dashboard-content .grid-row:has(.big_number_total) [data-test-viz-type="table"] div:has(> table) {
    visibility: visible !important;
}
.dashboard-content .grid-row:has(.big_number_total) [data-test-viz-type="table"] .header-controls .anticon-warning {
    display: none;
}
.dashboard-content .grid-row:has(.big_number_total) [data-test-viz-type="table"] tbody td {
    padding: 6px 0;
    border: 0;
    font-size: clamp(21px, 3.8vw, 44px);
    font-weight: 700;
    font-variant-numeric: tabular-nums;
    letter-spacing: -.045em;
}
.dashboard-content [data-test-viz-type="echarts_timeseries_bar"] .header-controls .anticon-warning {
    display: none;
}
@media (max-width: 850px) {
    .dashboard-content .grid-row:has([data-test-viz-type="echarts_timeseries_line"]) {
        flex-wrap: wrap;
    }
    .dashboard-content .grid-row:has([data-test-viz-type="echarts_timeseries_line"]) > .dragdroppable-column {
        flex-basis: 100%;
        width: 100% !important;
        margin-right: 0;
    }
    .dashboard-content .grid-row:has([data-test-viz-type="echarts_timeseries_line"]) > .dragdroppable-column > .resizable-container {
        width: 100% !important;
    }
}
""".strip()

SALES_INTRO = (
    "## Suivi des ventes\n\n"
    "Chiffre d’affaires, volumes vendus et retours par période.\n\n"
    "[Voir les prévisions →](/superset/dashboard/smartsales-previsions/)"
)
FORECAST_INTRO = (
    "## Prévisions de vente\n\n"
    "Simulation sur des ventes historiques. Quantités arrondies à l’article.\n\n"
    "[Voir les ventes →](/superset/dashboard/smartsales-ventes/)"
)
FORECAST_PREVIOUS_CHARTS = {
    "Articles que l’on prévoit de vendre": "Unités prévues",
    "Date des ventes estimées": "Produits couverts",
    "Produits en tête des ventes estimées": "Produits les plus demandés demain",
    "Prévisions par produit": "Prévision du lendemain par produit",
}


def get_admin():
    security = appbuilder.sm
    admin = security.find_user(username="admin")
    if admin is None:
        admin = security.add_user(
            "admin", "SmartSales", "Admin", "admin@smartsales.local",
            security.find_role("Admin"), password=os.environ["SMARTSALES_BI_ADMIN_PASSWORD"],
        )
    if not admin:
        raise RuntimeError("Could not create the SmartSales administrator")
    return admin


def get_dataset(database, name, date_column, admin):
    from superset.connectors.sqla.models import SqlaTable

    dataset = db.session.query(SqlaTable).filter_by(
        database_id=database.id, schema="analytics", table_name=name,
    ).one_or_none()
    if dataset is None:
        dataset = SqlaTable(database=database, schema="analytics", table_name=name, owners=[admin])
        db.session.add(dataset)
        # Superset merges the dataset during metadata loading. Give it a row ID first.
        db.session.flush()
    if not dataset.columns:
        dataset.main_dttm_col = date_column
        dataset.fetch_metadata()
        db.session.flush()
    return dataset


def number(title, dataset, metric, number_format):
    return title, dataset, "big_number_total", {
        "metric": metric, "y_axis_format": number_format,
    }


def table(title, dataset, columns, sort_column, formats, row_limit):
    return title, dataset, "table", {
        "query_mode": "raw", "all_columns": columns, "row_limit": row_limit, "page_length": 10,
        "order_by_cols": [json.dumps([sort_column, False])], "emit_filter": False,
        "column_config": formats,
    }


def bar_chart(title, dataset, axis, metric, limit, number_format, axis_margin):
    metric_label = metric if isinstance(metric, str) else metric["label"]
    return title, dataset, "echarts_timeseries_bar", {
        "x_axis": axis, "metrics": [metric], "groupby": [], "orientation": "horizontal",
        "row_limit": limit, "order_desc": True, "x_axis_sort": metric_label, "x_axis_sort_asc": True,
        "show_legend": False, "show_value": True, "y_axis_format": number_format,
        "y_axis_title_margin": axis_margin, "color_scheme": "supersetColors", "emit_filter": False,
    }


def manager_sales_rows(sales):
    return [
        [number("Chiffre d'affaires net (£)", sales, "net_sales_gbp", ",.0f"),
         number("Unités vendues", sales, "units_sold", ",.0f"),
         number("Unités retournées ou annulées", sales, "units_returned", ",.0f")],
        [("Chiffre d’affaires par mois", sales, "echarts_timeseries_line", {
            "x_axis": "sale_date", "time_grain_sqla": "P1M", "x_axis_time_format": "%m/%Y",
            "metrics": ["net_sales_gbp"], "groupby": [], "row_limit": 500,
            "x_axis_sort_asc": True, "y_axis_format": ".2s", "show_legend": False,
            "color_scheme": "supersetColors", "emit_filter": False,
        }), bar_chart("Chiffre d’affaires par pays · Top 5", sales, "country", "net_sales_gbp", 5, ".2s", 105)],
        [table("Détail des ventes", sales,
               ["sale_date", "stock_code", "country", "net_sales_gbp", "units_sold", "units_returned"],
               "sale_date", {
                   "sale_date": {"customColumnName": "Date", "d3TimeFormat": "%d/%m/%Y"},
                   "stock_code": {"customColumnName": "Référence produit"},
                   "country": {"customColumnName": "Pays"},
                   "net_sales_gbp": {"customColumnName": "Chiffre d’affaires net (£)", "d3NumberFormat": ",.2f"},
                   "units_sold": {"customColumnName": "Unités vendues", "d3NumberFormat": ",.0f"},
                   "units_returned": {"customColumnName": "Retours et annulations", "d3NumberFormat": ",.0f"},
               }, 1000)],
    ]


def manager_forecast_rows(forecast):
    def metric(label, sql, name):
        return {"expressionType": "SQL", "sqlExpression": sql, "label": label,
                "optionName": name, "hasCustomLabel": True}

    predicted = metric("Articles estimés", "SUM(model_units)", "metric_units_forecast")
    date_title = "Date des ventes estimées"
    return [
        [number("Articles que l’on prévoit de vendre", forecast, predicted, ".0f"),
         (date_title, forecast, "table", {
             "query_mode": "raw", "all_columns": ["target_date"], "row_limit": 1, "page_length": 1,
             "order_by_cols": [json.dumps(["target_date", False])], "emit_filter": False,
             "column_config": {"target_date": {"customColumnName": date_title, "d3TimeFormat": "%d/%m/%Y"}},
         })],
        [bar_chart("Produits en tête des ventes estimées", forecast, "product_label", predicted, 8, ".0f", 45)],
        [table("Prévisions par produit", forecast, ["product_name", "stock_code", "model_units"],
               "model_units", {
                   "product_name": {"customColumnName": "Produit"},
                   "stock_code": {"customColumnName": "Référence"},
                   "model_units": {"customColumnName": "Articles estimés", "d3NumberFormat": ".0f", "showCellBars": True},
               }, 10000)],
    ]


def dashboard_filter(key, label, dataset=None, column=None):
    return dataset, {
        "id": f"NATIVE_FILTER-{key}", "name": label, "type": "NATIVE_FILTER",
        "filterType": "filter_select" if column else "filter_time",
        "targets": [{"datasetId": dataset.id, "column": {"name": column}}] if column else [{}],
        "defaultDataMask": {"extraFormData": {}, "filterState": {}},
        "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
        "controlValues": {"searchAllOptions": True} if column == "product_label" else {},
        "cascadeParentIds": [], "description": "",
    }


def dashboard_position(title, rows, intro):
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": ["ROW-INTRO"], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}},
        "ROW-INTRO": {
            "id": "ROW-INTRO", "type": "ROW", "children": ["MARKDOWN-INTRO"],
            "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        "MARKDOWN-INTRO": {
            "id": "MARKDOWN-INTRO", "type": "MARKDOWN", "children": [],
            "parents": ["ROOT_ID", "GRID_ID", "ROW-INTRO"],
            "meta": {"code": intro, "width": 12, "height": 26},
        },
    }
    for index, row in enumerate(rows, 1):
        row_id = f"ROW-{index}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {
            "id": row_id, "type": "ROW", "children": [], "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for chart_id, chart_title, chart_uuid, viz_type in row:
            key = f"CHART-{chart_id}"
            position[row_id]["children"].append(key)
            height = 17 if len(row) > 1 and row[0][3] == "big_number_total" else 42
            position[key] = {
                "id": key, "type": "CHART", "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {"chartId": chart_id, "sliceName": chart_title, "uuid": chart_uuid,
                         "width": 12 // len(row), "height": height},
            }
    return position


def create_dashboard(slug, title, rows, filters, admin, intro):
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    dashboard = db.session.query(Dashboard).filter_by(slug=slug).first()
    metadata = json.loads(dashboard.json_metadata or "{}") if dashboard else {}
    if dashboard is None:
        dashboard = Dashboard(dashboard_title=title, slug=slug, published=True, owners=[admin])
    existing_charts = {chart.slice_name: chart for chart in dashboard.slices}
    previous_names = FORECAST_PREVIOUS_CHARTS if slug == "smartsales-previsions" else {}
    desired_titles = {chart_title for row in rows for chart_title, _, _, _ in row}
    if existing_charts.keys() == desired_titles and dashboard.css == DASHBOARD_CSS:
        return
    charts = []
    layout_rows = []
    for row in rows:
        layout_row = []
        layout_rows.append(layout_row)
        for chart_title, dataset, viz_type, options in row:
            params = {
                "datasource": f"{dataset.id}__table", "viz_type": viz_type,
                "granularity_sqla": dataset.main_dttm_col, "time_range": "No filter", "adhoc_filters": [],
                **options,
            }
            chart = existing_charts.get(chart_title) or existing_charts.get(previous_names.get(chart_title))
            if chart is None:
                chart = Slice(
                    slice_name=chart_title, datasource_id=dataset.id, datasource_type="table",
                    viz_type=viz_type, params=json.dumps(params), owners=[admin],
                )
                db.session.add(chart)
                db.session.flush()
            params["slice_id"] = chart.id
            chart.slice_name = chart_title
            chart.datasource_id = dataset.id
            chart.viz_type = viz_type
            chart.params = json.dumps(params)
            charts.append(chart)
            layout_row.append((chart.id, chart_title, str(chart.uuid), viz_type))
            for filter_dataset, config in filters:
                if filter_dataset is not None and filter_dataset.id != dataset.id:
                    config["scope"]["excluded"].append(chart.id)
    dashboard.position_json = json.dumps(dashboard_position(title, layout_rows, intro))
    dashboard.slices = charts
    dashboard.css = DASHBOARD_CSS
    metadata["native_filter_configuration"] = [config for _, config in filters]
    metadata.update(cross_filters_enabled=False, filter_bar_orientation="HORIZONTAL")
    dashboard.json_metadata = json.dumps(metadata)
    db.session.add(dashboard)


def main():
    # Superset sets up encrypted model fields when the app initializes.
    app = create_app()
    with app.test_request_context():
        from superset.connectors.sqla.models import SqlMetric
        from superset.models.core import Database

        admin = get_admin()
        g.user = admin
        database = db.session.query(Database).filter_by(database_name="SmartSales Gold").one_or_none()
        if database is None:
            database = Database(database_name="SmartSales Gold")
            db.session.add(database)
        uri = URL.create(
            "postgresql+psycopg2", username="smartsales_reader",
            password=os.environ["SMARTSALES_BI_READER_PASSWORD"], host="bi-postgres", database="smartsales",
        )
        database.set_sqlalchemy_uri(uri.render_as_string(hide_password=False))
        db.session.flush()

        sales = get_dataset(database, "sales_daily", "sale_date", admin)
        forecast = get_dataset(database, "sales_forecast", "target_date", admin)
        existing_metrics = {metric.metric_name for metric in sales.metrics}
        for column in ("net_sales_gbp", "units_sold", "units_returned"):
            if column not in existing_metrics:
                sales.metrics.append(SqlMetric(metric_name=column, expression=f"SUM({column})"))

        create_dashboard(
            "smartsales-ventes", "SmartSales · Ventes", manager_sales_rows(sales),
            [dashboard_filter("date", "Période"), dashboard_filter("pays", "Pays", sales, "country"),
             dashboard_filter("produit", "Référence produit", sales, "stock_code")], admin, SALES_INTRO,
        )

        create_dashboard(
            "smartsales-previsions", "SmartSales · Prévisions", manager_forecast_rows(forecast),
            [dashboard_filter("forecast-product", "Produit (nom ou référence)", forecast, "product_label")],
            admin, FORECAST_INTRO,
        )
        db.session.commit()
        print("SMARTSALES BI - connexion, jeux de données et tableaux de bord configurés", flush=True)


if __name__ == "__main__":
    main()
