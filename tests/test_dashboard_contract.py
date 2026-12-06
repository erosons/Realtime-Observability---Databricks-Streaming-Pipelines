"""Contracts for portable AI/BI dashboard deployment."""

from __future__ import annotations

import json
import re
from pathlib import Path


BUNDLE_ROOT = Path(__file__).resolve().parents[1]
DASHBOARD_PATH = (
    BUNDLE_ROOT / "src" / "dashboards" / "realtime_observability.lvdash.json"
)
RESOURCE_PATH = BUNDLE_ROOT / "resources" / "realtime_observability_dashboard.yml"
BUNDLE_CONFIG_PATH = BUNDLE_ROOT / "databricks.yml"
ALERT_PATHS = sorted((BUNDLE_ROOT / "resources" / "alerts").glob("*.yml"))


def _widgets():
    dashboard = json.loads(DASHBOARD_PATH.read_text())
    return [item["widget"] for page in dashboard["pages"] for item in page["layout"]]


def test_dashboard_queries_use_dataset_defaults():
    dashboard = json.loads(DASHBOARD_PATH.read_text())
    queries = "\n".join(
        "".join(dataset["queryLines"]) for dataset in dashboard["datasets"]
    )

    assert "${var." not in queries
    assert "example_" not in queries


def test_dashboard_resource_sets_catalog_and_schsample_defaults():
    resource = RESOURCE_PATH.read_text()

    assert "dataset_catalog: ${var.catalog}" in resource
    assert "dataset_schema: ${var.schema}" in resource


def test_widget_versions_match_supported_contract():
    expected_versions = {
        "counter": 2,
        "table": 2,
        "filter-multi-select": 2,
        "line": 3,
    }

    for widget in _widgets():
        spec = widget["spec"]
        assert spec["version"] == expected_versions[spec["widgetType"]]


def test_filters_do_not_reference_internal_associativity_columns():
    filter_queries = [
        query
        for widget in _widgets()
        if widget["spec"]["widgetType"].startswith("filter-")
        for query in widget["queries"]
    ]

    assert "associative_filter_predicate_group" not in json.dumps(filter_queries)


def test_default_alert_subscription_uses_example_recipient():
    bundle_config = BUNDLE_CONFIG_PATH.read_text()

    assert "user_email: alerts@example.com" in bundle_config
    assert "other@example.com" not in bundle_config


def test_alert_empty_results_use_supported_error_state():
    states = [
        state
        for path in ALERT_PATHS
        for state in re.findall(r"empty_result_state:\s+(\w+)", path.read_text())
    ]

    assert len(states) == 4
    assert set(states) == {"ERROR"}


def test_alert_display_names_are_valid_workspace_item_names():
    display_name_lines = [
        line.strip()
        for path in ALERT_PATHS
        for line in path.read_text().splitlines()
        if line.strip().startswith("display_name:")
    ]

    assert len(display_name_lines) == 4
    assert all("/" not in line for line in display_name_lines)
