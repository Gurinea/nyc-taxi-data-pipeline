from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from nyc_taxi.config import ConfigError, find_placeholders, load_config, render_placeholders


ROOT = Path(__file__).resolve().parents[2]


def test_project_config_contract() -> None:
    config = load_config(str(ROOT / "config" / "project.yaml"))
    assert config.quality.expected_years == tuple(range(2009, 2017))
    assert config.spark.expected_full_file_count == 800
    assert config.spark.sample_file_count == 8
    assert config.analytics.short_trip_max_miles == 2.0
    assert config.analytics.long_trip_min_miles == 10.0
    assert find_placeholders(config) == {
        "RAW_BUCKET",
        "WORK_BUCKET",
        "CLICKHOUSE_HOST",
        "CLICKHOUSE_SECRET_ID",
    }


def test_rendered_config_has_no_placeholders() -> None:
    text = (ROOT / "config" / "project.yaml").read_text(encoding="utf-8")
    rendered = render_placeholders(
        text,
        {
            "RAW_BUCKET": "raw-example",
            "WORK_BUCKET": "work-example",
            "CLICKHOUSE_HOST": "example.mdb.yandexcloud.net",
            "CLICKHOUSE_SECRET_ID": "secret-id",
        },
    )
    assert "${" not in rendered


def test_invalid_window_is_rejected() -> None:
    config = load_config(str(ROOT / "config" / "project.yaml"))
    invalid = replace(
        config,
        analytics=replace(config.analytics, rideshare_window_minutes=7),
    )
    with pytest.raises(ConfigError, match="divide 60"):
        invalid.validate()
