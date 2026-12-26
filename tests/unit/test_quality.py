from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from nyc_taxi.config import QualityConfig
from nyc_taxi.quality import (
    QualityGateError,
    QualitySummary,
    assert_publishable,
    quality_reasons,
)


RULES = QualityConfig()


def valid_record() -> dict[str, object]:
    pickup = datetime(2015, 5, 1, 12, 0)
    return {
        "pickup_datetime": pickup,
        "dropoff_datetime": pickup + timedelta(minutes=20),
        "pickup_zone_id": 1,
        "dropoff_zone_id": 2,
        "passenger_count": 2,
        "trip_distance": 5.0,
        "total_amount": 20.0,
    }


def test_valid_record_has_no_quality_reasons() -> None:
    assert quality_reasons(valid_record(), RULES) == ()


def test_invalid_record_collects_all_reasons() -> None:
    record = valid_record()
    record.update(
        {
            "dropoff_datetime": record["pickup_datetime"],
            "pickup_zone_id": 0,
            "passenger_count": 20,
            "trip_distance": -1,
            "total_amount": None,
        }
    )
    reasons = quality_reasons(record, RULES)
    assert "non_positive_duration" in reasons
    assert "invalid_pickup_zone_id" in reasons
    assert "passenger_count_out_of_range" in reasons
    assert "negative_trip_distance" in reasons
    assert "missing_total_amount" in reasons


def test_missing_passenger_count_is_allowed_when_optional() -> None:
    record = valid_record()
    record["passenger_count"] = None
    assert "missing_passenger_count" not in quality_reasons(record, RULES)


def test_missing_passenger_count_can_be_required() -> None:
    record = valid_record()
    record["passenger_count"] = None
    strict_rules = QualityConfig(require_passenger_count=True)
    assert "missing_passenger_count" in quality_reasons(record, strict_rules)


def test_non_finite_numeric_values_are_rejected() -> None:
    record = valid_record()
    record.update({"trip_distance": float("nan"), "total_amount": float("inf")})
    reasons = quality_reasons(record, RULES)
    assert "missing_trip_distance" in reasons
    assert "missing_total_amount" in reasons


def test_full_run_requires_all_years() -> None:
    summary = QualitySummary(100, 95, 5, 0, (2015, 2016))
    with pytest.raises(QualityGateError, match="missing years"):
        assert_publishable(summary, RULES, run_mode="full")


def test_duplicate_output_keys_block_publication() -> None:
    summary = QualitySummary(
        100,
        100,
        0,
        0,
        tuple(range(2009, 2017)),
        output_duplicate_keys=1,
    )
    with pytest.raises(QualityGateError, match="duplicate trip keys"):
        assert_publishable(summary, RULES, run_mode="full")
