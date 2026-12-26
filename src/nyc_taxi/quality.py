"""Pure quality rules used by tests and mirrored by Spark expressions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from math import isfinite
from typing import Any, Mapping

from nyc_taxi.config import QualityConfig


class QualityGateError(RuntimeError):
    """Raised when a run must not be published."""


@dataclass(frozen=True)
class QualitySummary:
    raw_rows: int
    valid_rows: int
    rejected_rows: int
    duplicate_rows: int
    observed_years: tuple[int, ...]
    output_duplicate_keys: int = 0

    @property
    def rejected_ratio(self) -> float:
        if self.raw_rows == 0:
            return 1.0
        return (self.rejected_rows + self.duplicate_rows) / self.raw_rows


def quality_reasons(record: Mapping[str, Any], rules: QualityConfig) -> tuple[str, ...]:
    reasons: list[str] = []
    pickup = _as_datetime(record.get("pickup_datetime"))
    dropoff = _as_datetime(record.get("dropoff_datetime"))

    if pickup is None:
        reasons.append("missing_pickup_datetime")
    if dropoff is None:
        reasons.append("missing_dropoff_datetime")
    if pickup is not None and not rules.min_year <= pickup.year <= rules.max_year:
        reasons.append("pickup_year_out_of_range")

    duration_hours: float | None = None
    if pickup is not None and dropoff is not None:
        duration_hours = (dropoff - pickup).total_seconds() / 3600
        if duration_hours <= 0:
            reasons.append("non_positive_duration")
        elif duration_hours > rules.max_duration_hours:
            reasons.append("duration_too_large")

    distance = _as_float(record.get("trip_distance"))
    if distance is None:
        reasons.append("missing_trip_distance")
    elif distance < 0:
        reasons.append("negative_trip_distance")
    elif distance > rules.max_distance_miles:
        reasons.append("trip_distance_too_large")

    if distance is not None and duration_hours is not None and duration_hours > 0:
        if distance / duration_hours > rules.max_speed_mph:
            reasons.append("speed_too_large")

    passengers = _as_int(record.get("passenger_count"))
    if passengers is None and rules.require_passenger_count:
        reasons.append("missing_passenger_count")
    elif passengers is not None and not (
        rules.min_passenger_count <= passengers <= rules.max_passenger_count
    ):
        reasons.append("passenger_count_out_of_range")

    for field in ("pickup_zone_id", "dropoff_zone_id"):
        zone_id = _as_int(record.get(field))
        if zone_id is None or zone_id <= 0:
            reasons.append(f"invalid_{field}")

    total_amount = _as_float(record.get("total_amount"))
    if total_amount is None:
        reasons.append("missing_total_amount")
    elif total_amount < 0:
        reasons.append("negative_total_amount")

    return tuple(reasons)


def assert_publishable(
    summary: QualitySummary,
    rules: QualityConfig,
    *,
    run_mode: str,
) -> None:
    errors: list[str] = []
    if summary.raw_rows <= 0:
        errors.append("source is empty")
    if summary.valid_rows <= 0:
        errors.append("valid result is empty")
    if summary.output_duplicate_keys > 0:
        errors.append(f"output contains {summary.output_duplicate_keys} duplicate trip keys")
    if summary.rejected_ratio > rules.max_rejected_ratio:
        errors.append(
            f"rejected ratio {summary.rejected_ratio:.4f} exceeds "
            f"{rules.max_rejected_ratio:.4f}"
        )
    if run_mode == "full":
        missing_years = sorted(set(rules.expected_years) - set(summary.observed_years))
        if missing_years:
            errors.append("missing years: " + ", ".join(map(str, missing_years)))
    if errors:
        raise QualityGateError("; ".join(errors))


def _as_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    return None


def _as_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if isfinite(result) else None


def _as_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None
