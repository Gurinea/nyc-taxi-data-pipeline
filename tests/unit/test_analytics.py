from __future__ import annotations

from datetime import datetime

import pytest

from nyc_taxi.analytics import (
    calculate_rideshare_economics,
    classify_trip_length,
    floor_time_window,
    motif_proxy_note,
)
from nyc_taxi.config import AnalyticsConfig


CONFIG = AnalyticsConfig()


@pytest.mark.parametrize(
    ("distance", "expected"),
    [(None, "unknown"), (-1.0, "unknown"), (2.0, "short"), (2.01, "medium"), (10.0, "medium"), (10.01, "long")],
)
def test_trip_length_boundaries(distance: float | None, expected: str) -> None:
    assert classify_trip_length(distance, CONFIG) == expected


def test_fifteen_minute_window() -> None:
    value = datetime(2016, 1, 1, 14, 29, 59)
    assert floor_time_window(value, 15) == datetime(2016, 1, 1, 14, 15)


def test_rideshare_economics_uses_assignment_constraints() -> None:
    result = calculate_rideshare_economics(
        total_trips=1000,
        candidate_trips=100,
        savings_per_avoided_trip=5,
        config=CONFIG,
    )
    assert result.capped_potential_trips == 50
    assert result.accepted_passengers == 15
    assert result.individual_passengers == 35
    assert result.avoided_rides == 7.5
    assert result.net_effect == 32.5
    assert result.break_even_savings == pytest.approx(2 / 3)


def test_proxy_note_does_not_claim_observed_motives() -> None:
    note = motif_proxy_note().lower()
    assert "не доказывает" in note
