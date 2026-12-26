"""Pure analytical definitions and the ridesharing business model."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from math import isfinite

from nyc_taxi.config import AnalyticsConfig


@dataclass(frozen=True)
class RideshareEconomics:
    total_trips: float
    data_candidate_trips: float
    capped_potential_trips: float
    accepted_passengers: float
    individual_passengers: float
    avoided_rides: float
    discount_cost: float
    surcharge_revenue: float
    operational_savings: float
    net_effect: float
    break_even_savings: float

    def as_dict(self) -> dict[str, float]:
        return asdict(self)


def classify_trip_length(distance_miles: float | None, config: AnalyticsConfig) -> str:
    if distance_miles is None or not isfinite(distance_miles) or distance_miles < 0:
        return "unknown"
    if distance_miles <= config.short_trip_max_miles:
        return "short"
    if distance_miles > config.long_trip_min_miles:
        return "long"
    return "medium"


def floor_time_window(value: datetime, minutes: int) -> datetime:
    if minutes <= 0 or 60 % minutes != 0:
        raise ValueError("Window length must be a positive divisor of 60")
    floored = value.replace(second=0, microsecond=0, minute=(value.minute // minutes) * minutes)
    return floored


def next_time_window(value: datetime, minutes: int) -> datetime:
    return floor_time_window(value, minutes) + timedelta(minutes=minutes)


def calculate_rideshare_economics(
    *,
    total_trips: float,
    candidate_trips: float,
    savings_per_avoided_trip: float,
    config: AnalyticsConfig,
) -> RideshareEconomics:
    for name, value in {
        "total_trips": total_trips,
        "candidate_trips": candidate_trips,
        "savings_per_avoided_trip": savings_per_avoided_trip,
    }.items():
        if not isfinite(value) or value < 0:
            raise ValueError(f"{name} must be a finite non-negative number")

    capped_potential = min(candidate_trips, total_trips * config.potential_share)
    accepted = capped_potential * config.acceptance_share
    individual = capped_potential - accepted
    avoided_rides = accepted / 2.0
    discount_cost = accepted * config.group_discount_usd
    surcharge_revenue = individual * config.individual_surcharge_usd
    operational_savings = avoided_rides * savings_per_avoided_trip
    net_effect = operational_savings + surcharge_revenue - discount_cost
    if avoided_rides == 0:
        break_even = 0.0
    else:
        break_even = max(0.0, (discount_cost - surcharge_revenue) / avoided_rides)

    return RideshareEconomics(
        total_trips=total_trips,
        data_candidate_trips=candidate_trips,
        capped_potential_trips=capped_potential,
        accepted_passengers=accepted,
        individual_passengers=individual,
        avoided_rides=avoided_rides,
        discount_cost=discount_cost,
        surcharge_revenue=surcharge_revenue,
        operational_savings=operational_savings,
        net_effect=net_effect,
        break_even_savings=break_even,
    )


def motif_proxy_note() -> str:
    return (
        "Показатель является интерпретацией временных, географических и платёжных "
        "признаков и не доказывает фактический мотив пассажира."
    )
