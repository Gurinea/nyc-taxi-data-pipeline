"""Canonical source schema and deterministic trip keys."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from decimal import Decimal
from typing import Any


class SchemaContractError(ValueError):
    """Raised when a source cannot be mapped to the canonical schema."""


CANONICAL_ALIASES: dict[str, tuple[str, ...]] = {
    "trip_id": ("trip_id", "id"),
    "pickup_datetime": (
        "pickup_datetime",
        "tpep_pickup_datetime",
        "lpep_pickup_datetime",
        "pickup_date_time",
    ),
    "dropoff_datetime": (
        "dropoff_datetime",
        "tpep_dropoff_datetime",
        "lpep_dropoff_datetime",
        "dropoff_date_time",
    ),
    "pickup_zone_id": (
        "pickup_taxizone_id",
        "pickup_zone_id",
        "pulocationid",
        "pickup_location_id",
    ),
    "dropoff_zone_id": (
        "dropoff_taxizone_id",
        "dropoff_zone_id",
        "dolocationid",
        "dropoff_location_id",
    ),
    "pickup_latitude": ("pickup_latitude", "pickup_lat"),
    "pickup_longitude": ("pickup_longitude", "pickup_long", "pickup_lon"),
    "dropoff_latitude": ("dropoff_latitude", "dropoff_lat"),
    "dropoff_longitude": ("dropoff_longitude", "dropoff_long", "dropoff_lon"),
    "passenger_count": ("passenger_count", "passengers"),
    "trip_distance": ("trip_distance", "distance"),
    "payment_type": ("payment_type", "payment_type_id", "payment"),
    "trip_type": ("trip_type", "trip_type_id", "cab_type"),
    "fare_amount": ("fare_amount", "fare"),
    "tip_amount": ("tip_amount", "tip"),
    "tolls_amount": ("tolls_amount", "tolls"),
    "total_amount": ("total_amount", "total"),
    "extra": ("extra",),
    "mta_tax": ("mta_tax",),
    "improvement_surcharge": ("improvement_surcharge",),
    "ehail_fee": ("ehail_fee",),
    "vendor_id": ("vendor_id", "vendorid", "vendor"),
    "rate_code_id": ("rate_code_id", "ratecodeid", "rate_code"),
    "store_and_fwd_flag": ("store_and_fwd_flag", "store_and_forward"),
}

REQUIRED_CANONICAL_COLUMNS = frozenset(
    {
        "pickup_datetime",
        "dropoff_datetime",
        "pickup_zone_id",
        "dropoff_zone_id",
        "passenger_count",
        "trip_distance",
        "payment_type",
        "total_amount",
    }
)

TRIP_KEY_FIELDS = (
    "pickup_datetime",
    "dropoff_datetime",
    "pickup_zone_id",
    "dropoff_zone_id",
    "passenger_count",
    "trip_distance",
    "total_amount",
    "vendor_id",
)


def normalize_column_name(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", value.lower())


def normalize_source_label(value: Any) -> str:
    if value is None:
        return "unknown"
    normalized = str(value).strip().strip("\"'").strip().lower()
    return normalized or "unknown"


def normalize_payment_type(value: Any) -> str:
    normalized = normalize_source_label(value)
    mapping = {
        "1": "credit_card",
        "credit": "credit_card",
        "credit card": "credit_card",
        "credit_card": "credit_card",
        "card": "credit_card",
        "2": "cash",
        "3": "no_charge",
        "no charge": "no_charge",
        "no_charge": "no_charge",
        "4": "dispute",
        "5": "unknown",
        "6": "voided_trip",
        "voided trip": "voided_trip",
        "voided_trip": "voided_trip",
    }
    return mapping.get(normalized, normalized)


def normalize_trip_type(value: Any) -> str:
    normalized = normalize_source_label(value)
    mapping = {
        "1": "street_hail",
        "street hail": "street_hail",
        "street_hail": "street_hail",
        "2": "dispatch",
    }
    return mapping.get(normalized, normalized)


def build_rename_map(columns: Iterable[str]) -> dict[str, str]:
    source_by_normalized: dict[str, str] = {}
    duplicates: set[str] = set()
    for source in columns:
        normalized = normalize_column_name(source)
        if normalized in source_by_normalized:
            duplicates.add(normalized)
        source_by_normalized[normalized] = source
    if duplicates:
        raise SchemaContractError(
            "Source contains ambiguous columns after normalization: "
            + ", ".join(sorted(duplicates))
        )

    rename_map: dict[str, str] = {}
    for canonical, aliases in CANONICAL_ALIASES.items():
        for alias in aliases:
            source = source_by_normalized.get(normalize_column_name(alias))
            if source is not None:
                rename_map[source] = canonical
                break

    mapped = set(rename_map.values())
    missing = sorted(REQUIRED_CANONICAL_COLUMNS - mapped)
    if missing:
        raise SchemaContractError(
            "Source is missing required canonical columns: " + ", ".join(missing)
        )
    return rename_map


def schema_report(columns: Iterable[str]) -> dict[str, Any]:
    source = list(columns)
    rename_map = build_rename_map(source)
    mapped_sources = set(rename_map)
    return {
        "source_column_count": len(source),
        "canonical_column_count": len(rename_map),
        "rename_map": rename_map,
        "unmapped_columns": sorted(set(source) - mapped_sources),
    }


def canonical_trip_key(record: Mapping[str, Any]) -> str:
    trip_id = record.get("trip_id")
    if trip_id is not None and str(trip_id).strip():
        return str(trip_id).strip()
    payload = "||".join(_stable_value(record.get(field)) for field in TRIP_KEY_FIELDS)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _stable_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, float):
        return format(value, ".12g")
    return str(value).strip()
