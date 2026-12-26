from __future__ import annotations

from datetime import datetime

import pytest

from nyc_taxi.schema import (
    SchemaContractError,
    build_rename_map,
    canonical_trip_key,
    normalize_column_name,
    normalize_payment_type,
    normalize_source_label,
    normalize_trip_type,
)


SOURCE_COLUMNS = [
    "pickup_datetime",
    "dropoff_datetime",
    "pickup_taxizone_id",
    "dropoff_taxizone_id",
    "passenger_count",
    "trip_distance",
    "payment_type",
    "total_amount",
]


def test_schema_aliases_map_to_canonical_names() -> None:
    mapping = build_rename_map(SOURCE_COLUMNS)
    assert mapping["pickup_taxizone_id"] == "pickup_zone_id"
    assert mapping["dropoff_taxizone_id"] == "dropoff_zone_id"
    assert normalize_column_name("PU_Location-ID") == "pulocationid"


def test_missing_required_column_is_rejected() -> None:
    with pytest.raises(SchemaContractError, match="total_amount"):
        build_rename_map(SOURCE_COLUMNS[:-1])


def test_trip_key_prefers_source_id_and_has_stable_fallback() -> None:
    assert canonical_trip_key({"trip_id": " abc "}) == "abc"
    record = {
        "pickup_datetime": datetime(2014, 1, 1, 10, 0),
        "dropoff_datetime": datetime(2014, 1, 1, 10, 15),
        "pickup_zone_id": 10,
        "dropoff_zone_id": 20,
        "passenger_count": 1,
        "trip_distance": 3.2,
        "total_amount": 15.0,
        "vendor_id": "V1",
    }
    first = canonical_trip_key(record)
    second = canonical_trip_key(dict(reversed(list(record.items()))))
    assert first == second
    assert len(first) == 64


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ('"1"', "credit_card"),
        ("'2'", "cash"),
        (" Credit Card ", "credit_card"),
        ("5", "unknown"),
        (None, "unknown"),
    ],
)
def test_payment_type_normalization_matches_source_encoding(
    source: object,
    expected: str,
) -> None:
    assert normalize_payment_type(source) == expected


def test_trip_type_normalization_removes_embedded_quotes() -> None:
    assert normalize_trip_type('"yellow"') == "yellow"
    assert normalize_trip_type("'2'") == "dispatch"
    assert normalize_source_label('  "N"  ') == "n"
