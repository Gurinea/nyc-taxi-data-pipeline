#!/usr/bin/env python3
"""Build a deterministic Parquet fixture smaller than one megabyte."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
FIXTURE_DIR = ROOT / "tests" / "fixtures"
PARQUET_PATH = FIXTURE_DIR / "taxi_sample.parquet"


def build_rows() -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for year in range(2009, 2017):
        for offset in range(2):
            pickup = datetime(year, 1 + offset, 10 + offset, 8 + offset * 10, 5)
            distance = 1.5 if offset == 0 else 12.0
            rows.append(
                {
                    "pickup_datetime": pickup,
                    "dropoff_datetime": pickup + timedelta(minutes=12 + offset * 28),
                    "pickup_taxizone_id": 132 if offset == 0 else 161,
                    "dropoff_taxizone_id": 138 if offset == 0 else 236,
                    "pickup_latitude": 40.75,
                    "pickup_longitude": -73.98,
                    "dropoff_latitude": 40.77,
                    "dropoff_longitude": -73.95,
                    "passenger_count": 1 + offset,
                    "trip_distance": distance,
                    "payment_type": '"1"' if offset == 0 else '"2"',
                    "trip_type": '"yellow"',
                    "fare_amount": 8.0 + distance * 2.0,
                    "tip_amount": 2.0 if offset == 0 else 0.0,
                    "tolls_amount": 0.0,
                    "total_amount": 10.0 + distance * 2.0,
                    "extra": 0.5,
                    "mta_tax": 0.5,
                    "improvement_surcharge": 0.3,
                    "ehail_fee": None,
                    "vendor_id": '"V1"',
                    "rate_code_id": '"1"',
                    "store_and_fwd_flag": '"N"',
                }
            )
    return rows


def main() -> None:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise SystemExit("Install the dev dependencies with pyarrow first") from exc

    FIXTURE_DIR.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(build_rows())
    pq.write_table(table, PARQUET_PATH, compression="snappy")
    size = PARQUET_PATH.stat().st_size
    if size > 1024 * 1024:
        raise RuntimeError(f"Fixture is too large: {size} bytes")
    print(f"Created {PARQUET_PATH} ({table.num_rows} rows, {size} bytes)")


if __name__ == "__main__":
    main()
