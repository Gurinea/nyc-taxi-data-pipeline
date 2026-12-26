from __future__ import annotations

from types import SimpleNamespace

import pytest

from nyc_taxi.config import SparkConfig
from nyc_taxi.spark_utils import select_source_files


def test_sample_files_are_spread_across_the_complete_ordered_source() -> None:
    config = SimpleNamespace(spark=SparkConfig(sample_file_count=3, expected_full_file_count=10))
    files = [f"part-{index:05d}.parquet" for index in range(10)]
    assert select_source_files(files, run_mode="sample", config=config) == [
        "part-00000.parquet",
        "part-00004.parquet",
        "part-00009.parquet",
    ]


def test_full_mode_requires_exact_file_count() -> None:
    config = SimpleNamespace(spark=SparkConfig(sample_file_count=2, expected_full_file_count=3))
    with pytest.raises(RuntimeError, match="requires 3"):
        select_source_files(["a.parquet", "b.parquet"], run_mode="full", config=config)
