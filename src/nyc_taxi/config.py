"""Configuration contract shared by local checks and PySpark jobs."""

from __future__ import annotations

import argparse
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence


_PLACEHOLDER_RE = re.compile(r"\$\{([A-Z][A-Z0-9_]*)\}")


class ConfigError(ValueError):
    """Raised when project configuration is incomplete or inconsistent."""


@dataclass(frozen=True)
class StorageConfig:
    raw_uri: str
    work_uri: str
    source_manifest_uri: str
    zone_lookup_uri: str
    zone_adjacency_uri: str
    ddl_uri: str


@dataclass(frozen=True)
class QualityConfig:
    min_year: int = 2009
    max_year: int = 2016
    max_rejected_ratio: float = 0.10
    max_duration_hours: float = 24.0
    max_distance_miles: float = 200.0
    max_speed_mph: float = 100.0
    min_passenger_count: int = 1
    max_passenger_count: int = 8
    require_passenger_count: bool = False

    @property
    def expected_years(self) -> tuple[int, ...]:
        return tuple(range(self.min_year, self.max_year + 1))


@dataclass(frozen=True)
class AnalyticsConfig:
    short_trip_max_miles: float = 2.0
    long_trip_min_miles: float = 10.0
    nearby_zone_max_km: float = 2.0
    rideshare_window_minutes: int = 15
    potential_share: float = 0.05
    acceptance_share: float = 0.30
    group_discount_usd: float = 5.0
    individual_surcharge_usd: float = 2.0
    savings_scenarios_usd: tuple[float, ...] = (5.0, 10.0, 15.0)


@dataclass(frozen=True)
class SparkConfig:
    expected_full_file_count: int = 800
    sample_file_count: int = 8
    shuffle_partitions: int = 800
    output_partitions: int = 192


@dataclass(frozen=True)
class ClickHouseConfig:
    host: str
    port: int = 8443
    database: str = "nyc_taxi"
    user: str = "nyc_taxi_writer"
    secret_id: str = ""
    secure: bool = True
    batch_size: int = 5000


@dataclass(frozen=True)
class ProjectConfig:
    project_name: str
    storage: StorageConfig
    quality: QualityConfig
    analytics: AnalyticsConfig
    spark: SparkConfig
    clickhouse: ClickHouseConfig

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any]) -> "ProjectConfig":
        try:
            analytics_data = dict(data["analytics"])
            analytics_data["savings_scenarios_usd"] = tuple(
                float(value) for value in analytics_data["savings_scenarios_usd"]
            )
            config = cls(
                project_name=str(data["project_name"]),
                storage=StorageConfig(**data["storage"]),
                quality=QualityConfig(**data["quality"]),
                analytics=AnalyticsConfig(**analytics_data),
                spark=SparkConfig(**data["spark"]),
                clickhouse=ClickHouseConfig(**data["clickhouse"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ConfigError(f"Invalid project configuration: {exc}") from exc
        config.validate()
        return config

    def validate(self, allow_placeholders: bool = True) -> None:
        if self.quality.min_year > self.quality.max_year:
            raise ConfigError("quality.min_year must not exceed quality.max_year")
        if not 0 <= self.quality.max_rejected_ratio < 1:
            raise ConfigError("quality.max_rejected_ratio must be in [0, 1)")
        if self.analytics.short_trip_max_miles >= self.analytics.long_trip_min_miles:
            raise ConfigError("Short-trip threshold must be below long-trip threshold")
        if self.analytics.nearby_zone_max_km <= 0:
            raise ConfigError("analytics.nearby_zone_max_km must be positive")
        if self.analytics.rideshare_window_minutes <= 0:
            raise ConfigError("analytics.rideshare_window_minutes must be positive")
        if 60 % self.analytics.rideshare_window_minutes != 0:
            raise ConfigError("analytics.rideshare_window_minutes must divide 60")
        for name in ("potential_share", "acceptance_share"):
            value = getattr(self.analytics, name)
            if not 0 <= value <= 1:
                raise ConfigError(f"analytics.{name} must be in [0, 1]")
        if self.spark.expected_full_file_count < 1:
            raise ConfigError("spark.expected_full_file_count must be positive")
        if self.spark.sample_file_count < 1:
            raise ConfigError("spark.sample_file_count must be positive")
        if self.spark.sample_file_count > self.spark.expected_full_file_count:
            raise ConfigError("spark.sample_file_count must not exceed the full file count")
        if self.spark.shuffle_partitions < 1 or self.spark.output_partitions < 1:
            raise ConfigError("Spark partition counts must be positive")
        if not 1 <= self.clickhouse.port <= 65535:
            raise ConfigError("clickhouse.port must be in 1..65535")
        if self.clickhouse.batch_size < 1:
            raise ConfigError("clickhouse.batch_size must be positive")
        if not allow_placeholders:
            unresolved = sorted(find_placeholders(self))
            if unresolved:
                raise ConfigError(f"Unresolved placeholders: {', '.join(unresolved)}")


@dataclass(frozen=True)
class JobArguments:
    config_uri: str
    run_id: str
    run_mode: str
    clickhouse_host: str | None = None
    clickhouse_secret_id: str | None = None


def parse_common_args(
    argv: Sequence[str] | None = None,
    *,
    include_clickhouse: bool = False,
) -> JobArguments:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config-uri", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-mode", choices=("sample", "full"), required=True)
    if include_clickhouse:
        parser.add_argument("--clickhouse-host")
        parser.add_argument("--clickhouse-secret-id")
    values = parser.parse_args(argv)
    return JobArguments(
        config_uri=values.config_uri,
        run_id=validate_run_id(values.run_id),
        run_mode=values.run_mode,
        clickhouse_host=getattr(values, "clickhouse_host", None),
        clickhouse_secret_id=getattr(values, "clickhouse_secret_id", None),
    )


def validate_run_id(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value):
        raise ConfigError("run_id may contain only letters, digits, dot, underscore and hyphen")
    return value


def load_config(path_or_uri: str, spark: Any | None = None) -> ProjectConfig:
    if path_or_uri.startswith(("s3://", "s3a://")):
        if spark is None:
            raise ConfigError("A Spark session is required to read an Object Storage config")
        records = spark.sparkContext.wholeTextFiles(path_or_uri).values().take(2)
        if len(records) != 1:
            raise ConfigError(f"Expected one config object at {path_or_uri}, got {len(records)}")
        text = records[0]
    else:
        text = Path(path_or_uri).read_text(encoding="utf-8")
    mapping = parse_config_text(text)
    return ProjectConfig.from_mapping(mapping)


def parse_config_text(text: str) -> Mapping[str, Any]:
    try:
        loaded = json.loads(text)
    except json.JSONDecodeError:
        try:
            import yaml
        except ImportError as exc:
            raise ConfigError("Non-JSON YAML requires PyYAML") from exc
        loaded = yaml.safe_load(text)
    if not isinstance(loaded, Mapping):
        raise ConfigError("Configuration root must be a mapping")
    return loaded


def render_placeholders(text: str, values: Mapping[str, str] | None = None) -> str:
    source = dict(os.environ)
    if values:
        source.update(values)

    def replace(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in source or not source[key]:
            raise ConfigError(f"Missing value for placeholder {key}")
        return source[key]

    return _PLACEHOLDER_RE.sub(replace, text)


def find_placeholders(config: ProjectConfig) -> set[str]:
    values = json.dumps(config, default=lambda value: value.__dict__)
    return set(_PLACEHOLDER_RE.findall(values))


def run_prefix(config: ProjectConfig, run_id: str) -> str:
    return f"{config.storage.work_uri.rstrip('/')}/runs/{validate_run_id(run_id)}"
