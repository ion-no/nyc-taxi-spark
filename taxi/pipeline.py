from dataclasses import dataclass

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from taxi.clean import quality_report, with_reject_reason, with_trip_metrics
from taxi.reports import REPORTS, enrich


@dataclass(frozen=True)
class Tuning:
    broadcast_zones: bool = True
    # Off by default: on the 2024 data, building the cache cost more than re-reading the
    # Parquet columns each output needs (see benchmarks/results.md).
    cache_trips: bool = False


# Each step adds one optimization on top of the previous one.
BENCHMARK_VARIANTS = [
    ("baseline: shuffle join, no cache", Tuning(broadcast_zones=False, cache_trips=False)),
    ("+ broadcast join for zones", Tuning(broadcast_zones=True, cache_trips=False)),
    ("+ cache cleaned trips", Tuning(broadcast_zones=True, cache_trips=True)),
]


@dataclass
class PipelineResult:
    trips: DataFrame
    quality: DataFrame
    reports: dict[str, DataFrame]


def build_pipeline(trips_raw: DataFrame, zones: DataFrame, year: int, tuning: Tuning = Tuning()) -> PipelineResult:
    """Builds the lazy plans; nothing runs until an output is written or collected."""
    # Spark broadcasts small tables by itself; the benchmark turns that off to measure the join without a broadcast.
    trips_raw.sparkSession.conf.set(
        "spark.sql.autoBroadcastJoinThreshold", "10MB" if tuning.broadcast_zones else "-1"
    )

    trips = enrich(
        with_reject_reason(with_trip_metrics(trips_raw), year), zones, broadcast_zones=tuning.broadcast_zones
    )
    if tuning.cache_trips:
        trips = trips.persist(StorageLevel.MEMORY_AND_DISK)

    clean = trips.filter(F.col("reject_reason").isNull())
    return PipelineResult(
        trips=trips,
        quality=quality_report(trips),
        reports={name: report(clean) for name, report in REPORTS.items()},
    )
