from datetime import datetime

import pytest

from taxi.pipeline import BENCHMARK_VARIANTS, Tuning, build_pipeline


@pytest.fixture
def sample(make_trips):
    zone_ids = [1, 61, 132, 138, 161, 236, 265]
    overrides = []
    for i in range(60):
        overrides.append(
            {
                "tpep_pickup_datetime": datetime(2024, 1 + i % 3, 1 + i % 27, i % 24, i % 60),
                "duration_min": 5 + i % 40,
                "trip_distance": 0.5 + (i % 17) * 0.7,
                "PULocationID": zone_ids[i % len(zone_ids)],
                "DOLocationID": zone_ids[(i * 3) % len(zone_ids)],
                "payment_type": 1 + i % 2,
                "fare_amount": 5.0 + (i % 23) * 2.5 if i % 11 else 0.0,
                "tip_amount": (i % 5) * 1.25,
                "total_amount": 9.0 + (i % 23) * 3.0,
            }
        )
    return make_trips(*overrides)


def outputs(result):
    tables = {"quality": result.quality, **result.reports}
    return {name: [row.asDict() for row in df.collect()] for name, df in tables.items()}


@pytest.mark.parametrize("label, tuning", BENCHMARK_VARIANTS)
def test_benchmark_variants_give_identical_results(sample, zones, label, tuning):
    expected = outputs(build_pipeline(sample, zones, 2024, Tuning(cache_trips=False)))
    result = build_pipeline(sample, zones, 2024, tuning)
    assert outputs(result) == expected, label
    result.trips.unpersist()


def executed_plan(df) -> str:
    return df._jdf.queryExecution().executedPlan().toString()


def test_zone_join_strategy_follows_tuning(sample, zones):
    broadcast = build_pipeline(sample, zones, 2024, Tuning(broadcast_zones=True, cache_trips=False))
    assert "BroadcastHashJoin" in executed_plan(broadcast.trips)

    shuffled = build_pipeline(sample, zones, 2024, Tuning(broadcast_zones=False, cache_trips=False))
    plan = executed_plan(shuffled.trips)
    assert "SortMergeJoin" in plan and "BroadcastHashJoin" not in plan


def test_pipeline_runs_no_python_code_per_row(sample, zones):
    assert "EvalPython" not in executed_plan(build_pipeline(sample, zones, 2024, Tuning(cache_trips=False)).trips)


def test_cache_marks_trips_as_persisted(sample, zones):
    result = build_pipeline(sample, zones, 2024, Tuning(cache_trips=True))
    assert result.trips.storageLevel.useMemory
    result.trips.unpersist()
    assert not build_pipeline(sample, zones, 2024, Tuning(cache_trips=False)).trips.storageLevel.useMemory


def test_sample_has_rejected_and_unknown_zone_trips(sample):
    # guards the sample itself: identical outputs only mean something if rejections are exercised
    assert sample.filter("fare_amount = 0 OR DOLocationID = 265 OR PULocationID = 265").count() > 0
