from datetime import datetime

import pytest

from taxi.clean import quality_report, with_reject_reason, with_trip_metrics, with_trip_metrics_udf


def reasons(df):
    return [row.reject_reason for row in with_reject_reason(with_trip_metrics(df), 2024).collect()]


@pytest.mark.parametrize(
    "override, expected",
    [
        ({}, None),
        ({"fare_amount": None}, "missing_required_field"),
        ({"PULocationID": None}, "missing_required_field"),
        ({"tpep_pickup_datetime": datetime(2023, 12, 31, 23, 50)}, "pickup_outside_year"),
        ({"duration_min": 0}, "non_positive_duration"),
        ({"duration_min": -5}, "non_positive_duration"),
        ({"duration_min": 6 * 60 + 1}, "duration_over_6h"),
        ({"trip_distance": 0.0}, "non_positive_distance"),
        ({"trip_distance": 150.0, "duration_min": 200}, "distance_over_100mi"),
        ({"trip_distance": 30.0, "duration_min": 10}, "speed_over_100mph"),
        ({"fare_amount": -12.5}, "non_positive_fare"),
        ({"fare_amount": 0.0}, "non_positive_fare"),
        ({"fare_amount": 900.0}, "fare_over_500"),
        ({"DOLocationID": 265}, "unknown_zone"),
        ({"PULocationID": 264}, "unknown_zone"),
    ],
)
def test_reject_rules(make_trips, override, expected):
    assert reasons(make_trips(override)) == [expected]


def test_missing_passenger_count_is_kept(make_trips):
    assert reasons(make_trips({"passenger_count": None})) == [None]


def test_first_failing_rule_wins(make_trips):
    assert reasons(make_trips({"trip_distance": 0.0, "fare_amount": 0.0})) == ["non_positive_distance"]


def test_udf_metrics_match_builtin_metrics(make_trips):
    trips = make_trips(
        {},
        {"duration_min": 0},
        {"duration_min": 42, "trip_distance": 7.5, "tip_amount": 4.0, "fare_amount": 32.0},
        {"payment_type": 2},
        {"fare_amount": 0.0},
    )
    builtin = with_trip_metrics(trips).collect()
    udf = with_trip_metrics_udf(trips).collect()
    for column in ("duration_min", "speed_mph", "tip_pct"):
        assert [r[column] for r in builtin] == pytest.approx([r[column] for r in udf]), column
    assert (builtin[1].duration_min, builtin[1].speed_mph) == (0.0, None)
    assert [r.tip_pct for r in builtin] == [20.0, 20.0, 12.5, None, None]


def test_udf_metrics_run_one_python_evaluation_per_row(make_trips):
    plan = with_trip_metrics_udf(make_trips({})).select("duration_min", "speed_mph", "tip_pct")
    plan = plan._jdf.queryExecution().executedPlan().toString()
    assert plan.count("BatchEvalPython") == 1


def test_quality_report(make_trips):
    flagged = with_reject_reason(with_trip_metrics(make_trips({}, {}, {}, {"fare_amount": 0.0})), 2024)
    report = {r.outcome: (r.trips, r.pct_of_trips) for r in quality_report(flagged).collect()}
    assert report == {"kept": (3, 75.0), "non_positive_fare": (1, 25.0)}
