from datetime import datetime

import pytest

from taxi.pipeline import build_pipeline

MARCH = datetime(2024, 3, 5, 8, 0)
APRIL = datetime(2024, 4, 9, 18, 30)


@pytest.fixture
def result(make_trips, zones):
    trips = make_trips(
        # Midtown -> Upper East Side, card, March (x2)
        {"fare_amount": 10.0, "tip_amount": 2.0, "total_amount": 15.0},
        {"fare_amount": 20.0, "tip_amount": 6.0, "total_amount": 30.0},
        # cash trip: tip is not recorded, so it must not count toward the tip average
        {"payment_type": 2, "fare_amount": 30.0, "tip_amount": 0.0, "total_amount": 35.0},
        # JFK -> Midtown and Midtown -> LaGuardia
        {"PULocationID": 132, "DOLocationID": 161, "fare_amount": 70.0, "tip_amount": 0.0, "total_amount": 90.0,
         "duration_min": 50},
        {"PULocationID": 161, "DOLocationID": 138, "fare_amount": 40.0, "tip_amount": 0.0, "total_amount": 55.0,
         "duration_min": 30},
        # rejected trip: must not appear in any report
        {"fare_amount": 0.0},
        # April: Midtown pickups grow from 4 to 6; Brooklyn has one pickup
        *[{"tpep_pickup_datetime": APRIL} for _ in range(6)],
        {"tpep_pickup_datetime": APRIL, "PULocationID": 61},
    )
    return build_pipeline(trips, zones, 2024)


def collect(df):
    return [row.asDict() for row in df.collect()]


def test_monthly_summary(result):
    march, april = collect(result.reports["monthly_summary"])
    assert march["pickup_month"] == "2024-03"
    assert march["trips"] == 5
    assert march["fare_revenue_usd"] == 170.0
    # card trips only: 20%, 30%, and 0% for the two airport trips (no tip)
    assert march["avg_card_tip_pct"] == pytest.approx((20 + 30 + 0 + 0) / 4)
    assert march["airport_trip_pct"] == 40.0
    assert april["trips"] == 7


def test_quality_report_counts_rejected_trip(result):
    assert {r["outcome"]: r["trips"] for r in collect(result.quality)} == {"kept": 12, "non_positive_fare": 1}


def test_top_routes_ordered_by_trips(result):
    routes = collect(result.reports["top_routes"])
    assert (routes[0]["pu_zone"], routes[0]["do_zone"], routes[0]["trips"]) == (
        "Midtown Center",
        "Upper East Side North",
        9,
    )
    assert sum(r["trips"] for r in routes) == 12


def test_zone_rankings_rank_and_month_over_month(result):
    rows = {(r["pu_zone"], r["pickup_month"]): r for r in collect(result.reports["zone_rankings"])}
    march = rows[("Midtown Center", "2024-03")]
    april = rows[("Midtown Center", "2024-04")]
    assert (march["rank"], march["trips"], march["mom_change_pct"]) == (1, 4, None)
    assert (april["rank"], april["trips"], april["prev_month_trips"], april["mom_change_pct"]) == (1, 6, 4, 50.0)
    assert rows[("Crown Heights North", "2024-04")]["rank"] == 1


def test_airport_trips_direction(result):
    rows = {(r["airport"], r["direction"]): r for r in collect(result.reports["airport_trips"])}
    assert set(rows) == {("JFK", "from_airport"), ("LGA", "to_airport")}
    assert rows[("JFK", "from_airport")]["median_fare_usd"] == 70.0
    assert rows[("JFK", "from_airport")]["p90_duration_min"] == 50.0
