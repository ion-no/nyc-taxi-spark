from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

AIRPORT_CODES = {"JFK Airport": "JFK", "LaGuardia Airport": "LGA", "Newark Airport": "EWR"}

ENRICHED_COLUMNS = [
    "reject_reason",
    "pickup_month",
    "pickup_dow_num",
    "pickup_dow",
    "pickup_hour",
    "pu_borough",
    "pu_zone",
    "do_borough",
    "do_zone",
    "pu_airport",
    "do_airport",
    "trip_distance",
    "duration_min",
    "speed_mph",
    "fare_amount",
    "total_amount",
    "tip_pct",
]


def _airport_code(zone: Column) -> Column:
    code = F.lit(None).cast("string")
    for zone_name, airport in AIRPORT_CODES.items():
        code = F.when(zone == zone_name, F.lit(airport)).otherwise(code)
    return code


def enrich(flagged: DataFrame, zones: DataFrame, broadcast_zones: bool = True) -> DataFrame:
    """Adds zone names and time fields, and keeps only the columns the reports need."""
    pickup_zones = zones.select(
        F.col("LocationID").alias("PULocationID"),
        F.col("Borough").alias("pu_borough"),
        F.col("Zone").alias("pu_zone"),
    )
    dropoff_zones = zones.select(
        F.col("LocationID").alias("DOLocationID"),
        F.col("Borough").alias("do_borough"),
        F.col("Zone").alias("do_zone"),
    )
    if broadcast_zones:
        pickup_zones, dropoff_zones = F.broadcast(pickup_zones), F.broadcast(dropoff_zones)

    pickup = F.col("tpep_pickup_datetime")

    return (
        flagged.join(pickup_zones, "PULocationID", "left")
        .join(dropoff_zones, "DOLocationID", "left")
        .withColumn("pickup_month", F.date_format(pickup, "yyyy-MM"))
        .withColumn("pickup_dow_num", F.dayofweek(pickup))
        .withColumn("pickup_dow", F.date_format(pickup, "E"))
        .withColumn("pickup_hour", F.hour(pickup))
        .withColumn("pu_airport", _airport_code(F.col("pu_zone")))
        .withColumn("do_airport", _airport_code(F.col("do_zone")))
        .select(*ENRICHED_COLUMNS)
    )


def _median(col: str) -> Column:
    return F.round(F.percentile_approx(col, 0.5), 2)


def monthly_summary(trips: DataFrame) -> DataFrame:
    return (
        trips.groupBy("pickup_month")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("fare_amount"), 2).alias("fare_revenue_usd"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue_usd"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare_usd"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance_mi"),
            _median("duration_min").alias("median_duration_min"),
            F.round(F.avg("tip_pct"), 2).alias("avg_card_tip_pct"),
            F.round(
                F.avg(F.when(F.col("pu_airport").isNotNull() | F.col("do_airport").isNotNull(), 1).otherwise(0))
                * 100,
                2,
            ).alias("airport_trip_pct"),
        )
        .orderBy("pickup_month")
    )


def hourly_demand(trips: DataFrame) -> DataFrame:
    return (
        trips.groupBy("pu_borough", "pickup_dow_num", "pickup_dow", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("speed_mph"), 1).alias("avg_speed_mph"),
            _median("fare_amount").alias("median_fare_usd"),
        )
        .orderBy("pu_borough", "pickup_dow_num", "pickup_hour")
    )


def top_routes(trips: DataFrame, n: int = 25) -> DataFrame:
    return (
        trips.groupBy("pu_borough", "pu_zone", "do_borough", "do_zone")
        .agg(
            F.count("*").alias("trips"),
            _median("fare_amount").alias("median_fare_usd"),
            _median("duration_min").alias("median_duration_min"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance_mi"),
        )
        .orderBy(F.desc("trips"), "pu_zone", "do_zone")
        .limit(n)
    )


def zone_rankings(trips: DataFrame, top_n: int = 5) -> DataFrame:
    """Top pickup zones per borough per month, with change versus the zone's previous month."""
    monthly = trips.groupBy("pu_borough", "pu_zone", "pickup_month").agg(F.count("*").alias("trips"))
    by_zone = Window.partitionBy("pu_borough", "pu_zone").orderBy("pickup_month")
    by_borough_month = Window.partitionBy("pu_borough", "pickup_month").orderBy(F.desc("trips"), "pu_zone")
    return (
        monthly.withColumn("prev_month_trips", F.lag("trips").over(by_zone))
        .withColumn(
            "mom_change_pct",
            F.round(F.try_divide(F.col("trips") - F.col("prev_month_trips"), F.col("prev_month_trips")) * 100, 1),
        )
        .withColumn("rank", F.row_number().over(by_borough_month))
        .filter(F.col("rank") <= top_n)
        .orderBy("pu_borough", "pickup_month", "rank")
    )


def airport_trips(trips: DataFrame) -> DataFrame:
    airport_trips = trips.filter(F.col("pu_airport").isNotNull() | F.col("do_airport").isNotNull()).select(
        "*",
        F.coalesce("pu_airport", "do_airport").alias("airport"),
        F.when(F.col("pu_airport").isNotNull(), "from_airport").otherwise("to_airport").alias("direction"),
    )
    return (
        airport_trips.groupBy("airport", "direction", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            _median("fare_amount").alias("median_fare_usd"),
            F.round(F.percentile_approx("duration_min", 0.9), 1).alias("p90_duration_min"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_usd"),
        )
        .orderBy("airport", "direction", "pickup_hour")
    )


REPORTS = {
    "monthly_summary": monthly_summary,
    "hourly_demand": hourly_demand,
    "top_routes": top_routes,
    "zone_rankings": zone_rankings,
    "airport_trips": airport_trips,
}
