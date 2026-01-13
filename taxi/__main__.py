import argparse
import time

from taxi.ingest import read_trips, read_zones, trip_files
from taxi.output import save_small, to_markdown
from taxi.pipeline import build_pipeline
from taxi.session import build_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean NYC yellow taxi trips and build analytics reports with Spark.")
    parser.add_argument("--data", default="data/raw", help="folder with yellow_tripdata_*.parquet and taxi_zone_lookup.csv")
    parser.add_argument("--out", default="output", help="folder for report files")
    parser.add_argument("--year", type=int, default=2024)
    parser.add_argument("--months", nargs="*", help='limit to months, e.g. 2024-01 2024-02')
    parser.add_argument("--driver-memory", default="6g")
    args = parser.parse_args()

    spark = build_spark(driver_memory=args.driver_memory)
    files = trip_files(args.data, args.months)
    print(f"Reading {len(files)} monthly file(s) from {args.data}")

    start = time.perf_counter()
    result = build_pipeline(read_trips(spark, files), read_zones(spark, args.data), args.year)
    outputs = {"quality_report": result.quality, **result.reports}
    tables = {}
    for name, df in outputs.items():
        tables[name] = save_small(df, args.out, name)
        print(f"  wrote {args.out}/{name}.parquet/.csv ({tables[name].num_rows:,} rows)")
    elapsed = time.perf_counter() - start

    print("\nData quality:\n" + to_markdown(tables["quality_report"]))
    print("\nMonthly summary:\n" + to_markdown(tables["monthly_summary"]))
    print(f"\nDone in {elapsed:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
