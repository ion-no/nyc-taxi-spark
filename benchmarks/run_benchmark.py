"""Measures what each optimization is worth on the full dataset.

1. Derived fields (duration, speed, tip %) computed with a row-at-a-time Python UDF versus
   built-in Spark expressions.
2. The full pipeline (quality report + 5 reports) with a shuffle join, then a broadcast join,
   then caching the cleaned trips.

Results go to Spark's "noop" sink, which runs the whole query but discards the rows, so the
timings measure computation rather than file writing. Each variant runs several times and the
fastest run is reported.
"""

import argparse
import json
import os
import platform
import subprocess
import time

import pyspark

from taxi.clean import with_trip_metrics, with_trip_metrics_udf
from taxi.ingest import read_trips, read_zones, trip_files
from taxi.pipeline import BENCHMARK_VARIANTS, build_pipeline
from taxi.session import build_spark

DERIVED_FIELD_VARIANTS = [
    ("Python UDF, row at a time", with_trip_metrics_udf),
    ("built-in Spark expressions", with_trip_metrics),
]


def timed(action) -> float:
    start = time.perf_counter()
    action()
    return time.perf_counter() - start


def noop(df) -> None:
    df.write.format("noop").mode("overwrite").save()


def derived_fields_run(spark, files, add_metrics) -> float:
    trips = add_metrics(read_trips(spark, files)).select("duration_min", "speed_mph", "tip_pct")
    return timed(lambda: noop(trips))


def pipeline_run(spark, files, data_dir, year, tuning) -> float:
    def run():
        result = build_pipeline(read_trips(spark, files), read_zones(spark, data_dir), year, tuning)
        for df in [result.quality, *result.reports.values()]:
            noop(df)
        result.trips.unpersist(blocking=True)

    return timed(run)


def measure(label, run, runs) -> dict:
    times = [run() for _ in range(runs)]
    print(f"  {label:40s} {min(times):7.1f}s  (runs: {', '.join(f'{t:.1f}' for t in times)})", flush=True)
    return {"variant": label, "runs_s": [round(t, 1) for t in times], "best_s": round(min(times), 1)}


def markdown_table(results: list[dict]) -> str:
    baseline = results[0]["best_s"]
    rows = [f"| {r['variant']} | {r['best_s']} | {baseline / r['best_s']:.1f}x |" for r in results]
    return "\n".join(["| Variant | Best time (s) | Speedup |", "|---|---:|---:|", *rows])


def java_version() -> str:
    out = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr
    return out.splitlines()[0] if out else "unknown"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default="data/raw")
    parser.add_argument("--year", type=int, default=2024)
    parser.add_argument("--months", nargs="*")
    parser.add_argument("--runs", type=int, default=3, help="runs per variant; the fastest is reported")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--out", default="benchmarks/results")
    args = parser.parse_args()

    spark = build_spark(app_name="nyc-taxi-benchmark", driver_memory=args.driver_memory)
    files = trip_files(args.data, args.months)
    trips = read_trips(spark, files).count()  # also warms up the JVM and the OS file cache
    print(f"{trips:,} trips in {len(files)} file(s)")

    print("Derived fields:")
    derived = [measure(label, lambda f=fn: derived_fields_run(spark, files, f), args.runs) for label, fn in DERIVED_FIELD_VARIANTS]
    print("Full pipeline:")
    pipeline = [
        measure(label, lambda t=tuning: pipeline_run(spark, files, args.data, args.year, t), args.runs)
        for label, tuning in BENCHMARK_VARIANTS
    ]
    spark.stop()

    environment = {
        "trips": trips,
        "files": len(files),
        "runs_per_variant": args.runs,
        "spark": pyspark.__version__,
        "java": java_version(),
        "python": platform.python_version(),
        "os": platform.platform(),
        "logical_cores": os.cpu_count(),
        "driver_memory": args.driver_memory,
    }
    report = "\n\n".join(
        [
            "### Derived fields (duration, speed, tip %)\n\n" + markdown_table(derived),
            "### Full pipeline (quality report + 5 reports)\n\n" + markdown_table(pipeline),
            "### Environment\n\n" + "\n".join(f"- {k}: {v}" for k, v in environment.items()),
        ]
    )
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(f"{args.out}.json", "w") as f:
        json.dump({"environment": environment, "derived_fields": derived, "pipeline": pipeline}, f, indent=2)
    with open(f"{args.out}.md", "w") as f:
        f.write(report + "\n")
    print("\n" + report)


if __name__ == "__main__":
    main()
