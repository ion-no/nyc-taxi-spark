# NYC Taxi Trips 2024 — Spark batch analytics

A PySpark pipeline that cleans and analyzes **all 41.2 million NYC yellow taxi trips from 2024**
(12 monthly Parquet files, ~693 MB, public data from the
[NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)),
plus a benchmark that measures what each Spark optimization is worth on this data.

The full year runs end to end, including writing all six reports, in **80 seconds** on a 16-core
laptop.

## What the pipeline does

1. **Ingest** – reads the monthly files and checks the required columns are present.
2. **Data quality** – tags every trip with the first of 10 ordered rules it fails, based on
   profiling the real data (zero-distance trips, refunds and voids with fares ≤ 0, dropoff before
   pickup, trips over 6 hours or 100 mph, unknown zones, …). Rejected trips are counted, not
   silently dropped.
3. **Enrichment** – broadcast-joins the 265-row zone lookup for pickup and dropoff, and adds time
   fields, airport flags (JFK / LGA / EWR) and tip percentage (card payments only, since cash tips
   aren't recorded).
4. **Reports** – six small tables written as Parquet and CSV:

| Output | What it shows | Spark techniques |
|---|---|---|
| `quality_report` | trips kept or rejected per rule | conditional expressions, window total |
| `monthly_summary` | trips, revenue, fares, durations, tip %, airport share per month | aggregations, `percentile_approx` |
| `hourly_demand` | trips, average speed and median fare by borough × weekday × hour | multi-key aggregation |
| `top_routes` | the 25 busiest zone-to-zone routes | aggregation, ordering |
| `zone_rankings` | top 5 pickup zones per borough per month, with month-over-month change | window functions (`row_number`, `lag`) |
| `airport_trips` | trips to/from each airport by hour, median fare, p90 duration | conditional grouping, percentiles |

### Data quality on the 2024 data

| Outcome | Trips | % |
|---|---:|---:|
| kept | 39,294,791 | 95.45 |
| non_positive_distance | 764,829 | 1.86 |
| non_positive_fare | 685,941 | 1.67 |
| unknown_zone | 375,718 | 0.91 |
| duration_over_6h | 22,001 | 0.05 |
| non_positive_duration | 13,510 | 0.03 |
| speed_over_100mph | 11,052 | 0.03 |
| distance_over_100mi | 1,590 | 0.00 |
| fare_over_500 | 232 | 0.00 |
| pickup_outside_year | 56 | 0.00 |

Trips with a missing passenger count (4.1M) are kept: the field doesn't affect fares, distances or
locations.

### Findings from 2024

- **$1.11B** in total charges across 39.3M valid trips ($764M of it base fares). October was the
  busiest month, August the quietest.
- **89.3%** of pickups are in Manhattan, 9.0% in Queens (mostly the airports).
- The busiest route is **Upper East Side South → Upper East Side North** (276K trips, median fare
  $8.60); the top four routes are all within the Upper East Side.
- Manhattan traffic is slowest on **weekday afternoons** (7.5 mph average, Wednesday 3 pm) and
  fastest overnight (20.8 mph, Tuesday 4 am). Demand peaks at 6 pm.
- JFK pickups: the slowest 10% of rides take up to **84 minutes** when picking up at 3 pm,
  versus 35 minutes at the best hour.
- Pickups at the airports far outnumber dropoffs there: 1.79M from JFK versus 349K to JFK.

## Performance

Measured on all 41,169,720 trips on a 16-core Windows 11 laptop with 15 GB RAM (Spark 4.3.0 in
local mode, Java 25, 6 GB driver). Each variant ran 3 times and the table shows the fastest run.
Outputs go to Spark's `noop` sink, so the times cover computation, not file writing. Raw numbers:
[`benchmarks/results.md`](benchmarks/results.md).

**Derived fields (duration, speed, tip %)**

| Implementation | Time | Speedup |
|---|---:|---:|
| Python UDF, row at a time | 63.8 s | 1× |
| Built-in Spark expressions | 0.8 s | **80×** |

A Python UDF sends every row from the JVM to a Python process and back. Built-in expressions run
inside the JVM as generated code.

**Full pipeline (quality report + 5 reports)**

| Variant | Time | Speedup |
|---|---:|---:|
| Shuffle join for zones, no cache | 188.6 s | 1× |
| + broadcast join | 66.1 s | **2.9×** |
| + cache cleaned trips | 83.8 s | 2.3× |

- **Broadcast join:** without it, every output shuffles all 41M trips by zone ID, twice (pickup and
  dropoff), to join a 265-row table. Broadcasting sends the small table to every task instead.
  Spark broadcasts tables under 10 MB on its own; the baseline turns that off to measure the
  difference. The explicit hint matters when Spark can't estimate a table's size.
- **Caching made it slower,** in all three runs (84–87 s vs 66–70 s). Building the cache converts
  41M rows into Spark's in-memory format and, at this memory size, spills part of it to disk. That
  costs more than letting each output re-read just the Parquet columns it needs, which stay in the
  OS file cache. So the pipeline does not cache by default.
- Baseline runs varied (189–253 s) because shuffling 41M rows is disk-heavy; the other variants
  varied by under 5%.

The Python-UDF comparison is measured on the derived-field step on its own. On Windows, PySpark's
Python worker processes crashed when the UDF ran inside the full multi-stage pipeline over the whole
year, although the same pipeline ran fine on a single month.

## Design notes

- **Measured, not assumed.** Caching the cleaned trips looked like an obvious win, since six
  outputs read them, but the benchmark showed it was 27% slower. It stays available as an option
  and is off by default.
- **Column pruning.** Enrichment keeps only the 17 columns the reports use, so Spark reads just
  those columns from the Parquet files.
- **Built-in functions over Python UDFs.** Derived fields are Spark expressions that run in the
  JVM. The benchmark baseline computes the same fields with a Python UDF to show the cost.
- **Broadcast join for the zone lookup.** The 265-row table is sent to every task instead of
  shuffling 41M trips by zone ID.
- **ANSI mode.** Spark 4 raises on division by zero, so speed is computed with `try_divide`
  (zero-length trips would otherwise fail the job).
- **Small outputs, single files.** Reports are aggregates (at most ~1,000 rows), so they are
  collected through Arrow and written as one Parquet and one CSV file each. A row limit guards
  against collecting a large result by mistake.
- **Windows support.** Spark's directory listing and file writer need Hadoop's `winutils.exe` on
  Windows. The pipeline passes explicit file paths and writes reports through Arrow, so it runs on
  Windows without it, as well as on Linux and macOS.

## Running it

Requires Python 3.10+ and Java 17+.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python scripts/download_data.py  # 2024 data, ~693 MB, into data/raw
python -m taxi                   # all of 2024 -> output/
python -m taxi --months 2024-01  # one month
PYTHONPATH=. python benchmarks/run_benchmark.py
pytest
```

## Tests

37 tests run on small hand-built trip data:

- every data-quality rule, and that the first failing rule wins
- each report's numbers (revenue, tip %, airport direction, rankings, month-over-month change)
- the Python-UDF and built-in versions of the derived fields give the same values
- all three pipeline variants produce **identical** outputs, so the speedups don't change results
- the physical plans really use the strategy each variant claims (`BroadcastHashJoin` vs
  `SortMergeJoin`, no per-row Python in the pipeline)

GitHub Actions runs the tests on every push.

## Layout

```
taxi/
  ingest.py      read trip files and the zone lookup
  clean.py       trip metrics, data-quality rules, quality report
  reports.py     zone enrichment and the five reports
  pipeline.py    wires the steps together; tuning options for the benchmark
  output.py      writes small results as Parquet + CSV
  __main__.py    command line entry point
benchmarks/      benchmark script and results
scripts/         data download
tests/
```
