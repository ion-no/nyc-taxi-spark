import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from taxi.ingest import read_trips, trip_files
from taxi.output import save_small


def touch(path):
    open(path, "wb").close()


def test_trip_files_filters_months(tmp_path):
    for month in ("2024-01", "2024-02", "2024-03"):
        touch(tmp_path / f"yellow_tripdata_{month}.parquet")
    files = trip_files(str(tmp_path), ["2024-03", "2024-01"])
    assert [os.path.basename(f) for f in files] == [
        "yellow_tripdata_2024-01.parquet",
        "yellow_tripdata_2024-03.parquet",
    ]


def test_trip_files_raises_when_nothing_matches(tmp_path):
    with pytest.raises(FileNotFoundError):
        trip_files(str(tmp_path))


def test_read_trips_rejects_files_missing_columns(spark, tmp_path):
    path = tmp_path / "yellow_tripdata_2024-01.parquet"
    pq.write_table(pa.table({"trip_distance": [1.0]}), path)
    with pytest.raises(ValueError, match="missing required columns"):
        read_trips(spark, [str(path)])


def test_save_small_writes_parquet_and_csv(spark, tmp_path):
    table = save_small(spark.range(3), str(tmp_path), "numbers")
    assert table.num_rows == 3
    assert pq.read_table(tmp_path / "numbers.parquet").column("id").to_pylist() == [0, 1, 2]
    assert (tmp_path / "numbers.csv").read_text().splitlines()[0] == '"id"'


def test_save_small_refuses_large_results(spark, tmp_path):
    with pytest.raises(ValueError, match="not a small aggregate"):
        save_small(spark.range(11), str(tmp_path), "too_big", max_rows=10)
