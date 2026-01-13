import os

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq
from pyspark.sql import DataFrame

MAX_OUTPUT_ROWS = 100_000


def save_small(df: DataFrame, out_dir: str, name: str, max_rows: int = MAX_OUTPUT_ROWS) -> pa.Table:
    """Writes an aggregated result as single Parquet and CSV files.

    Report outputs are small aggregates, so they are collected to the driver and written with
    Arrow. This yields one file per report instead of a folder of part files, and works on
    Windows, where Spark's own writer needs winutils.exe.
    """
    table = df.limit(max_rows + 1).toArrow()
    if table.num_rows > max_rows:
        raise ValueError(f"{name} has more than {max_rows:,} rows; it is not a small aggregate")
    os.makedirs(out_dir, exist_ok=True)
    pq.write_table(table, os.path.join(out_dir, f"{name}.parquet"))
    pa_csv.write_csv(table, os.path.join(out_dir, f"{name}.csv"))
    return table


def to_markdown(table: pa.Table, max_rows: int = 20) -> str:
    rows = table.slice(0, max_rows).to_pylist()
    header = "| " + " | ".join(table.column_names) + " |"
    divider = "|" + "---|" * len(table.column_names)
    body = ["| " + " | ".join(_fmt(row[c]) for c in table.column_names) + " |" for row in rows]
    return "\n".join([header, divider, *body])


def _fmt(value) -> str:
    if isinstance(value, float):
        return f"{value:,.2f}"
    if isinstance(value, int):
        return f"{value:,}"
    return "" if value is None else str(value)
