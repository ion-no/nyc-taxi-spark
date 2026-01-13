import os
import sys

from pyspark.sql import SparkSession


def build_spark(
    app_name: str = "nyc-taxi-spark",
    master: str = "local[*]",
    driver_memory: str = "6g",
    extra_conf: dict[str, str] | None = None,
) -> SparkSession:
    # Python UDF workers must run this interpreter; on Windows "python3" can resolve to a different install.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
