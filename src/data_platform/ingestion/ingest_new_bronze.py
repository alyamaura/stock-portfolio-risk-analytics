"""
Ingest the two newly generated datasets into Bronze Parquet.

This is intentionally additive: it writes only harga_intraday and dividen.
Existing Bronze tables are not overwritten.
Run from the project root inside the existing Silver/Bronze Spark image:
    python -m src.data_platform.ingestion.ingest_new_bronze
"""
import logging
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    DateType, DoubleType, LongType,
)

PROJECT_ROOT = Path(__file__).resolve().parents[3]
LANDING = PROJECT_ROOT / "data" / "landing" / "generated"
BRONZE = PROJECT_ROOT / "data" / "bronze"
LOG_DIR = PROJECT_ROOT / "logs" / "data-engineering" / "bronze"

SCHEMAS = {
    "harga_intraday": StructType([
        StructField("timestamp", TimestampType(), False),
        StructField("ticker", StringType(), False),
        StructField("price", DoubleType(), True),
        StructField("volume", LongType(), True),
    ]),
    "dividen": StructType([
        StructField("ticker", StringType(), False),
        StructField("cum_date", DateType(), False),
        StructField("dividend_per_share", DoubleType(), True),
    ]),
}


def build_logger():
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("data_engineering.bronze.ingestion")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
    )
    stream = logging.StreamHandler()
    stream.setFormatter(fmt)
    file = logging.FileHandler(
        LOG_DIR / f"bronze_new_tables_{datetime.now():%Y%m%d_%H%M%S}.log",
        encoding="utf-8",
    )
    file.setFormatter(fmt)
    logger.addHandler(stream)
    logger.addHandler(file)
    return logger


def ingest_one(spark, table, logger):
    source = LANDING / f"{table}.csv"
    target = BRONZE / table
    if not source.exists():
        raise FileNotFoundError(f"Generated CSV not found: {source}")

    logger.info("Reading %s", source)
    df = (
        spark.read
        .option("header", True)
        .option("mode", "FAILFAST")
        .schema(SCHEMAS[table])
        .csv(str(source))
    )

    # Preserve the project's existing Bronze metadata convention.
    df = (
        df.withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source", F.lit("synthetic"))
    )
    date_col = "timestamp" if table == "harga_intraday" else "cum_date"
    df = (
        df.withColumn("year", F.year(F.col(date_col)).cast("int"))
          .withColumn("month", F.month(F.col(date_col)).cast("int"))
    )

    count = df.count()
    if count == 0:
        raise ValueError(f"{table} contains zero rows; refusing to write.")

    # Overwrite only the named new table directory; never touch other tables.
    (
        df.write
        .mode("overwrite")
        .partitionBy("year", "month")
        .parquet(str(target))
    )
    logger.info("Bronze table ready | table=%s | rows=%s | path=%s",
                table, f"{count:,}", target)


def main():
    logger = build_logger()
    spark = None
    try:
        logger.info("Starting additive Bronze ingestion for 2 new tables")
        spark = (
            SparkSession.builder
            .appName("StockPortfolioRiskAnalytics-Bronze-NewTables")
            .getOrCreate()
        )
        for table in ("harga_intraday", "dividen"):
            ingest_one(spark, table, logger)
        logger.info("Additive Bronze ingestion completed successfully")
    except Exception:
        logger.exception("Bronze ingestion failed")
        raise
    finally:
        if spark is not None:
            spark.stop()
            logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
