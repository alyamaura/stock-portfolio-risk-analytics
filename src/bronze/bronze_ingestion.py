from pathlib import Path
import sys
import json
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Project root
PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.config import (
    LANDING_DIR,
    BRONZE_DIR,
    SPARK_CONFIG,
)

from src.data_platform.schemas.bronze_schema import (
    EMITEN_SCHEMA,
    HARGA_HARIAN_SCHEMA,
    INDEKS_HARIAN_SCHEMA,
    INVESTOR_SCHEMA,
    TRANSAKSI_SCHEMA,
)


# ============================================================
# SOURCE CONFIGURATION
# ============================================================

SOURCE_DIR = LANDING_DIR / "generated"

TABLE_CONFIG = {
    "emiten": {
        "file": "emiten.csv",
        "schema": EMITEN_SCHEMA,
        "required": ["ticker", "company_name", "sector"],
        "partition": None,
    },
    "investor": {
        "file": "investor.csv",
        "schema": INVESTOR_SCHEMA,
        "required": ["investor_id"],
        "partition": None,
    },
    "indeks_harian": {
        "file": "indeks_harian.csv",
        "schema": INDEKS_HARIAN_SCHEMA,
        "required": ["index_code", "date"],
        "partition": ["year", "month"],
    },
    "harga_harian": {
        "file": "price_history.csv",
        "schema": HARGA_HARIAN_SCHEMA,
        "required": ["ticker", "date"],
        "partition": ["year", "month"],
    },
    "transaksi": {
        "file": "transaksi.csv",
        "schema": TRANSAKSI_SCHEMA,
        "required": ["id_order", "waktu_order", "id_investor", "kode"],
        "partition": ["year", "month"],
    },
}


# ============================================================
# SPARK SESSION
# ============================================================

def create_spark_session():

    return (
        SparkSession.builder
        .appName(SPARK_CONFIG["app_name"] + "-Bronze")
        .master(SPARK_CONFIG["master"])
        .config(
            "spark.sql.shuffle.partitions",
            str(SPARK_CONFIG["shuffle_partitions"])
        )
        .config(
            "spark.default.parallelism",
            str(SPARK_CONFIG["default_parallelism"])
        )
        .config(
            "spark.sql.adaptive.enabled",
            str(SPARK_CONFIG["adaptive_enabled"]).lower()
        )
        .config(
            "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version",
            "2"
        )
        .config(
            "spark.hadoop.mapreduce.fileoutputcommitter.cleanup-failures.ignored",
            "true"
        )
        .getOrCreate()
    )

# ============================================================
# READ CSV USING EXPLICIT SCHEMA
# ============================================================

def read_source(spark, table_name, config):

    source_file = SOURCE_DIR / config["file"]

    if not source_file.exists():
        raise FileNotFoundError(
            f"Source file not found: {source_file}"
        )

    df = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("dateFormat", "yyyy-MM-dd")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(config["schema"])
        .csv(str(source_file))
    )

    return df


# ============================================================
# DATA VALIDATION
# ============================================================


def validate_data(spark, df, table_name, required_columns):

    # Check required fields
    required_condition = None

    for column in required_columns:
        condition = (
            F.col(column).isNull()
            | (F.trim(F.col(column).cast("string")) == "")
        )

        required_condition = (
            condition
            if required_condition is None
            else required_condition | condition
        )

    # Non-transaction tables
    if table_name != "transaksi":

        df = df.withColumn(
            "_rejection_reason",
            F.when(
                required_condition,
                F.lit("Missing required field")
            )
        )

    else:
        # Get valid tickers from emiten source
        valid_tickers = (
            spark.read
            .option("header", True)
            .schema(EMITEN_SCHEMA)
            .csv(str(SOURCE_DIR / "emiten.csv"))
            .select(F.col("ticker").alias("_valid_ticker"))
            .distinct()
        )

        # Check ticker validity
        df = df.join(
            F.broadcast(valid_tickers),
            df["kode"] == valid_tickers["_valid_ticker"],
            "left"
        )

        # Detect duplicate order IDs
        duplicate_window = (
            Window
            .partitionBy("id_order")
            .orderBy(F.col("waktu_order").asc_nulls_last())
        )

        df = df.withColumn(
            "_duplicate_rank",
            F.row_number().over(duplicate_window)
        )

        # Quality conditions
        invalid_price = (
            F.col("harga").isNull()
            | (F.col("harga") <= 0)
        )

        invalid_lot = (
            F.col("lot").isNull()
            | (F.col("lot") <= 0)
            | ((F.col("lot") % 1) != 0)
        )

        invalid_ticker = F.col("_valid_ticker").isNull()

        weekend_order = F.dayofweek(
            F.col("waktu_order")
        ).isin(1, 7)

        duplicate_order = F.col("_duplicate_rank") > 1

        # Collect rejection reasons
        reasons = F.concat_ws(
            "; ",
            F.when(required_condition, "Missing required field"),
            F.when(duplicate_order, "Duplicate order ID"),
            F.when(invalid_price, "Invalid price"),
            F.when(invalid_lot, "Invalid lot"),
            F.when(invalid_ticker, "Invalid ticker"),
            F.when(weekend_order, "Weekend transaction")
        )

        df = df.withColumn(
            "_rejection_reason",
            F.when(F.length(reasons) > 0, reasons)
        )

        # Remove helper columns
        df = df.drop("_valid_ticker", "_duplicate_rank")

    valid_df = df.filter(
        F.col("_rejection_reason").isNull()
    ).drop("_rejection_reason")

    rejected_df = df.filter(
        F.col("_rejection_reason").isNotNull()
    )

    return valid_df, rejected_df

# ============================================================
# BRONZE INGESTION
# ============================================================

def ingest_table(spark, table_name, config):

    print("\n" + "=" * 60)
    print(f"INGESTING TABLE: {table_name.upper()}")
    print("=" * 60)

    df = read_source(spark, table_name, config)

    total_rows = df.count()

    valid_df, rejected_df = validate_data(
        spark,
        df,
        table_name,
        config["required"]
    )

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    # Add ingestion metadata.
    valid_df = (
        valid_df
        .withColumn(
            "_ingested_at",
            F.current_timestamp()
        )
        .withColumn(
            "_source",
            F.lit(config["file"])
        )
    )

    # Add partition columns for historical datasets.
    if config["partition"]:

        date_column = (
            "date"
            if "date" in valid_df.columns
            else "waktu_order"
        )

        valid_df = (
            valid_df
            .withColumn("year", F.year(F.col(date_column)))
            .withColumn("month", F.month(F.col(date_column)))
        )

    # Save valid data.
    output_path = BRONZE_DIR / table_name

    writer = (
        valid_df.write
        .mode("overwrite")
        .format("parquet")
    )

    if config["partition"]:
        writer = writer.partitionBy(*config["partition"])

    writer.save(str(output_path))

    # Save rejected data separately.
    rejected_path = (
        BRONZE_DIR / "_rejected" / table_name
    )

    (
        rejected_df.withColumn(
            "_rejected_at",
            F.current_timestamp()
        )
        .write
        .mode("overwrite")
        .parquet(str(rejected_path))
    )

    report = {
        "table": table_name,
        "source": config["file"],
        "total_rows": total_rows,
        "valid_rows": valid_count,
        "rejected_rows": rejected_count,
        "output_path": str(output_path),
        "status": "SUCCESS",
    }

    print(f"Total rows    : {total_rows:,}")
    print(f"Valid rows    : {valid_count:,}")
    print(f"Rejected rows : {rejected_count:,}")
    print(f"Output        : {output_path}")

    return report


# ============================================================
# MAIN PIPELINE
# ============================================================

def run_bronze_ingestion():

    spark = create_spark_session()

    spark.sparkContext.setLogLevel("WARN")

    reports = []

    started_at = datetime.now()

    try:

        print("=" * 60)
        print("BRONZE DATA INGESTION PIPELINE")
        print("=" * 60)

        BRONZE_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        for table_name, config in TABLE_CONFIG.items():

            report = ingest_table(
                spark,
                table_name,
                config
            )

            reports.append(report)

        # Save ingestion report.
        report_path = (
            BRONZE_DIR / "ingestion_report.json"
        )

        report_path.write_text(
            json.dumps(reports, indent=4),
            encoding="utf-8"
        )

        elapsed = (
            datetime.now() - started_at
        ).total_seconds()

        print("\n" + "=" * 60)
        print("BRONZE INGESTION SUMMARY")
        print("=" * 60)

        for report in reports:

            print(
                f"{report['table']:20} "
                f"{report['valid_rows']:>12,} valid | "
                f"{report['rejected_rows']:>8,} rejected"
            )

        print(f"\nTotal duration: {elapsed:.2f} seconds")
        print("Bronze ingestion completed successfully.")

    finally:

        spark.stop()


if __name__ == "__main__":
    run_bronze_ingestion()
