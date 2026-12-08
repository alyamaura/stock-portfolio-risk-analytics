from pathlib import Path
import sys
import json
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.config import BRONZE_DIR, SILVER_DIR, SPARK_CONFIG


# ============================================================
# CONFIGURATION
# ============================================================

TABLES = {
    "emiten": {
        "key": ["ticker"],
        "required": ["ticker", "company_name", "sector"],
    },
    "investor": {
        "key": ["investor_id"],
        "required": ["investor_id", "risk_profile"],
    },
    "indeks_harian": {
        "key": ["index_code", "date"],
        "required": ["index_code", "date", "close_value"],
    },
    "harga_harian": {
        "key": ["ticker", "date"],
        "required": ["ticker", "date", "open", "high", "low", "close"],
    },
    "transaksi": {
        "key": ["id_order"],
        "required": [
            "id_order", "waktu_order", "id_investor",
            "kode", "lot", "harga"
        ],
    },
}


# ============================================================
# SPARK SESSION
# ============================================================

def create_spark_session():

    return (
        SparkSession.builder
        .appName(SPARK_CONFIG["app_name"] + "-Silver")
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
        .getOrCreate()
    )


# ============================================================
# LOAD BRONZE
# ============================================================

def load_bronze(table_name):

    source = BRONZE_DIR / table_name

    if not source.exists():
        raise FileNotFoundError(
            f"Bronze source not found: {source}"
        )

    return SparkSession.getActiveSession().read.parquet(
        str(source)
    )


# ============================================================
# DATA QUALITY
# ============================================================

def transform_table(spark, table_name, config, valid_tickers):

    print("\n" + "=" * 60)
    print(f"SILVER TRANSFORMATION: {table_name.upper()}")
    print("=" * 60)

    df = load_bronze(table_name)

    total_rows = df.count()

    # Required fields
    reasons = []

    for column in config["required"]:

        condition = (
            F.col(column).isNull()
            | (F.trim(F.col(column).cast("string")) == "")
        )

        reasons.append(
            F.when(condition, F.lit(f"Missing {column}"))
        )

    # Table-specific validation
    if table_name == "emiten":

        pass

    elif table_name == "investor":

        invalid_age = (
            F.col("age").isNull()
            | (F.col("age") <= 0)
        )

        reasons.append(
            F.when(invalid_age, "Invalid age")
        )

    elif table_name == "indeks_harian":

        reasons.append(
            F.when(
                F.col("close_value").isNull()
                | (F.col("close_value") <= 0),
                "Invalid index value"
            )
        )

    elif table_name == "harga_harian":

        invalid_price = (
            (F.col("open") <= 0)
            | (F.col("high") <= 0)
            | (F.col("low") <= 0)
            | (F.col("close") <= 0)
            | (F.col("high") < F.col("low"))
            | (F.col("high") < F.col("open"))
            | (F.col("high") < F.col("close"))
            | (F.col("low") > F.col("open"))
            | (F.col("low") > F.col("close"))
        )

        reasons.append(
            F.when(invalid_price, "Invalid OHLC values")
        )

    elif table_name == "transaksi":

        invalid_lot = (
            F.col("lot").isNull()
            | (F.col("lot") <= 0)
            | ((F.col("lot") % 1) != 0)
        )

        invalid_price = (
            F.col("harga").isNull()
            | (F.col("harga") <= 0)
        )

        weekend = F.dayofweek(
            F.col("waktu_order")
        ).isin(1, 7)

        reasons.append(
            F.when(invalid_lot, "Invalid lot")
        )

        reasons.append(
            F.when(invalid_price, "Invalid price")
        )

        reasons.append(
            F.when(weekend, "Weekend transaction")
        )

    # Validate ticker relationship
    if table_name in ["harga_harian", "transaksi"]:

        ticker_column = (
            "ticker" if table_name == "harga_harian" else "kode"
        )

        df = df.join(
            F.broadcast(valid_tickers),
            F.col(ticker_column) == F.col("_valid_ticker"),
            "left"
        )

        reasons.append(
            F.when(
                F.col("_valid_ticker").isNull(),
                "Unregistered ticker"
            )
        )

    # Combine rejection reasons
    combined_reasons = F.concat_ws("; ", *reasons)

    df = df.withColumn(
        "_rejection_reason",
        F.when(
            F.length(combined_reasons) > 0,
            combined_reasons
        )
    )
    
    if "_valid_ticker" in df.columns:
        df = df.drop("_valid_ticker")

    # Separate valid and rejected records
    valid_df = df.filter(
        F.col("_rejection_reason").isNull()
    ).drop("_rejection_reason")

    rejected_df = df.filter(
        F.col("_rejection_reason").isNotNull()
    ).withColumn(
        "_rejected_at",
        F.current_timestamp()
    )

    # Deduplication
    key_columns = config["key"]

    duplicate_window = (
        Window
        .partitionBy(*key_columns)
        .orderBy(*[
            F.col(column).asc_nulls_last()
            for column in key_columns
        ])
    )

    valid_df = (
        valid_df
        .withColumn(
            "_row_number",
            F.row_number().over(duplicate_window)
        )
    )

    duplicate_df = (
        valid_df
        .filter(F.col("_row_number") > 1)
        .drop("_row_number")
        .withColumn(
            "_rejection_reason",
            F.lit("Duplicate primary key")
        )
        .withColumn(
            "_rejected_at",
            F.current_timestamp()
        )
    )

    valid_df = (
        valid_df
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    rejected_df = rejected_df.unionByName(
        duplicate_df,
        allowMissingColumns=True
    )

    # Add processing metadata
    valid_df = (
        valid_df
        .withColumn("_processed_at", F.current_timestamp())
        .withColumn("_source_layer", F.lit("bronze"))
    )

    # Partition historical tables
    if table_name in [
        "indeks_harian",
        "harga_harian",
        "transaksi"
    ]:

        date_column = (
            "date"
            if table_name != "transaksi"
            else "waktu_order"
        )

        if "year" not in valid_df.columns:
            valid_df = valid_df.withColumn(
                "year", F.year(F.col(date_column))
            )

        if "month" not in valid_df.columns:
            valid_df = valid_df.withColumn(
                "month", F.month(F.col(date_column))
            )

    # Save Silver
    output_path = SILVER_DIR / f"silver_{table_name}"

    writer = (
        valid_df.write
        .mode("overwrite")
        .format("parquet")
    )

    if table_name in [
        "indeks_harian",
        "harga_harian",
        "transaksi"
    ]:
        writer = writer.partitionBy("year", "month")

    writer.save(str(output_path))

    # Save rejected
    rejected_path = (
        SILVER_DIR / "_rejected" / table_name
    )

    (
        rejected_df.write
        .mode("overwrite")
        .parquet(str(rejected_path))
    )

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    report = {
        "table": table_name,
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

def run_silver_transformation():

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    started_at = datetime.now()
    reports = []

    try:

        SILVER_DIR.mkdir(parents=True, exist_ok=True)

        # Load registered tickers
        emiten = load_bronze("emiten")

        valid_tickers = (
            emiten
            .select(F.col("ticker").alias("_valid_ticker"))
            .distinct()
        )

        for table_name, config in TABLES.items():

            report = transform_table(
                spark,
                table_name,
                config,
                valid_tickers
            )

            reports.append(report)

        # Save report
        report_path = SILVER_DIR / "transformation_report.json"

        report_path.write_text(
            json.dumps(reports, indent=4),
            encoding="utf-8"
        )

        elapsed = (
            datetime.now() - started_at
        ).total_seconds()

        print("\n" + "=" * 60)
        print("SILVER TRANSFORMATION SUMMARY")
        print("=" * 60)

        for report in reports:
            print(
                f"{report['table']:20} "
                f"{report['valid_rows']:>12,} valid | "
                f"{report['rejected_rows']:>8,} rejected"
            )

        print(f"\nTotal duration: {elapsed:.2f} seconds")
        print("Silver transformation completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    run_silver_transformation()
