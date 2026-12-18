from pathlib import Path
import sys
import json
import logging
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.config import BRONZE_DIR, SILVER_DIR, SPARK_CONFIG

# Developer 1 log locations. PROJECT_ROOT assumes this file is under src/<module>/.
DATA_ENGINEERING_LOG_DIR = PROJECT_ROOT / "logs" / "data-engineering"
BRONZE_LOG_DIR = DATA_ENGINEERING_LOG_DIR / "bronze"
SILVER_LOG_DIR = DATA_ENGINEERING_LOG_DIR / "silver"
REPORT_DIR = DATA_ENGINEERING_LOG_DIR / "reports"


def setup_logger():
    """Write the same log stream to the terminal and a timestamped file."""
    for directory in (BRONZE_LOG_DIR, SILVER_LOG_DIR, REPORT_DIR):
        directory.mkdir(parents=True, exist_ok=True)

    run_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = SILVER_LOG_DIR / f"silver_{run_timestamp}.log"

    logger = logging.getLogger("data_engineering.silver")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    # Avoid duplicate output if the pipeline is invoked more than once
    # in the same Python process.
    for handler in logger.handlers[:]:
        handler.close()
        logger.removeHandler(handler)

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)
    logger.info("Silver pipeline logger initialized")
    logger.info("Log file: %s", log_path)
    return logger, run_timestamp, log_path


LOGGER = logging.getLogger("data_engineering.silver")


# ============================================================
# CONFIGURATION
# ============================================================
HOLIDAY_FILE = PROJECT_ROOT / "config" / "market_calendar" / "market_calendar_idx_2023_2027.csv"

TABLES = {
    "emiten": {"key": ["ticker"], "required": ["ticker", "company_name", "sector"]},
    "investor": {"key": ["investor_id"], "required": ["investor_id", "risk_profile"]},
    "indeks_harian": {"key": ["index_code", "date"], "required": ["index_code", "date", "close_value"]},
    "harga_harian": {"key": ["ticker", "date"], "required": ["ticker", "date", "open", "high", "low", "close"]},
    "harga_intraday": {"key": ["ticker", "timestamp"], "required": ["timestamp", "ticker", "price", "volume"]},
    "transaksi": {"key": ["id_order"], "required": ["id_order", "waktu_order", "id_investor", "kode", "lot", "harga"]},
    "dividen": {"key": ["ticker", "cum_date"], "required": ["ticker", "cum_date", "dividend_per_share"]},
}

# Expected logical types used by the Silver contract. Optional fields are
# validated when present; required fields are checked separately per table.
TYPE_RULES = {
    "emiten": {"ticker": "string", "company_name": "string", "sector": "string",
               "market_cap": "double", "listing_date": "date"},
    "investor": {"investor_id": "string", "risk_profile": "string", "age": "int",
                 "initial_balance": "double"},
    "indeks_harian": {"index_code": "string", "date": "date", "close_value": "double"},
    "harga_harian": {"ticker": "string", "date": "date", "open": "double", "high": "double",
                     "low": "double", "close": "double", "volume": "long"},
    "harga_intraday": {"ticker": "string", "timestamp": "timestamp", "price": "double", "volume": "long"},
    "transaksi": {"id_order": "string", "waktu_order": "timestamp", "id_investor": "string",
                  "kode": "string", "lot": "double", "harga": "double", "sisi": "string"},
    "dividen": {"ticker": "string", "cum_date": "date", "dividend_per_share": "double"},
}


def validate_required_columns(df, table_name, config):
    """Fail early with a clear message when a required contract column is absent."""
    missing = [column for column in config["required"] if column not in df.columns]
    missing_keys = [column for column in config["key"] if column not in df.columns]
    missing = sorted(set(missing + missing_keys))
    if missing:
        raise ValueError(
            f"Silver schema validation failed for {table_name}: missing columns {missing}"
        )


def standardize_and_validate_types(df, table_name):
    """Standardize common string fields and cast known fields to contract types.

    Values that cannot be cast are retained as rejected records via the returned
    rejection expressions instead of silently disappearing.
    """
    type_reasons = []
    rules = TYPE_RULES.get(table_name, {})

    for column, target_type in rules.items():
        if column not in df.columns:
            continue

        original = F.col(column)
        if target_type == "date":
            converted = F.to_date(original)
        elif target_type == "timestamp":
            converted = F.to_timestamp(original)
        else:
            converted = original.cast(target_type)

        invalid_cast = original.isNotNull() & converted.isNull()
        type_reasons.append(
            F.when(invalid_cast, F.lit(f"Invalid {target_type} format: {column}"))
        )
        df = df.withColumn(column, converted)

    # Normalize identifiers and categorical values for consistent joins/filters.
    for column in ("ticker", "kode", "index_code", "investor_id", "id_investor", "id_order"):
        if column in df.columns:
            df = df.withColumn(column, F.upper(F.trim(F.col(column).cast("string"))))

    for column in ("risk_profile", "sisi"):
        if column in df.columns:
            df = df.withColumn(column, F.upper(F.trim(F.col(column).cast("string"))))

    for column in ("company_name", "sector"):
        if column in df.columns:
            df = df.withColumn(column, F.trim(F.col(column).cast("string")))

    return df, type_reasons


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
# LOAD BRONZE AND REFERENCE DATA
# ============================================================
def load_bronze(spark, table_name):
    source = BRONZE_DIR / table_name
    if not source.exists():
        raise FileNotFoundError(f"Bronze source not found: {source}")
    return spark.read.parquet(str(source))


def load_holiday_dates(spark):
    """Load BEI holidays from the market calendar CSV."""

    if not HOLIDAY_FILE.exists():
        LOGGER.warning(
            "BEI holiday calendar missing (%s). Weekend checks are active, "
            "but national and special BEI holidays cannot yet be validated.",
            HOLIDAY_FILE
        )
        return None

    holidays = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(HOLIDAY_FILE))
    )

    required_columns = {"date", "is_trading_day"}
    missing = required_columns - set(holidays.columns)

    if missing:
        raise ValueError(
            f"BEI holiday CSV missing columns: {sorted(missing)}"
        )

    return (
        holidays
        .filter(
            F.lower(F.trim(F.col("is_trading_day"))) == "false"
        )
        .select(
            F.to_date("date", "yyyy-MM-dd").alias("_holiday_date")
        )
        .filter(F.col("_holiday_date").isNotNull())
        .distinct()
    )

def market_closed_condition(date_column, holiday_dates):
    weekend = F.dayofweek(F.to_date(F.col(date_column))).isin(1, 7)
    if holiday_dates is None:
        return weekend
    return weekend | F.col("_is_bei_holiday").isNotNull()


def add_holiday_flag(df, date_column, holiday_dates):
    if holiday_dates is None:
        return df.withColumn("_market_closed", F.dayofweek(F.to_date(F.col(date_column))).isin(1, 7))
    h = F.broadcast(holiday_dates.withColumn("_is_bei_holiday", F.lit(True)))
    return (df.join(h, F.to_date(F.col(date_column)) == F.col("_holiday_date"), "left")
            .withColumn("_market_closed", market_closed_condition(date_column, holiday_dates)))


def transform_table(spark, table_name, config, valid_tickers, valid_investors, holiday_dates):
    started = datetime.now()
    LOGGER.info("=" * 60)
    LOGGER.info("Starting table transformation: %s", table_name.upper())
    df = load_bronze(spark, table_name)
    validate_required_columns(df, table_name, config)
    total_rows = df.count()
    LOGGER.info("Input rows | table=%s | rows=%s", table_name, f"{total_rows:,}")

    # Apply contract type checks and standardization before business validation.
    df, type_reasons = standardize_and_validate_types(df, table_name)
    reasons = list(type_reasons)

    for column in config["required"]:
        missing = F.col(column).isNull() | (F.trim(F.col(column).cast("string")) == "")
        reasons.append(F.when(missing, F.lit(f"Missing {column}")))

    if table_name == "emiten":
        reasons += [
            F.when(F.length(F.trim("company_name")) < 2, "Invalid company name"),
            F.when(F.trim("sector") == "", "Invalid sector"),
        ]
        if "market_cap" in df.columns:
            reasons.append(F.when(F.col("market_cap").isNotNull() & (F.col("market_cap") < 0), "Negative market capitalization"))
        if "listing_date" in df.columns:
            reasons.append(F.when(F.col("listing_date") > F.current_date(), "Listing date in future"))

    elif table_name == "investor":
        reasons += [
            F.when(F.col("age").isNull() | (F.col("age") <= 0) | (F.col("age") > 120), "Invalid age"),
            F.when(~F.upper(F.trim(F.col("risk_profile"))).isin("CONSERVATIVE", "MODERATE", "AGGRESSIVE"), "Invalid risk profile"),
        ]
        if "initial_balance" in df.columns:
            reasons.append(F.when(F.col("initial_balance").isNotNull() & (F.col("initial_balance") < 0), "Negative initial balance"))

    elif table_name == "indeks_harian":
        reasons.append(F.when(F.col("close_value").isNull() | (F.col("close_value") <= 0), "Invalid index value"))
        df = add_holiday_flag(df, "date", holiday_dates)
        reasons.append(F.when(F.col("_market_closed"), "Market closed date"))

    elif table_name == "harga_harian":
        bad_ohlc = (F.col("open").isNull() | (F.col("open") <= 0) | F.col("high").isNull() | (F.col("high") <= 0) |
                    F.col("low").isNull() | (F.col("low") <= 0) | F.col("close").isNull() | (F.col("close") <= 0) |
                    (F.col("high") < F.col("low")) | (F.col("high") < F.col("open")) | (F.col("high") < F.col("close")) |
                    (F.col("low") > F.col("open")) | (F.col("low") > F.col("close")))
        reasons.append(F.when(bad_ohlc, "Invalid OHLC values"))
        if "volume" in df.columns:
            reasons.append(F.when(F.col("volume").isNotNull() & (F.col("volume") < 0), "Negative volume"))
        df = add_holiday_flag(df, "date", holiday_dates)
        reasons.append(F.when(F.col("_market_closed"), "Market closed date"))

    elif table_name == "harga_intraday":
        reasons += [
            F.when(F.col("price").isNull() | (F.col("price") <= 0), "Invalid intraday price"),
            F.when(F.col("volume").isNull() | (F.col("volume") < 0), "Invalid intraday volume"),
        ]
        df = add_holiday_flag(df, "timestamp", holiday_dates)
        reasons.append(F.when(F.col("_market_closed"), "Market closed timestamp"))
        # A late-event SLA cannot be inferred from historical event timestamps alone.
        # We deliberately do not compare old event time to current batch ingestion time.
        if "_ingested_at" not in df.columns:
            LOGGER.warning("Late-event SLA not evaluated: _ingested_at metadata is absent")
        else:
            LOGGER.warning("Late-event SLA not evaluated: no agreed lateness threshold is configured")

    elif table_name == "transaksi":
        reasons += [
            F.when(F.col("lot").isNull() | (F.col("lot") <= 0) | ((F.col("lot") % 1) != 0), "Invalid lot"),
            F.when(F.col("harga").isNull() | (F.col("harga") <= 0), "Invalid transaction price"),
            F.when(~F.upper(F.trim(F.col("sisi"))).isin("BUY", "SELL"), "Invalid transaction side"),
        ]
        df = add_holiday_flag(df, "waktu_order", holiday_dates)
        reasons.append(F.when(F.col("_market_closed"), "Market closed transaction"))
        df = df.join(F.broadcast(valid_investors), F.col("id_investor") == F.col("_valid_investor"), "left")
        reasons.append(F.when(F.col("_valid_investor").isNull(), "Unregistered investor"))

    elif table_name == "dividen":
        reasons.append(F.when(F.col("dividend_per_share").isNull() | (F.col("dividend_per_share") < 0), "Invalid dividend per share"))

    ticker_col = {"harga_harian": "ticker", "harga_intraday": "ticker", "transaksi": "kode", "dividen": "ticker"}.get(table_name)
    if ticker_col:
        df = df.join(F.broadcast(valid_tickers), F.upper(F.trim(F.col(ticker_col))) == F.col("_valid_ticker"), "left")
        reasons.append(F.when(F.col("_valid_ticker").isNull(), "Unregistered ticker"))

    combined = F.concat_ws("; ", *reasons)
    df = df.withColumn("_rejection_reason", F.when(F.length(combined) > 0, combined))
    # Keep helper flags until Spark evaluates the rejection expression.
    # Dropping them earlier causes UNRESOLVED_COLUMN for _market_closed.
    helper_columns = [
        c for c in (
            "_market_closed", "_valid_ticker", "_valid_investor",
            "_holiday_date", "_is_bei_holiday"
        )
        if c in df.columns
    ]
    valid_df = df.filter(F.col("_rejection_reason").isNull()).drop("_rejection_reason", *helper_columns)
    rejected_df = (df.filter(F.col("_rejection_reason").isNotNull())
                   .withColumn("_rejected_at", F.current_timestamp())
                   .drop(*helper_columns))

    order_expr = F.col("_ingested_at").desc_nulls_last() if "_ingested_at" in valid_df.columns else F.col(config["key"][0]).asc_nulls_last()
    w = Window.partitionBy(*config["key"]).orderBy(order_expr)
    numbered = valid_df.withColumn("_row_number", F.row_number().over(w))
    duplicate_df = (numbered.filter(F.col("_row_number") > 1).drop("_row_number")
                    .withColumn("_rejection_reason", F.lit("Duplicate primary key"))
                    .withColumn("_rejected_at", F.current_timestamp()))
    valid_df = numbered.filter(F.col("_row_number") == 1).drop("_row_number")
    rejected_df = rejected_df.unionByName(duplicate_df, allowMissingColumns=True)
    valid_df = valid_df.withColumn("_processed_at", F.current_timestamp()).withColumn("_source_layer", F.lit("bronze"))

    date_cols = {"indeks_harian": "date", "harga_harian": "date", "harga_intraday": "timestamp", "transaksi": "waktu_order", "dividen": "cum_date"}
    if table_name in date_cols:
        dc = date_cols[table_name]
        if "year" not in valid_df.columns:
            valid_df = valid_df.withColumn("year", F.year(F.col(dc)))
        if "month" not in valid_df.columns:
            valid_df = valid_df.withColumn("month", F.month(F.col(dc)))

    output_path = SILVER_DIR / f"silver_{table_name}"
    writer = valid_df.write.mode("overwrite").format("parquet")
    if table_name in date_cols:
        writer = writer.partitionBy("year", "month")
    writer.save(str(output_path))
    rejected_path = SILVER_DIR / "_rejected" / table_name
    rejected_df.write.mode("overwrite").parquet(str(rejected_path))

    valid_count, rejected_count = valid_df.count(), rejected_df.count()
    elapsed = (datetime.now() - started).total_seconds()
    LOGGER.info("Table completed | table=%s | total=%s | valid=%s | rejected=%s | duration=%.2fs",
                table_name, f"{total_rows:,}", f"{valid_count:,}", f"{rejected_count:,}", elapsed)
    LOGGER.info("Silver output | table=%s | path=%s", table_name, output_path)
    LOGGER.info("Rejected output | table=%s | path=%s", table_name, rejected_path)
    return {"table": table_name, "total_rows": total_rows, "valid_rows": valid_count,
            "rejected_rows": rejected_count, "output_path": str(output_path),
            "rejected_path": str(rejected_path), "duration_seconds": round(elapsed, 3), "status": "SUCCESS"}


# ============================================================
# MAIN PIPELINE
# ============================================================

def run_silver_transformation():

    logger, run_timestamp, log_path = setup_logger()
    started_at = datetime.now()
    reports = []
    spark = None
    status = "FAILED"

    report_path = REPORT_DIR / f"silver_transformation_report_{run_timestamp}.json"

    try:
        logger.info("Starting Developer 1 - Silver transformation")
        logger.info("Bronze directory: %s", BRONZE_DIR)
        logger.info("Silver directory: %s", SILVER_DIR)

        SILVER_DIR.mkdir(parents=True, exist_ok=True)

        logger.info("Initializing Spark session")
        spark = create_spark_session()
        spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session initialized | app=%s", SPARK_CONFIG["app_name"] + "-Silver")

        holiday_dates = load_holiday_dates(spark)
        holiday_validation_status = (
            "WEEKENDS_AND_BEI_HOLIDAYS" if holiday_dates is not None
            else "WEEKENDS_ONLY_BEI_CALENDAR_MISSING"
        )
        logger.info("Market calendar validation: %s", holiday_validation_status)
        logger.info("Late-event watermark: DEFERRED (current pipeline uses batch DataFrames)")
        logger.info("Loading registered tickers and investors from Bronze")
        emiten = load_bronze(spark, "emiten")
        investor = load_bronze(spark, "investor")
        valid_tickers = emiten.select(F.upper(F.trim(F.col("ticker"))).alias("_valid_ticker")).distinct()
        valid_investors = investor.select(F.col("investor_id").alias("_valid_investor")).distinct()

        for table_name, config in TABLES.items():
            logger.info("Processing table %s (%s/%s)", table_name, len(reports) + 1, len(TABLES))
            try:
                report = transform_table(spark, table_name, config, valid_tickers, valid_investors, holiday_dates)
                reports.append(report)
            except Exception:
                logger.exception("Transformation failed for table: %s", table_name)
                raise

        elapsed = (datetime.now() - started_at).total_seconds()
        status = "SUCCESS"
        summary = {
            "run_timestamp": run_timestamp,
            "pipeline": "silver_transformation",
            "developer": "data-engineering",
            "status": status,
            "started_at": started_at.isoformat(timespec="seconds"),
            "finished_at": datetime.now().isoformat(timespec="seconds"),
            "duration_seconds": round(elapsed, 3),
            "log_file": str(log_path),
            "contract_checks": {
                "required_columns": "VALIDATED_BEFORE_TRANSFORMATION",
                "known_field_types": "CAST_AND_INVALID_VALUES_REJECTED",
                "string_standardization": "TRIM_AND_UPPERCASE_FOR_IDENTIFIERS_AND_CATEGORIES",
                "market_calendar": holiday_validation_status,
                "intraday_watermark": "DEFERRED_UNTIL_STREAMING_PIPELINE_AND_WATERMARK_THRESHOLD_ARE_DEFINED",
            },
            "tables": reports,
        }

        # Keep the existing Silver report path for compatibility with downstream code.
        legacy_report_path = SILVER_DIR / "transformation_report.json"
        legacy_report_path.write_text(json.dumps(reports, indent=4), encoding="utf-8")
        report_path.write_text(json.dumps(summary, indent=4), encoding="utf-8")

        logger.info("=" * 60)
        logger.info("SILVER TRANSFORMATION SUMMARY")
        for report in reports:
            logger.info(
                "%s | %s valid | %s rejected | status=%s",
                report["table"], f"{report['valid_rows']:,}",
                f"{report['rejected_rows']:,}", report["status"],
            )
        logger.info("Total duration: %.2f seconds", elapsed)
        logger.info("JSON report: %s", report_path)
        logger.info("Silver transformation completed successfully")
        return summary

    except Exception:
        elapsed = (datetime.now() - started_at).total_seconds()
        logger.exception("Silver transformation pipeline failed")
        failure_summary = {
            "run_timestamp": run_timestamp,
            "pipeline": "silver_transformation",
            "developer": "data-engineering",
            "status": "FAILED",
            "started_at": started_at.isoformat(timespec="seconds"),
            "finished_at": datetime.now().isoformat(timespec="seconds"),
            "duration_seconds": round(elapsed, 3),
            "log_file": str(log_path),
            "tables": reports,
        }
        report_path.write_text(json.dumps(failure_summary, indent=4), encoding="utf-8")
        raise

    finally:
        if spark is not None:
            logger.info("Stopping Spark session")
            spark.stop()
            logger.info("Spark session stopped")
        for handler in logger.handlers[:]:
            handler.flush()


if __name__ == "__main__":
    run_silver_transformation()
