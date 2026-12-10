
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    TimestampType,
    LongType,
    DoubleType,
    BooleanType,
)


# ============================================================
# BRONZE SCHEMA - RAW SOURCE DATA
# ============================================================

# 1. EMITEN
EMITEN_SCHEMA = StructType([
    StructField("ticker", StringType(), False),
    StructField("company_name", StringType(), False),
    StructField("sector", StringType(), False),
    StructField("listing_date", DateType(), True),
    StructField("market_cap", DoubleType(), True),
    StructField("is_active", BooleanType(), True),
])


# 2. HARGA HARIAN
HARGA_HARIAN_SCHEMA = StructType([
    StructField("ticker", StringType(), False),
    StructField("date", DateType(), False),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("adjusted_close", DoubleType(), True),
    StructField("volume", LongType(), True),
    StructField("daily_return", DoubleType(), True),
])


# 3. HARGA INTRADAY
HARGA_INTRADAY_SCHEMA = StructType([
    StructField("timestamp", TimestampType(), False),
    StructField("ticker", StringType(), False),
    StructField("price", DoubleType(), True),
    StructField("volume", LongType(), True),
])


# 4. INDEKS HARIAN
INDEKS_HARIAN_SCHEMA = StructType([
    StructField("index_code", StringType(), False),
    StructField("index_name", StringType(), True),
    StructField("date", DateType(), False),
    StructField("close_value", DoubleType(), True),
    StructField("daily_return", DoubleType(), True),
])


# 5. INVESTOR
INVESTOR_SCHEMA = StructType([
    StructField("investor_id", StringType(), False),
    StructField("investor_name", StringType(), True),
    StructField("age", LongType(), True),
    StructField("risk_profile", StringType(), True),
    StructField("registration_date", DateType(), True),
    StructField("initial_balance", DoubleType(), True),
    StructField("provinsi", StringType(), True),
    StructField("pulau", StringType(), True),
])


# 6. TRANSAKSI
TRANSAKSI_SCHEMA = StructType([
    StructField("id_order", StringType(), False),
    StructField("waktu_order", TimestampType(), False),
    StructField("id_investor", StringType(), False),
    StructField("kode", StringType(), False),
    StructField("sisi", StringType(), True),
    StructField("lot", DoubleType(), True),
    StructField("harga", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("fee", DoubleType(), True),
])


# 7. DIVIDEN
DIVIDEN_SCHEMA = StructType([
    StructField("ticker", StringType(), False),
    StructField("cum_date", DateType(), False),
    StructField("dividend_per_share", DoubleType(), True),
])


# ============================================================
# SCHEMA REGISTRY
# ============================================================

BRONZE_SCHEMAS = {
    "emiten": EMITEN_SCHEMA,
    "harga_harian": HARGA_HARIAN_SCHEMA,
    "harga_intraday": HARGA_INTRADAY_SCHEMA,
    "indeks_harian": INDEKS_HARIAN_SCHEMA,
    "investor": INVESTOR_SCHEMA,
    "transaksi": TRANSAKSI_SCHEMA,
    "dividen": DIVIDEN_SCHEMA,
}


def get_bronze_schema(table_name: str) -> StructType:
    schema = BRONZE_SCHEMAS.get(table_name)

    if schema is None:
        raise ValueError(
            f"Schema untuk tabel '{table_name}' tidak ditemukan."
        )

    return schema


def show_schema_summary():
    for table_name, schema in BRONZE_SCHEMAS.items():
        print(f"\nTabel: {table_name}")

        for field in schema.fields:
            nullable = "NULL" if field.nullable else "NOT NULL"

            print(
                f"  - {field.name}: "
                f"{field.dataType.simpleString()} ({nullable})"
            )


if __name__ == "__main__":
    show_schema_summary()
    