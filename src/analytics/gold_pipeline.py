"""
Gold Layer Quantitative Risk & OLAP Analytics Module (R2.1 - R2.3).

100% Native PySpark implementation:
- Tidak menggunakan Pandas, NumPy, maupun `.toPandas()`.
- Menggunakan parameter bursa standar proyek: TRADING_DAYS_PER_YEAR = 242.
- Menyediakan OLAP `.cube()` 3 dimensi (bulan x sektor x profil_risiko, gid=0..7).
- Mengimplementasikan metode orisinal kandidat HKI:
  Regime-Calibrated Portfolio Tail-Risk Score (RC-PTRS) & `gold_hki_benchmark`.
- Menyediakan tabel pendukung dashboard Streamlit (K1-K7, data quality, metadata).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime
from pathlib import Path

if os.name == "nt":
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.config import DATA_DIR, GOLD_DIR, SILVER_DIR, SPARK_CONFIG

FIXTURE_SILVER_DIR = DATA_DIR / "fixtures" / "silver"
RISK_FREE_RATE_ANNUAL = 0.06
TRADING_DAYS_PER_YEAR = 242
LOT_SIZE = 100
PERCENTILE_ACCURACY = 10000

PROVINSI_TO_PULAU: dict[str, str] = {
    "Aceh": "Sumatera", "Sumatera Utara": "Sumatera", "Sumatera Barat": "Sumatera",
    "Riau": "Sumatera", "Kepulauan Riau": "Sumatera", "Jambi": "Sumatera",
    "Sumatera Selatan": "Sumatera", "Bangka Belitung": "Sumatera",
    "Bengkulu": "Sumatera", "Lampung": "Sumatera",
    "DKI Jakarta": "Jawa", "Jawa Barat": "Jawa", "Banten": "Jawa",
    "Jawa Tengah": "Jawa", "DI Yogyakarta": "Jawa", "Jawa Timur": "Jawa",
    "Kalimantan Barat": "Kalimantan", "Kalimantan Tengah": "Kalimantan",
    "Kalimantan Selatan": "Kalimantan", "Kalimantan Timur": "Kalimantan",
    "Kalimantan Utara": "Kalimantan",
    "Sulawesi Utara": "Sulawesi", "Gorontalo": "Sulawesi", "Sulawesi Tengah": "Sulawesi",
    "Sulawesi Barat": "Sulawesi", "Sulawesi Selatan": "Sulawesi", "Sulawesi Tenggara": "Sulawesi",
    "Bali": "Bali-Nusa Tenggara", "Nusa Tenggara Barat": "Bali-Nusa Tenggara",
    "Nusa Tenggara Timur": "Bali-Nusa Tenggara",
    "Maluku": "Maluku-Papua", "Maluku Utara": "Maluku-Papua",
    "Papua": "Maluku-Papua", "Papua Barat": "Maluku-Papua",
}


def resolve_silver_dir(source_mode: str = "silver") -> Path:
    if source_mode == "fixture":
        return FIXTURE_SILVER_DIR
    if source_mode == "silver":
        return SILVER_DIR
    raise ValueError(f"Mode sumber tidak dikenal: {source_mode}. Pilih 'fixture' atau 'silver'.")


def ensure_pulau_spark(df_investor: DataFrame) -> DataFrame:
    """Memastikan kolom `provinsi` dan `pulau` tersedia pada DataFrame PySpark investor."""
    df = df_investor
    if "provinsi" not in df.columns:
        df = df.withColumn("provinsi", F.lit("DKI Jakarta"))
    else:
        df = df.withColumn(
            "provinsi",
            F.coalesce(F.nullif(F.trim(F.col("provinsi")), F.lit("")), F.lit("DKI Jakarta")),
        )

    if "pulau" not in df.columns:
        mapping_expr = F.create_map(
            *[item for k, v in PROVINSI_TO_PULAU.items() for item in (F.lit(k), F.lit(v))]
        )
        df = df.withColumn(
            "pulau",
            F.coalesce(mapping_expr[F.col("provinsi")], F.lit("Lainnya")),
        )
    else:
        df = df.withColumn(
            "pulau",
            F.coalesce(F.nullif(F.trim(F.col("pulau")), F.lit("")), F.lit("Lainnya")),
        )
    return df


def compute_rc_ptrs_spark(
    df: DataFrame,
    cvar_col: str = "cvar_95_harian",
    hhi_col: str = "_hhi",
    vol_daily_col: str = "_vol_daily",
    sigma_recent_col: str = "_sigma_recent",
    avg_corr_col: str = "_avg_positive_corr",
    output_col: str = "regime_adjusted_risk_score",
) -> DataFrame:
    """
    [METODE ORISINAL KANDIDAT HKI - R2.3]
    Menghitung Regime-Calibrated Portfolio Tail-Risk Score (RC-PTRS) [0, 100]
    menggunakan ekspresi vektorisasi native PySpark.
    """
    w1, w2, w3 = 0.45, 0.30, 0.25

    cvar_norm = F.least(
        F.lit(1.0),
        F.greatest(F.lit(0.0), F.coalesce(F.col(cvar_col), F.lit(0.0)) / F.lit(8.0)),
    )
    hhi_norm = F.least(
        F.lit(1.0),
        F.greatest(F.lit(0.0), F.coalesce(F.col(hhi_col), F.lit(1.0))),
    )
    vol_ratio = F.when(
        F.col(vol_daily_col) > F.lit(1e-8),
        F.coalesce(F.col(sigma_recent_col), F.col(vol_daily_col)) / F.col(vol_daily_col),
    ).otherwise(F.lit(1.0))

    avg_corr = F.least(
        F.lit(1.0),
        F.greatest(F.lit(0.0), F.coalesce(F.col(avg_corr_col), F.lit(1.0))),
    )
    regime_contagion = F.least(
        F.lit(1.0),
        F.greatest(F.lit(0.0), (vol_ratio * avg_corr) / F.lit(1.5)),
    )

    raw_score = F.lit(100.0) * (
        F.lit(w1) * cvar_norm
        + F.lit(w2) * hhi_norm
        + F.lit(w3) * regime_contagion
    )

    return df.withColumn(
        output_col,
        F.round(F.least(F.lit(100.0), F.greatest(F.lit(0.0), raw_score)), 2),
    )


def build_cube_transaksi(
    transaksi: DataFrame,
    emiten: DataFrame,
    investor: DataFrame,
    computed_at: datetime,
    harga: DataFrame | None = None,
) -> DataFrame:
    """
    [R2.1] OLAP Cube 3 dimensi: (`bulan`, `sektor`, `profil_risiko`).
    Bitmask `gid = 4*a_bulan + 2*a_sektor + 1*a_profil`:
    - `gid = 7` adalah total keseluruhan (sama dengan total Silver).
    - `gid = 0` adalah sel paling rinci (bulan x sektor x profil_risiko).
    Memuat kolom aditif murni: `n_order`, `n_batal`, `nilai_transaksi`, `total_fee`, `sum_return`, `n_return`.
    """
    inv_geo = ensure_pulau_spark(investor).select(
        F.col("investor_id").alias("_inv_id"),
        F.col("risk_profile").alias("profil_risiko"),
    )
    emiten_sec = emiten.select(
        F.col("ticker").alias("_ticker"),
        F.col("sector").alias("sektor"),
    )

    tx_prep = transaksi.withColumn(
        "is_filled", F.upper(F.col("status")) == F.lit("FILLED")
    ).withColumn(
        "nilai_val",
        F.when(
            F.col("is_filled"),
            F.col("lot").cast("double") * F.lit(LOT_SIZE) * F.col("harga").cast("double"),
        ).otherwise(F.lit(0.0)),
    ).withColumn(
        "fee_val",
        F.when(
            F.col("is_filled"),
            F.coalesce(F.col("fee").cast("double"), F.lit(0.0)),
        ).otherwise(F.lit(0.0)),
    )

    if "waktu_order" in tx_prep.columns:
        tx_prep = tx_prep.withColumn(
            "bulan",
            F.date_format(F.col("waktu_order").cast("timestamp"), "yyyy-MM"),
        ).withColumn(
            "_tx_date",
            F.to_date(F.col("waktu_order").cast("timestamp")),
        )
    else:
        tx_prep = tx_prep.withColumn("bulan", F.lit("ALL")).withColumn(
            "_tx_date", F.lit(None).cast("date")
        )

    # Hubungkan return harian saham pada tanggal transaksi untuk kolom aditif sum_return & n_return
    if harga is not None and {"ticker", "date", "close"}.issubset(set(harga.columns)):
        w_t = Window.partitionBy("ticker").orderBy("date")
        ret_df = (
            harga.select("ticker", "date", F.col("close").cast("double").alias("_c"))
            .withColumn("_pc", F.lag("_c").over(w_t))
            .withColumn(
                "_ret_harian",
                F.when(F.col("_pc").isNotNull() & (F.col("_pc") != 0), F.col("_c") / F.col("_pc") - 1.0),
            )
            .select(F.col("ticker").alias("_r_ticker"), F.col("date").alias("_r_date"), "_ret_harian")
        )
        tx_prep = tx_prep.join(
            ret_df,
            (tx_prep["kode"] == ret_df["_r_ticker"]) & (tx_prep["_tx_date"] == ret_df["_r_date"]),
            "left",
        )
    else:
        tx_prep = tx_prep.withColumn("_ret_harian", F.lit(None).cast("double"))

    enriched = (
        tx_prep.join(emiten_sec, tx_prep["kode"] == emiten_sec["_ticker"], "left")
        .join(inv_geo, tx_prep["id_investor"] == inv_geo["_inv_id"], "left")
        .fillna({
            "bulan": "ALL",
            "sektor": "Lainnya",
            "profil_risiko": "Moderat",
        })
    )

    cube_df = (
        enriched.cube("bulan", "sektor", "profil_risiko")
        .agg(
            F.grouping_id("bulan", "sektor", "profil_risiko").alias("gid"),
            F.count("*").cast("bigint").alias("n_order"),
            F.sum(F.when(~F.col("is_filled"), 1).otherwise(0)).cast("bigint").alias("n_batal"),
            F.round(F.sum("nilai_val"), 2).alias("nilai_transaksi"),
            F.round(F.sum("fee_val"), 2).alias("total_fee"),
            F.round(
                F.sum(F.when(F.col("is_filled") & F.col("_ret_harian").isNotNull(), F.col("_ret_harian")).otherwise(0.0)),
                6,
            ).alias("sum_return"),
            F.sum(F.when(F.col("is_filled") & F.col("_ret_harian").isNotNull(), 1).otherwise(0))
            .cast("bigint")
            .alias("n_return"),
        )
        .withColumn("_computed_at", F.lit(computed_at).cast("timestamp"))
        .select(
            "gid",
            "bulan",
            "sektor",
            "profil_risiko",
            "n_order",
            "n_batal",
            "nilai_transaksi",
            "total_fee",
            "sum_return",
            "n_return",
            "_computed_at",
        )
    )
    return cube_df


def build_ihsg_harian(indeks: DataFrame, computed_at: datetime) -> DataFrame:
    """[K2] Deret indeks IHSG harian & bulanan di Gold untuk KPI selisih vs IHSG."""
    has_ihsg = any(
        str(r["index_code"]).upper() == "IHSG"
        for r in indeks.select("index_code").distinct().collect()
    )
    kode_expr = (
        F.when(F.upper(F.col("index_code")) == "SYNTH-COMP", F.lit("IHSG"))
        .otherwise(F.col("index_code"))
        if not has_ihsg
        else F.col("index_code")
    )
    w_idx = Window.partitionBy("kode_indeks").orderBy("tanggal")
    return (
        indeks.select(
            F.col("date").alias("tanggal"),
            F.date_format(F.col("date"), "yyyy-MM").alias("bulan"),
            kode_expr.alias("kode_indeks"),
            F.col("close_value").cast("double").alias("close_ihsg"),
        )
        .withColumn("_prev", F.lag("close_ihsg").over(w_idx))
        .withColumn(
            "return_ihsg",
            F.round(
                F.when(
                    F.col("_prev").isNotNull() & (F.col("_prev") != 0),
                    F.col("close_ihsg") / F.col("_prev") - 1.0,
                ).otherwise(0.0),
                6,
            ),
        )
        .withColumn("close_ihsg", F.round(F.col("close_ihsg"), 2))
        .withColumn("_computed_at", F.lit(computed_at).cast("timestamp"))
        .drop("_prev")
        .orderBy("tanggal")
    )


def build_investor_aktif(
    transaksi: DataFrame,
    investor: DataFrame,
    computed_at: datetime,
) -> DataFrame:
    """[K1] Tabel jumlah investor aktif distinct per kombinasi filter (bulan x profil_risiko x provinsi)."""
    inv_geo = ensure_pulau_spark(investor).select(
        F.col("investor_id").alias("_inv_id"),
        F.col("risk_profile").alias("profil_risiko"),
        "provinsi",
        "pulau",
    )
    tx_valid = (
        transaksi.filter(F.upper(F.col("status")) == "FILLED")
        .withColumn(
            "bulan",
            F.date_format(F.col("waktu_order").cast("timestamp"), "yyyy-MM")
            if "waktu_order" in transaksi.columns
            else F.lit("ALL"),
        )
        .join(inv_geo, transaksi["id_investor"] == inv_geo["_inv_id"], "left")
        .fillna({"bulan": "ALL", "profil_risiko": "Moderat", "provinsi": "DKI Jakarta", "pulau": "Jawa"})
    )
    return (
        tx_valid.cube("bulan", "profil_risiko", "provinsi")
        .agg(
            F.grouping_id("bulan", "profil_risiko", "provinsi").alias("gid"),
            F.countDistinct("id_investor").cast("bigint").alias("investor_aktif"),
        )
        .withColumn("_computed_at", F.lit(computed_at).cast("timestamp"))
        .select("gid", "bulan", "profil_risiko", "provinsi", "investor_aktif", "_computed_at")
    )


def build_aktivitas_order(
    transaksi: DataFrame,
    investor: DataFrame,
    computed_at: datetime,
) -> DataFrame:
    """[K5] Tabel aktivitas order per hari x jam x profil_risiko x provinsi untuk heatmap perilaku."""
    inv_geo = ensure_pulau_spark(investor).select(
        F.col("investor_id").alias("_inv_id"),
        F.col("risk_profile").alias("profil_risiko"),
        "provinsi",
    )
    if "waktu_order" in transaksi.columns:
        ts_col = F.col("waktu_order").cast("timestamp")
        tx_time = (
            transaksi.withColumn("hari_ke", F.dayofweek(ts_col))
            .withColumn(
                "nama_hari",
                F.when(F.col("hari_ke") == 2, F.lit("Senin"))
                .when(F.col("hari_ke") == 3, F.lit("Selasa"))
                .when(F.col("hari_ke") == 4, F.lit("Rabu"))
                .when(F.col("hari_ke") == 5, F.lit("Kamis"))
                .when(F.col("hari_ke") == 6, F.lit("Jumat"))
                .when(F.col("hari_ke") == 7, F.lit("Sabtu"))
                .otherwise(F.lit("Minggu")),
            )
            .withColumn("jam", F.hour(ts_col))
        )
    else:
        tx_time = (
            transaksi.withColumn("hari_ke", F.lit(2))
            .withColumn("nama_hari", F.lit("Senin"))
            .withColumn("jam", F.lit(10))
        )

    enriched = (
        tx_time.withColumn(
            "nilai_val",
            F.when(
                F.upper(F.col("status")) == "FILLED",
                F.col("lot").cast("double") * F.lit(LOT_SIZE) * F.col("harga").cast("double"),
            ).otherwise(0.0),
        )
        .join(inv_geo, tx_time["id_investor"] == inv_geo["_inv_id"], "left")
        .fillna({"profil_risiko": "Moderat", "provinsi": "DKI Jakarta"})
    )

    return (
        enriched.groupBy("hari_ke", "nama_hari", "jam", "profil_risiko", "provinsi")
        .agg(
            F.count("*").cast("bigint").alias("n_order"),
            F.sum(F.when(F.upper(F.col("status")) != "FILLED", 1).otherwise(0)).cast("bigint").alias("n_batal"),
            F.round(F.sum("nilai_val"), 2).alias("nilai_transaksi"),
        )
        .withColumn("_computed_at", F.lit(computed_at).cast("timestamp"))
        .orderBy("hari_ke", "jam")
    )


def build_distribusi_return(
    gold_portfolio: DataFrame,
    computed_at: datetime,
) -> DataFrame:
    """[K6] Ringkasan sebaran return portofolio (min, Q1, median, Q3, maks) per profil_risiko & provinsi."""
    base = gold_portfolio.withColumnRenamed("risk_profile", "profil_risiko")
    return (
        base.cube("profil_risiko", "provinsi")
        .agg(
            F.grouping_id("profil_risiko", "provinsi").alias("gid"),
            F.count("investor_id").cast("bigint").alias("jumlah_investor"),
            F.round(F.min("return_persen"), 4).alias("min_return"),
            F.round(F.percentile_approx("return_persen", F.lit(0.25), F.lit(PERCENTILE_ACCURACY)), 4).alias("q1_return"),
            F.round(F.percentile_approx("return_persen", F.lit(0.50), F.lit(PERCENTILE_ACCURACY)), 4).alias("median_return"),
            F.round(F.percentile_approx("return_persen", F.lit(0.75), F.lit(PERCENTILE_ACCURACY)), 4).alias("q3_return"),
            F.round(F.max("return_persen"), 4).alias("max_return"),
            F.round(F.avg("return_persen"), 4).alias("mean_return"),
        )
        .withColumn("_computed_at", F.lit(computed_at).cast("timestamp"))
    )


def build_intraday_and_streaming(
    spark: SparkSession,
    silver_dir: Path,
    computed_at: datetime,
) -> tuple[DataFrame, DataFrame]:
    """[K7] Agregasi bar intraday 1 & 5 menit + deteksi anomali & status log streaming."""
    intraday_path = Path(silver_dir) / "silver_harga_intraday"
    bar_schema = StructType([
        StructField("interval_menit", IntegerType(), False),
        StructField("bucket_waktu", TimestampType(), False),
        StructField("kode", StringType(), False),
        StructField("open", DoubleType(), True),
        StructField("high", DoubleType(), True),
        StructField("low", DoubleType(), True),
        StructField("close", DoubleType(), True),
        StructField("volume", LongType(), True),
        StructField("is_anomali", BooleanType(), True),
        StructField("_computed_at", TimestampType(), False),
    ])
    log_schema = StructType([
        StructField("total_event_intraday", LongType(), False),
        StructField("jumlah_emiten_aktif", LongType(), False),
        StructField("jumlah_anomali", LongType(), False),
        StructField("waktu_event_awal", TimestampType(), True),
        StructField("waktu_event_akhir", TimestampType(), True),
        StructField("status_stream", StringType(), False),
        StructField("_computed_at", TimestampType(), False),
    ])

    if not intraday_path.exists() or not any(intraday_path.rglob("*.parquet")):
        empty_bar = spark.createDataFrame([], schema=bar_schema)
        default_log = spark.createDataFrame(
            [(0, 0, 0, None, None, "NO_INTRADAY_SOURCE", computed_at)],
            schema=log_schema,
        )
        return empty_bar, default_log

    raw_intra = spark.read.parquet(str(intraday_path))
    if not {"timestamp", "ticker", "price"}.issubset(set(raw_intra.columns)):
        empty_bar = spark.createDataFrame([], schema=bar_schema)
        default_log = spark.createDataFrame(
            [(0, 0, 0, None, None, "INVALID_INTRADAY_SCHEMA", computed_at)],
            schema=log_schema,
        )
        return empty_bar, default_log

    bars_list = []
    for mins in (1, 5):
        win_sec = mins * 60
        bucketed = raw_intra.withColumn(
            "bucket_waktu",
            F.from_unixtime(F.floor(F.unix_timestamp("timestamp") / F.lit(win_sec)) * F.lit(win_sec)).cast("timestamp"),
        )
        agg_bar = (
            bucketed.groupBy("bucket_waktu", F.col("ticker").alias("kode"))
            .agg(
                F.min_by("price", "timestamp").cast("double").alias("open"),
                F.max("price").cast("double").alias("high"),
                F.min("price").cast("double").alias("low"),
                F.max_by("price", "timestamp").cast("double").alias("close"),
                F.coalesce(F.sum("volume"), F.lit(0)).cast("bigint").alias("volume"),
            )
            .withColumn(
                "is_anomali",
                F.when(F.col("open") > 0, F.abs(F.col("close") / F.col("open") - 1.0) >= 0.05).otherwise(False),
            )
            .withColumn("interval_menit", F.lit(mins))
            .withColumn("_computed_at", F.lit(computed_at).cast("timestamp"))
            .select(
                "interval_menit", "bucket_waktu", "kode",
                "open", "high", "low", "close", "volume", "is_anomali", "_computed_at",
            )
        )
        bars_list.append(agg_bar)

    gold_intraday_bar = bars_list[0].unionByName(bars_list[1])
    stats_row = gold_intraday_bar.filter(F.col("interval_menit") == 1).agg(
        F.count("*").alias("cnt"),
        F.countDistinct("kode").alias("n_kode"),
        F.sum(F.when(F.col("is_anomali"), 1).otherwise(0)).alias("n_anom"),
        F.min("bucket_waktu").alias("t_min"),
        F.max("bucket_waktu").alias("t_max"),
    ).first()

    total_ev = int(raw_intra.count())
    n_kode = int(stats_row["n_kode"] or 0)
    n_anom = int(stats_row["n_anom"] or 0)
    gold_streaming_log = spark.createDataFrame(
        [(total_ev, n_kode, n_anom, stats_row["t_min"], stats_row["t_max"], "HEALTHY", computed_at)],
        schema=log_schema,
    )
    return gold_intraday_bar, gold_streaming_log


def build_data_quality(
    spark: SparkSession,
    silver_dir: Path,
    gold_dir: Path,
    computed_at: datetime,
) -> DataFrame:
    """[R1.2 / Halaman Pipeline & Kualitas Data] Ringkasan metrik validitas Silver & Gold."""
    rows = []
    silver_root = Path(silver_dir)
    rejected_counts: dict[str, int] = {}
    rejected_root = silver_root / "_rejected"
    if rejected_root.exists():
        for rsub in sorted(rejected_root.iterdir()):
            if rsub.is_dir() and any(rsub.rglob("*.parquet")):
                try:
                    rcnt = int(spark.read.parquet(str(rsub)).count())
                except Exception:
                    rcnt = 0
                target_name = rsub.name if rsub.name.startswith("silver_") else f"silver_{rsub.name}"
                rejected_counts[target_name] = rejected_counts.get(target_name, 0) + rcnt
                if rsub.name != target_name:
                    rejected_counts[rsub.name] = rejected_counts.get(rsub.name, 0) + rcnt

    for layer_name, base_dir in (("silver", silver_root), ("gold", Path(gold_dir))):
        if not base_dir.exists():
            continue
        for sub in sorted(base_dir.iterdir()):
            if sub.is_dir() and not sub.name.startswith("_") and any(sub.rglob("*.parquet")):
                cnt = int(spark.read.parquet(str(sub)).count())
                rej = rejected_counts.get(sub.name, 0) if layer_name == "silver" else 0
                denom = cnt + rej
                pct_valid = round((cnt / denom) * 100.0, 2) if denom > 0 else 100.0
                status_qa = "PASS" if rej == 0 else ("WARN" if pct_valid >= 95.0 else "FAIL")
                rows.append((layer_name, sub.name, cnt, rej, 0, pct_valid, status_qa, computed_at))

    schema = (
        "layer STRING, table_name STRING, total_baris BIGINT, rejected_baris BIGINT, "
        "duplikat_baris BIGINT, persen_valid DOUBLE, status_qa STRING, _computed_at TIMESTAMP"
    )
    return spark.createDataFrame(rows, schema=schema)


def build_hki_benchmark(
    gold_portfolio: DataFrame,
    computed_at: datetime,
) -> DataFrame:
    """
    [R2.3] Evaluasi empiris komparatif metode orisinal RC-PTRS vs baseline VaR 95%
    per profil risiko investor (`Konservatif`, `Moderat`, `Agresif`).
    """
    classified = gold_portfolio.withColumn(
        "kategori_rc_ptrs",
        F.when(F.col("regime_adjusted_risk_score") >= 75.0, F.lit("Ekstrem"))
        .when(F.col("regime_adjusted_risk_score") >= 50.0, F.lit("Tinggi"))
        .when(F.col("regime_adjusted_risk_score") >= 25.0, F.lit("Moderat"))
        .otherwise(F.lit("Rendah")),
    ).withColumn(
        "_is_mismatch",
        F.when(
            (F.lower(F.col("risk_profile")).isin("konservatif", "conservative"))
            & (F.col("regime_adjusted_risk_score") >= 50.0),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )

    return (
        classified.groupBy("risk_profile")
        .agg(
            F.count("investor_id").alias("jumlah_investor"),
            F.round(F.avg("var_95_harian"), 4).alias("baseline_rata_var_95"),
            F.round(F.avg("cvar_95_harian"), 4).alias("rata_cvar_95"),
            F.round(F.avg("volatilitas_tahunan"), 4).alias("baseline_rata_volatilitas"),
            F.round(F.avg("regime_adjusted_risk_score"), 2).alias("rata_skor_rc_ptrs"),
            F.round(F.stddev_samp("regime_adjusted_risk_score"), 2).alias("std_skor_rc_ptrs"),
            F.round(F.min("regime_adjusted_risk_score"), 2).alias("min_skor_rc_ptrs"),
            F.round(F.max("regime_adjusted_risk_score"), 2).alias("max_skor_rc_ptrs"),
            F.sum(F.when(F.col("kategori_rc_ptrs").isin("Tinggi", "Ekstrem"), 1).otherwise(0)).alias(
                "jumlah_risiko_tinggi_ekstrem"
            ),
            F.sum("_is_mismatch").alias("jumlah_profile_mismatch"),
        )
        .withColumn(
            "persen_profile_mismatch",
            F.round(
                F.when(
                    F.col("jumlah_investor") > 0,
                    (F.col("jumlah_profile_mismatch") / F.col("jumlah_investor")) * 100.0,
                ).otherwise(0.0),
                2,
            ),
        )
        .withColumn("_computed_at", F.lit(computed_at).cast("timestamp"))
        .orderBy("risk_profile")
    )


def build_gold_metadata(
    spark: SparkSession,
    table_stats: list[tuple[str, int, int, str]],
    computed_at: datetime,
) -> DataFrame:
    """
    [R2.1 & R3] Tabel audit & tata kelola lapisan Gold (`gold_metadata`),
    memuat `loaded_at` sebagai kunci versi cache Streamlit.
    """
    rows = [
        (
            t_name,
            int(r_cnt),
            int(c_cnt),
            desc,
            "pyspark_native_r2_t242",
            computed_at,
            computed_at,
        )
        for t_name, r_cnt, c_cnt, desc in table_stats
    ]
    schema = (
        "table_name STRING, row_count BIGINT, column_count INT, "
        "description STRING, pipeline_engine STRING, loaded_at TIMESTAMP, _computed_at TIMESTAMP"
    )
    return spark.createDataFrame(rows, schema=schema)


def run_supplementary_gold_analytics(
    spark: SparkSession,
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> dict:
    """
    Menjalankan modul analitik pelengkap Developer 2 (R2.1 - R2.3) berbasis 100% Native PySpark:
    - `gold_cube_transaksi` (3 dimensi: bulan x sektor x profil_risiko, gid=0..7)
    - `gold_ihsg_harian` (K2)
    - `gold_investor_aktif` (K1)
    - `gold_aktivitas_order` (K5)
    - `gold_distribusi_return` (K6)
    - `gold_intraday_bar` & `gold_streaming_log` (K7)
    - `gold_hki_benchmark` (R2.3)
    - `gold_data_quality` & `gold_metadata` (R2.4)
    """
    started_at = datetime.now()
    gold_dir = Path(gold_dir)
    silver_dir = Path(silver_dir)
    gold_dir.mkdir(parents=True, exist_ok=True)

    emiten = spark.read.parquet(str(silver_dir / "silver_emiten"))
    investor = spark.read.parquet(str(silver_dir / "silver_investor"))
    transaksi = spark.read.parquet(str(silver_dir / "silver_transaksi"))
    harga = spark.read.parquet(str(silver_dir / "silver_harga_harian"))
    indeks = spark.read.parquet(str(silver_dir / "silver_indeks_harian"))
    gold_portfolio = spark.read.parquet(str(gold_dir / "gold_portfolio_summary"))

    gold_cube = build_cube_transaksi(transaksi, emiten, investor, started_at, harga=harga)
    gold_ihsg = build_ihsg_harian(indeks, started_at)
    gold_inv_aktif = build_investor_aktif(transaksi, investor, started_at)
    gold_aktivitas = build_aktivitas_order(transaksi, investor, started_at)
    gold_dist_ret = build_distribusi_return(gold_portfolio, started_at)
    gold_intra_bar, gold_stream_log = build_intraday_and_streaming(spark, silver_dir, started_at)
    gold_benchmark = build_hki_benchmark(gold_portfolio, started_at)

    supp_tables: dict[str, tuple[DataFrame, str]] = {
        "gold_cube_transaksi": (
            gold_cube,
            "OLAP cube 3 dimensi (bulan x sektor x profil_risiko) dengan bitmask gid=0..7",
        ),
        "gold_ihsg_harian": (
            gold_ihsg,
            "Deret waktu indeks IHSG harian & bulanan untuk komparasi KPI",
        ),
        "gold_investor_aktif": (
            gold_inv_aktif,
            "Jumlah investor aktif distinct per bulan, profil risiko, dan provinsi",
        ),
        "gold_aktivitas_order": (
            gold_aktivitas,
            "Heatmap aktivitas order per hari x jam x profil risiko x provinsi",
        ),
        "gold_distribusi_return": (
            gold_dist_ret,
            "Ringkasan kuartil sebaran return (min, Q1, median, Q3, maks) untuk box plot",
        ),
        "gold_intraday_bar": (
            gold_intra_bar,
            "Bar harga intraday 1 dan 5 menit beserta penanda anomali volatilitas",
        ),
        "gold_streaming_log": (
            gold_stream_log,
            "Status kesehatan pipeline streaming dan ringkasan event intraday",
        ),
        "gold_hki_benchmark": (
            gold_benchmark,
            "Evaluasi komparatif metode orisinal RC-PTRS terhadap baseline VaR 95% klasik",
        ),
    }

    written_counts: dict[str, int] = {}
    for t_name, (df_out, _) in supp_tables.items():
        out_path = gold_dir / t_name
        df_out.write.mode("overwrite").parquet(str(out_path))
        cnt = spark.read.parquet(str(out_path)).count()
        written_counts[t_name] = cnt
        print(f"[OK] {t_name:28} -> {cnt:>10,} rows", flush=True)

    gold_dq = build_data_quality(spark, silver_dir, gold_dir, started_at)
    dq_path = gold_dir / "gold_data_quality"
    gold_dq.write.mode("overwrite").parquet(str(dq_path))
    written_counts["gold_data_quality"] = spark.read.parquet(str(dq_path)).count()
    print(f"[OK] {'gold_data_quality':28} -> {written_counts['gold_data_quality']:>10,} rows", flush=True)

    descriptions = {
        "gold_kinerja_saham": "Deret harian OHLCV, return, MA20, MA50, volatilitas 20d, drawdown, dan indeks",
        "gold_risiko_saham": "Metrik risiko & return 120 saham (T=242, VaR, CVaR, Sharpe, Beta, MDD)",
        "gold_kovarians": "Matriks kovarians & korelasi harian antar-saham (N x N)",
        "gold_emiten_metrics": "Metrik kinerja & risiko per emiten (T=242)",
        "gold_correlation_matrix": "Matriks korelasi Pearson & kovarians harian antar-emiten",
        "gold_portfolio_summary": "Ringkasan nilai portofolio, VaR/CVaR 95%, Sharpe, MDD, dan skor RC-PTRS",
        "gold_rollup_wilayah": "Agregasi hierarkis .rollup() wilayah & bulan dengan grouping_id",
        "gold_sector_allocation": "Distribusi transaksi, bobot sektor, return, dan volatilitas per sektor",
        "gold_data_quality": "Audit kualitas data lapisan Silver dan Gold",
    }
    for k, (_, desc) in supp_tables.items():
        descriptions[k] = desc

    meta_stats: list[tuple[str, int, int, str]] = []
    for t_name, desc in descriptions.items():
        t_path = gold_dir / t_name
        if t_path.exists() and any(t_path.rglob("*.parquet")):
            t_df = spark.read.parquet(str(t_path))
            meta_stats.append((t_name, t_df.count(), len(t_df.columns), desc))

    meta_stats.append(
        (
            "gold_metadata",
            len(meta_stats) + 1,
            7,
            "Metadata audit lineage, loaded_at, jumlah baris, dan skema seluruh tabel Gold",
        )
    )

    gold_meta = build_gold_metadata(spark, meta_stats, started_at)
    meta_path = gold_dir / "gold_metadata"
    gold_meta.write.mode("overwrite").parquet(str(meta_path))
    written_counts["gold_metadata"] = spark.read.parquet(str(meta_path)).count()
    print(f"[OK] {'gold_metadata':28} -> {written_counts['gold_metadata']:>10,} rows", flush=True)

    return {
        "engine": "pyspark_native",
        "trading_days_per_year": TRADING_DAYS_PER_YEAR,
        "computed_at": started_at.isoformat(),
        "tables": written_counts,
    }


def main(source_mode: str = "silver") -> dict:
    silver_base = resolve_silver_dir(source_mode)
    spark = (
        SparkSession.builder
        .appName(SPARK_CONFIG["app_name"] + "-GoldAnalytics-R2")
        .master(SPARK_CONFIG["master"])
        .config("spark.driver.memory", "3g")
        .config("spark.executor.memory", "3g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.default.parallelism", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = run_supplementary_gold_analytics(spark, silver_dir=silver_base, gold_dir=GOLD_DIR)
        report_path = GOLD_DIR / "gold_analytics_r2_report.json"
        report_path.write_text(json.dumps(report, indent=4), encoding="utf-8")
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Jalankan Analitik Pelengkap Gold R2 (100% Native PySpark).")
    parser.add_argument(
        "--source",
        choices=["fixture", "silver"],
        default="silver",
        help="Sumber data Silver: 'silver' atau 'fixture'.",
    )
    args = parser.parse_args()
    main(source_mode=args.source)

