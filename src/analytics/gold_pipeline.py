"""
Gold Layer Quantitative Risk & OLAP Analytics Module (R2.1 - R2.3).

100% Native PySpark implementation:
- Tidak menggunakan Pandas, NumPy, maupun `.toPandas()`.
- Menyediakan agregasi multi-dimensi `.cube()` dan `.rollup()`.
- Mengimplementasikan metode orisinal kandidat HKI:
  Regime-Calibrated Portfolio Tail-Risk Score (RC-PTRS) beserta tabel
  evaluasi empiris terhadap baseline VaR 95% klasik (`gold_hki_benchmark`).
"""

from __future__ import annotations

import argparse
import json
import os
import sys

if os.name == 'nt':
    os.environ.setdefault('PYSPARK_PYTHON', sys.executable)
    os.environ.setdefault('PYSPARK_DRIVER_PYTHON', sys.executable)
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.config import DATA_DIR, GOLD_DIR, SILVER_DIR, SPARK_CONFIG

FIXTURE_SILVER_DIR = DATA_DIR / "fixtures" / "silver"
RISK_FREE_RATE_ANNUAL = 0.06
TRADING_DAYS_PER_YEAR = 252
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

    Formula:
        RC-PTRS = clip(100 * (0.45 * CVaR_norm + 0.30 * HHI + 0.25 * RCM_norm), 0, 100)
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
    tx: DataFrame,
    emiten: DataFrame,
    investor: DataFrame,
    computed_at: datetime,
) -> DataFrame:
    """
    [R2.1] Multi-dimensional OLAP Cube atas transaksi FILLED menggunakan `.cube()`.
    Dimensi analisis: (`sector`, `risk_profile`, `pulau`, `tahun_bulan`).
    """
    inv_geo = ensure_pulau_spark(investor).select(
        F.col("investor_id").alias("_inv_id"),
        "risk_profile",
        "pulau",
    )
    emiten_sec = emiten.select(
        F.col("ticker").alias("_ticker"),
        "sector",
    )

    tx_prep = tx
    if "nilai_tx" not in tx_prep.columns:
        tx_prep = tx_prep.withColumn(
            "nilai_tx",
            F.col("lot").cast("double") * F.lit(LOT_SIZE) * F.col("harga").cast("double"),
        )
    if "fee" not in tx_prep.columns:
        tx_prep = tx_prep.withColumn("fee", F.lit(0.0))

    if "waktu_order" in tx_prep.columns:
        tx_prep = tx_prep.withColumn(
            "tahun_bulan",
            F.date_format(F.col("waktu_order").cast("timestamp"), "yyyy-MM"),
        )
    elif "year" in tx_prep.columns and "month" in tx_prep.columns:
        tx_prep = tx_prep.withColumn(
            "tahun_bulan",
            F.format_string("%04d-%02d", F.col("year").cast("int"), F.col("month").cast("int")),
        )
    else:
        tx_prep = tx_prep.withColumn("tahun_bulan", F.lit("ALL"))

    enriched = (
        tx_prep.join(emiten_sec, tx_prep["kode"] == emiten_sec["_ticker"], "left")
        .join(inv_geo, tx_prep["id_investor"] == inv_geo["_inv_id"], "left")
        .fillna({
            "sector": "Lainnya",
            "risk_profile": "Moderat",
            "pulau": "Lainnya",
            "tahun_bulan": "ALL",
            "fee": 0.0,
        })
    )

    cube_df = (
        enriched.cube("sector", "risk_profile", "pulau", "tahun_bulan")
        .agg(
            F.grouping_id("sector", "risk_profile", "pulau", "tahun_bulan").alias("cube_grouping_id"),
            F.count("*").alias("jumlah_transaksi"),
            F.countDistinct("id_investor").alias("jumlah_investor_aktif"),
            F.sum("lot").cast("bigint").alias("total_lot"),
            F.round(F.sum("nilai_tx"), 2).alias("total_nilai_transaksi"),
            F.round(F.avg("nilai_tx"), 2).alias("rata_rata_nilai_transaksi"),
            F.round(F.sum("fee"), 2).alias("total_fee_broker"),
        )
        .withColumn("_computed_at", F.lit(computed_at).cast("timestamp"))
        .select(
            "cube_grouping_id",
            "sector",
            "risk_profile",
            "pulau",
            "tahun_bulan",
            "jumlah_transaksi",
            "jumlah_investor_aktif",
            "total_lot",
            "total_nilai_transaksi",
            "rata_rata_nilai_transaksi",
            "total_fee_broker",
            "_computed_at",
        )
    )
    return cube_df


def build_hki_benchmark(
    gold_portfolio: DataFrame,
    computed_at: datetime,
) -> DataFrame:
    """
    [R2.3] Evaluasi empiris komparatif metode orisinal RC-PTRS vs baseline VaR 95%
    per profil risiko investor (`Konservatif`, `Moderat`, `Agresif`), termasuk
    deteksi anomali `risk_profile_mismatch` (investor konservatif dengan skor RC-PTRS >= 50).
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
            (F.lower(F.col("risk_profile")) == "konservatif")
            & (F.col("regime_adjusted_risk_score") >= 50.0),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )

    benchmark_df = (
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
    return benchmark_df


def build_gold_metadata(
    spark: SparkSession,
    table_stats: list[tuple[str, int, int, str]],
    computed_at: datetime,
) -> DataFrame:
    """
    [R2.1] Tabel audit & tata kelola lapisan Gold (`gold_metadata`).
    `table_stats`: list of `(table_name, row_count, column_count, description)`.
    """
    rows = [
        (
            t_name,
            int(r_cnt),
            int(c_cnt),
            desc,
            "pyspark_native_r2",
            computed_at,
        )
        for t_name, r_cnt, c_cnt, desc in table_stats
    ]
    schema = (
        "table_name STRING, row_count BIGINT, column_count INT, "
        "description STRING, pipeline_engine STRING, _computed_at TIMESTAMP"
    )
    return spark.createDataFrame(rows, schema=schema)


def run_supplementary_gold_analytics(
    spark: SparkSession,
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> dict:
    """
    Menjalankan modul analitik pelengkap Developer 2 (R2.1 - R2.3) berbasis 100% Native PySpark
    atas Silver & Gold Parquet yang telah terbentuk, lalu menulis:
    - `gold_cube_transaksi`
    - `gold_hki_benchmark`
    - `gold_metadata`
    """
    started_at = datetime.now()
    gold_dir = Path(gold_dir)
    silver_dir = Path(silver_dir)
    gold_dir.mkdir(parents=True, exist_ok=True)

    emiten = spark.read.parquet(str(silver_dir / "silver_emiten"))
    investor = spark.read.parquet(str(silver_dir / "silver_investor"))
    transaksi = spark.read.parquet(str(silver_dir / "silver_transaksi"))
    gold_portfolio = spark.read.parquet(str(gold_dir / "gold_portfolio_summary"))

    tx_filled = (
        transaksi.filter(F.upper(F.col("status")) == "FILLED")
        .withColumn("lot", F.col("lot").cast("double"))
        .withColumn("harga", F.col("harga").cast("double"))
        .withColumn("fee", F.coalesce(F.col("fee").cast("double"), F.lit(0.0)))
        .withColumn("nilai_tx", F.col("lot") * F.lit(LOT_SIZE) * F.col("harga"))
    )

    gold_cube = build_cube_transaksi(tx_filled, emiten, investor, started_at)
    gold_benchmark = build_hki_benchmark(gold_portfolio, started_at)

    supp_tables: dict[str, tuple[DataFrame, str]] = {
        "gold_cube_transaksi": (
            gold_cube,
            "OLAP multi-dimensional cube transaksi (sector x risk_profile x pulau x tahun_bulan)",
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

    # Kumpulkan statistik seluruh tabel Gold (utama + pelengkap) untuk `gold_metadata`
    descriptions = {
        "gold_portfolio_summary": "Ringkasan nilai portofolio, VaR/CVaR 95%, Sharpe, MDD, dan skor RC-PTRS per investor",
        "gold_emiten_metrics": "Metrik kinerja & risiko 120 emiten (return, volatilitas, VaR/CVaR, Beta IHSG)",
        "gold_correlation_matrix": "Matriks korelasi Pearson & kovarians harian antar-emiten",
        "gold_rollup_wilayah": "Agregasi hierarkis rollup wilayah (Nasional -> Pulau -> Provinsi -> Profil Risiko)",
        "gold_sector_allocation": "Distribusi transaksi, bobot sektor, return, dan volatilitas per sektor",
        "gold_cube_transaksi": supp_tables["gold_cube_transaksi"][1],
        "gold_hki_benchmark": supp_tables["gold_hki_benchmark"][1],
    }

    meta_stats: list[tuple[str, int, int, str]] = []
    for t_name, desc in descriptions.items():
        t_path = gold_dir / t_name
        if t_path.exists() and any(t_path.glob("*.parquet")):
            t_df = spark.read.parquet(str(t_path))
            meta_stats.append((t_name, t_df.count(), len(t_df.columns), desc))

    meta_stats.append(
        (
            "gold_metadata",
            len(meta_stats) + 1,
            6,
            "Metadata audit lineage, jumlah baris, dan skema seluruh tabel lapisan Gold",
        )
    )

    gold_meta = build_gold_metadata(spark, meta_stats, started_at)
    meta_path = gold_dir / "gold_metadata"
    gold_meta.write.mode("overwrite").parquet(str(meta_path))
    meta_cnt = spark.read.parquet(str(meta_path)).count()
    written_counts["gold_metadata"] = meta_cnt
    print(f"[OK] {'gold_metadata':28} -> {meta_cnt:>10,} rows", flush=True)

    return {
        "engine": "pyspark_native",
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