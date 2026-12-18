"""
Gold Layer Transformation - Stock Portfolio Risk Analytics (R2 Compliant)
100% Native PySpark implementation: No Pandas / NumPy / toPandas() is used.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
from datetime import datetime
from pathlib import Path

if os.name == "nt":
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.config import DATA_DIR, SPARK_CONFIG
from src.analytics.gold_pipeline import (
    ensure_pulau_spark,
    run_supplementary_gold_analytics,
)
from src.storage.gold_writer import export_gold_storage

SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"

TRADING_DAYS_PER_YEAR = 242
RISK_FREE_RATE_ANNUAL = 0.06
LOT_SIZE = 100
PERCENTILE_ACCURACY = 10000

CORE_GOLD_TABLES = (
    "gold_kinerja_saham",
    "gold_risiko_saham",
    "gold_kovarians",
    "gold_emiten_metrics",
    "gold_correlation_matrix",
    "gold_portfolio_summary",
    "gold_rollup_wilayah",
    "gold_sector_allocation",
)


def require_columns(df, table_name: str, columns: list[str]) -> None:
    missing = sorted(set(columns) - set(df.columns))
    if missing:
        raise ValueError(
            f"Kolom wajib tidak ditemukan pada {table_name}: {missing}. "
            f"Kolom tersedia: {df.columns}"
        )


def round_columns(df, specs: dict[str, int]):
    for col_name, scale in specs.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, F.round(F.col(col_name), scale))
    return df


def build_returns(harga, indeks):
    """Daily discrete return, OHLCV, MA20/MA50, rolling volatility, and stock drawdown."""
    require_columns(harga, "silver_harga_harian", ["ticker", "date", "close"])
    require_columns(indeks, "silver_indeks_harian", ["index_code", "date", "close_value"])

    harga_prep = harga.select(
        "ticker",
        "date",
        F.col("open").cast("double").alias("open") if "open" in harga.columns else F.col("close").cast("double").alias("open"),
        F.col("high").cast("double").alias("high") if "high" in harga.columns else F.col("close").cast("double").alias("high"),
        F.col("low").cast("double").alias("low") if "low" in harga.columns else F.col("close").cast("double").alias("low"),
        F.col("close").cast("double").alias("close"),
        F.coalesce(F.col("volume").cast("bigint"), F.lit(0)).alias("volume") if "volume" in harga.columns else F.lit(0).cast("bigint").alias("volume"),
    )

    w_ticker = Window.partitionBy("ticker").orderBy("date")
    w_20 = w_ticker.rowsBetween(-19, 0)
    w_50 = w_ticker.rowsBetween(-49, 0)
    w_running = w_ticker.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    stock_returns = (
        harga_prep
        .withColumn("_prev_close", F.lag("close").over(w_ticker))
        .withColumn(
            "daily_return",
            F.when(
                F.col("_prev_close").isNotNull() & (F.col("_prev_close") != 0),
                F.col("close") / F.col("_prev_close") - 1.0,
            ),
        )
        .withColumn("ma20", F.avg("close").over(w_20))
        .withColumn("ma50", F.avg("close").over(w_50))
        .withColumn(
            "volatilitas_20d",
            F.coalesce(F.stddev_samp("daily_return").over(w_20), F.lit(0.0))
            * F.sqrt(F.lit(TRADING_DAYS_PER_YEAR))
            * 100.0,
        )
        .withColumn("_running_peak", F.max("close").over(w_running))
        .withColumn(
            "drawdown",
            F.when(
                F.col("_running_peak") > 0,
                F.col("close") / F.col("_running_peak") - 1.0,
            ).otherwise(0.0),
        )
        .withColumn("nilai", F.col("close") * F.col("volume").cast("double"))
        .drop("_prev_close", "_running_peak")
    )

    codes = [r["index_code"] for r in indeks.select("index_code").distinct().collect()]
    if len(codes) > 1:
        code_map = {str(c).upper(): c for c in codes}
        ihsg_code = next(
            (code_map[k] for k in ("IHSG", "IDX", "COMPOSITE", "SYNTH-COMP") if k in code_map),
            None,
        )
        if ihsg_code is None:
            raise ValueError(
                "Ada beberapa index_code tetapi kode IHSG tidak ditemukan. "
                "Tentukan benchmark IHSG secara eksplisit."
            )
        indeks = indeks.filter(F.col("index_code") == ihsg_code)

    w_index = Window.orderBy("date")
    ihsg_returns = (
        indeks.select(
            "index_code",
            "date",
            F.col("close_value").cast("double").alias("close_value"),
        )
        .withColumn("_prev_index", F.lag("close_value").over(w_index))
        .withColumn(
            "ihsg_return",
            F.when(
                F.col("_prev_index").isNotNull() & (F.col("_prev_index") != 0),
                F.col("close_value") / F.col("_prev_index") - 1.0,
            ),
        )
        .select("index_code", "date", "close_value", "ihsg_return")
    )
    return stock_returns, ihsg_returns


def materialize_parquet(df, path, spark, label, gold_dir=GOLD_DIR):
    """Cut Spark lineage by writing and rereading a durable Parquet checkpoint."""
    target = Path(gold_dir) / path
    print(f"[GOLD] Materializing {label} -> {target}", flush=True)
    df.write.mode("overwrite").parquet(str(target))
    return spark.read.parquet(str(target))


def build_gold_tables(spark: SparkSession, silver_dir=SILVER_DIR, gold_dir=GOLD_DIR):
    computed_at = datetime.now()
    computed_col = F.lit(computed_at).cast("timestamp")
    silver_dir = Path(silver_dir)
    gold_dir = Path(gold_dir)

    emiten = spark.read.parquet(str(silver_dir / "silver_emiten"))
    investor = ensure_pulau_spark(spark.read.parquet(str(silver_dir / "silver_investor")))
    indeks = spark.read.parquet(str(silver_dir / "silver_indeks_harian"))
    harga = spark.read.parquet(str(silver_dir / "silver_harga_harian"))
    transaksi = spark.read.parquet(str(silver_dir / "silver_transaksi"))

    require_columns(emiten, "silver_emiten", ["ticker", "company_name", "sector"])
    require_columns(
        investor, "silver_investor",
        ["investor_id", "risk_profile", "provinsi", "pulau"],
    )
    require_columns(
        transaksi, "silver_transaksi",
        ["id_order", "id_investor", "kode", "sisi", "lot", "harga", "status", "fee"],
    )

    # Indeks keanggotaan saham (LQ45, IDX30, IDX80) berbasis market_cap atau kolom eksplisit
    w_mcap = Window.orderBy(F.col("_mcap_val").desc(), F.col("ticker").asc())
    emiten_enriched = (
        emiten
        .withColumn(
            "_mcap_val",
            F.coalesce(F.col("market_cap").cast("double"), F.lit(0.0))
            if "market_cap" in emiten.columns
            else F.lit(0.0),
        )
        .withColumn("_mcap_rank", F.row_number().over(w_mcap))
        .withColumn(
            "is_idx30",
            F.col("is_idx30").cast("boolean")
            if "is_idx30" in emiten.columns
            else (F.col("_mcap_rank") <= 30),
        )
        .withColumn(
            "is_lq45",
            F.col("is_lq45").cast("boolean")
            if "is_lq45" in emiten.columns
            else (F.col("_mcap_rank") <= 45),
        )
        .withColumn(
            "is_idx80",
            F.col("is_idx80").cast("boolean")
            if "is_idx80" in emiten.columns
            else (F.col("_mcap_rank") <= 80),
        )
        .drop("_mcap_val", "_mcap_rank")
    )

    stock_returns, ihsg_returns = build_returns(harga, indeks)
    stock_base = stock_returns.filter(F.col("daily_return").isNotNull())

    # ------------------------------------------------------------------
    # 0. Gold Kinerja Saham (OHLCV + MA20 + MA50 + Drawdown Harian + Indeks)
    # ------------------------------------------------------------------
    gold_kinerja = (
        stock_returns
        .join(
            emiten_enriched.select("ticker", "company_name", "sector", "is_lq45", "is_idx30", "is_idx80"),
            "ticker",
            "left",
        )
        .select(
            F.col("date").alias("tanggal"),
            F.col("ticker").alias("kode"),
            "company_name",
            F.col("sector").alias("sektor"),
            "open",
            "high",
            "low",
            "close",
            "volume",
            "nilai",
            F.coalesce(F.col("daily_return"), F.lit(0.0)).alias("return_harian"),
            "ma20",
            "ma50",
            "volatilitas_20d",
            "drawdown",
            "is_lq45",
            "is_idx30",
            "is_idx80",
            computed_col.alias("_computed_at"),
        )
    )
    gold_kinerja = round_columns(gold_kinerja, {
        "open": 2, "high": 2, "low": 2, "close": 2, "nilai": 2,
        "return_harian": 6, "ma20": 2, "ma50": 2, "volatilitas_20d": 4, "drawdown": 6,
    })
    gold_kinerja = materialize_parquet(gold_kinerja, "_staging_gold_kinerja", spark, "gold_kinerja_saham", gold_dir)

    # Only FILLED transactions are included for valuation & risk metrics.
    tx = (
        transaksi.filter(F.upper(F.col("status")) == "FILLED")
        .withColumn("sisi", F.upper(F.col("sisi")))
        .withColumn("lot", F.col("lot").cast("double"))
        .withColumn("harga", F.col("harga").cast("double"))
        .withColumn("fee", F.coalesce(F.col("fee").cast("double"), F.lit(0.0)))
        .withColumn("nilai_tx", F.col("lot") * LOT_SIZE * F.col("harga"))
    )

    # ------------------------------------------------------------------
    # 1. Gold Emiten Metrics & Gold Risiko Saham (T=242 + MDD per Saham)
    # ------------------------------------------------------------------
    stock_mdd = (
        stock_returns.groupBy("ticker")
        .agg((F.abs(F.min("drawdown")) * 100.0).alias("max_drawdown"))
    )

    stock_stats = (
        stock_base.groupBy("ticker")
        .agg(
            F.max_by("close", "date").alias("harga_terakhir"),
            F.min_by("close", "date").alias("_harga_awal"),
            F.max_by("daily_return", "date").alias("return_1d_persen_raw"),
            F.stddev_samp("daily_return").alias("_vol_daily"),
            F.avg("daily_return").alias("_mean_daily"),
        )
        .withColumn(
            "return_total_persen",
            F.when(
                F.col("_harga_awal") > 0,
                (F.col("harga_terakhir") / F.col("_harga_awal") - 1.0) * 100.0,
            ).otherwise(0.0),
        )
        .withColumn(
            "return_rata2_tahunan",
            F.coalesce(F.col("_mean_daily"), F.lit(0.0)) * TRADING_DAYS_PER_YEAR * 100.0,
        )
        .withColumn("return_1d_persen", F.col("return_1d_persen_raw") * 100.0)
        .withColumn(
            "volatilitas_tahunan",
            F.coalesce(F.col("_vol_daily"), F.lit(0.0))
            * F.sqrt(F.lit(TRADING_DAYS_PER_YEAR)) * 100.0,
        )
        .withColumn(
            "sharpe_ratio",
            F.when(
                F.col("_vol_daily") > 0,
                (
                    F.col("_mean_daily") * TRADING_DAYS_PER_YEAR
                    - RISK_FREE_RATE_ANNUAL
                ) / (F.col("_vol_daily") * F.sqrt(F.lit(TRADING_DAYS_PER_YEAR))),
            ).otherwise(0.0),
        )
    )

    stock_q05 = stock_base.groupBy("ticker").agg(
        F.percentile_approx(
            "daily_return", F.lit(0.05), F.lit(PERCENTILE_ACCURACY)
        ).alias("_q05")
    )
    stock_tail = (
        stock_base.join(stock_q05, "ticker")
        .groupBy("ticker")
        .agg(
            F.first("_q05").alias("_q05"),
            F.avg(
                F.when(F.col("daily_return") <= F.col("_q05"), F.col("daily_return"))
            ).alias("_tail_mean"),
        )
        .withColumn("var_95_harian", F.greatest(F.lit(0.0), -F.col("_q05") * 100.0))
        .withColumn(
            "cvar_95_harian",
            F.greatest(
                F.col("var_95_harian"),
                -F.coalesce(F.col("_tail_mean"), F.lit(0.0)) * 100.0,
            ),
        )
        .select("ticker", "var_95_harian", "cvar_95_harian")
    )

    beta = (
        stock_base.join(ihsg_returns, "date", "inner")
        .filter(F.col("ihsg_return").isNotNull())
        .groupBy("ticker")
        .agg(
            F.covar_samp("daily_return", "ihsg_return").alias("_cov"),
            F.var_samp("ihsg_return").alias("_var_ihsg"),
        )
        .withColumn(
            "beta_ihsg",
            F.when(F.col("_var_ihsg") > 0, F.col("_cov") / F.col("_var_ihsg"))
            .otherwise(1.0),
        )
        .select("ticker", "beta_ihsg")
    )

    tx_emiten = tx.groupBy(F.col("kode").alias("ticker")).agg(
        F.sum("lot").alias("total_lot_diperdagangkan"),
        F.sum("nilai_tx").alias("total_nilai_transaksi"),
    )

    gold_emiten = (
        emiten_enriched.select("ticker", "company_name", "sector", "is_lq45", "is_idx30", "is_idx80")
        .join(
            stock_stats.select(
                "ticker", "harga_terakhir", "return_1d_persen",
                "return_total_persen", "return_rata2_tahunan",
                "volatilitas_tahunan", "sharpe_ratio",
            ),
            "ticker", "left",
        )
        .join(stock_tail, "ticker", "left")
        .join(beta, "ticker", "left")
        .join(stock_mdd, "ticker", "left")
        .join(tx_emiten, "ticker", "left")
        .fillna({
            "harga_terakhir": 0.0, "return_1d_persen": 0.0,
            "return_total_persen": 0.0, "return_rata2_tahunan": 0.0,
            "volatilitas_tahunan": 0.0, "var_95_harian": 0.0,
            "cvar_95_harian": 0.0, "sharpe_ratio": 0.0,
            "beta_ihsg": 1.0, "max_drawdown": 0.0,
            "total_lot_diperdagangkan": 0.0, "total_nilai_transaksi": 0.0,
        })
        .withColumn("_computed_at", computed_col)
    )
    gold_emiten = round_columns(gold_emiten, {
        "harga_terakhir": 2, "return_1d_persen": 4,
        "return_total_persen": 4, "return_rata2_tahunan": 4,
        "volatilitas_tahunan": 4, "var_95_harian": 4,
        "cvar_95_harian": 4, "sharpe_ratio": 4,
        "beta_ihsg": 4, "max_drawdown": 4,
        "total_nilai_transaksi": 2,
    })
    gold_emiten = materialize_parquet(gold_emiten, "_staging_gold_emiten", spark, "gold_emiten_metrics", gold_dir)

    # Alias terstruktur sesuai permintaan R3 (`gold_risiko_saham`)
    gold_risiko_saham = gold_emiten.select(
        F.col("ticker").alias("kode"),
        F.col("company_name").alias("nama"),
        F.col("sector").alias("sektor"),
        "harga_terakhir",
        "return_1d_persen",
        "return_total_persen",
        F.col("return_rata2_tahunan").alias("return_tahunan"),
        "volatilitas_tahunan",
        "var_95_harian",
        "cvar_95_harian",
        "sharpe_ratio",
        "beta_ihsg",
        "max_drawdown",
        "total_lot_diperdagangkan",
        "total_nilai_transaksi",
        "is_lq45",
        "is_idx30",
        "is_idx80",
        "_computed_at",
    )

    # ------------------------------------------------------------------
    # 2. Gold Correlation Matrix & Gold Kovarians (R2.2)
    # ------------------------------------------------------------------
    left = stock_base.select(
        F.col("date").alias("_date"),
        F.col("ticker").alias("ticker_a"),
        F.col("daily_return").alias("_return_a"),
    )
    right = stock_base.select(
        F.col("date").alias("_date"),
        F.col("ticker").alias("ticker_b"),
        F.col("daily_return").alias("_return_b"),
    )
    pair_stats = (
        left.join(right, "_date", "inner")
        .filter(F.col("ticker_a") <= F.col("ticker_b"))
        .groupBy("ticker_a", "ticker_b")
        .agg(
            F.corr("_return_a", "_return_b").alias("korelasi_pearson"),
            F.covar_samp("_return_a", "_return_b").alias("kovarians_harian"),
        )
    )
    pairs = pair_stats.unionByName(
        pair_stats.select(
            F.col("ticker_b").alias("ticker_a"),
            F.col("ticker_a").alias("ticker_b"),
            "korelasi_pearson", "kovarians_harian",
        )
    ).dropDuplicates(["ticker_a", "ticker_b"])

    sector_a = emiten.select(
        F.col("ticker").alias("ticker_a"), F.col("sector").alias("sector_a")
    )
    sector_b = emiten.select(
        F.col("ticker").alias("ticker_b"), F.col("sector").alias("sector_b")
    )
    gold_corr = (
        pairs.join(sector_a, "ticker_a", "left")
        .join(sector_b, "ticker_b", "left")
        .fillna({"korelasi_pearson": 0.0, "kovarians_harian": 0.0})
        .withColumn(
            "korelasi_pearson",
            F.least(F.lit(1.0), F.greatest(F.lit(-1.0), F.col("korelasi_pearson"))),
        )
        .withColumn("_computed_at", computed_col)
    )
    gold_corr = round_columns(gold_corr, {
        "korelasi_pearson": 6, "kovarians_harian": 8
    })
    gold_corr = materialize_parquet(gold_corr, "_staging_gold_correlation", spark, "gold_correlation_matrix", gold_dir)

    gold_kovarians = gold_corr.select(
        F.col("ticker_a").alias("kode_a"),
        F.col("ticker_b").alias("kode_b"),
        F.col("sector_a").alias("sektor_a"),
        F.col("sector_b").alias("sektor_b"),
        "kovarians_harian",
        "korelasi_pearson",
        "_computed_at",
    )

    # ------------------------------------------------------------------
    # 3. Portfolio Holdings and Risk Metrics (T=242 + Calendar Complete)
    # ------------------------------------------------------------------
    tx_position = (
        tx.groupBy("id_investor", "kode")
        .agg(
            F.sum(F.when(F.col("sisi") == "BUY", F.col("lot")).otherwise(0.0)).alias("_buy_lot"),
            F.sum(F.when(F.col("sisi") == "SELL", F.col("lot")).otherwise(0.0)).alias("_sell_lot"),
            F.sum(
                F.when(
                    F.col("sisi") == "BUY",
                    F.col("lot") * LOT_SIZE * F.col("harga") + F.col("fee"),
                ).otherwise(0.0)
            ).alias("_buy_cost"),
            F.sum(
                F.when(
                    F.col("sisi") == "SELL",
                    F.col("lot") * LOT_SIZE * F.col("harga") - F.col("fee"),
                ).otherwise(0.0)
            ).alias("_sell_proceeds"),
        )
        .withColumn("net_lot", F.greatest(F.lit(0.0), F.col("_buy_lot") - F.col("_sell_lot")))
        .withColumn("modal", F.greatest(F.lit(0.0), F.col("_buy_cost") - F.col("_sell_proceeds")))
        .filter(F.col("net_lot") > 0)
        .withColumnRenamed("kode", "ticker")
    )

    latest_prices = gold_emiten.select(
        "ticker", F.col("harga_terakhir").alias("_latest_price")
    )
    holdings = (
        tx_position.join(latest_prices, "ticker", "left")
        .withColumn(
            "nilai_pasar",
            F.col("net_lot") * LOT_SIZE * F.coalesce(F.col("_latest_price"), F.lit(0.0)),
        )
        .filter(F.col("nilai_pasar") > 0)
        .select("id_investor", "ticker", "modal", "nilai_pasar")
    )

    holding_totals = (
        holdings.groupBy("id_investor")
        .agg(
            F.sum("nilai_pasar").alias("total_nilai_portofolio"),
            F.sum("modal").alias("total_modal_investasi"),
            F.countDistinct("ticker").alias("jumlah_emiten"),
        )
        .withColumn(
            "unrealized_pnl",
            F.col("total_nilai_portofolio") - F.col("total_modal_investasi"),
        )
        .withColumn(
            "return_persen",
            F.when(
                F.col("total_modal_investasi") > 0,
                (
                    F.col("total_nilai_portofolio")
                    / F.col("total_modal_investasi") - 1.0
                ) * 100.0,
            ).otherwise(0.0),
        )
    )

    weights = (
        holdings.join(
            holding_totals.select("id_investor", "total_nilai_portofolio"),
            "id_investor",
        )
        .withColumn("weight", F.col("nilai_pasar") / F.col("total_nilai_portofolio"))
        .select("id_investor", "ticker", "weight")
    )

    print("[GOLD] Preparing resumable portfolio daily returns...", flush=True)
    portfolio_daily_root = gold_dir / "_staging_portfolio_daily"
    portfolio_daily_root.mkdir(parents=True, exist_ok=True)

    weights_cached = weights.persist(StorageLevel.DISK_ONLY)
    stock_base_cached = stock_base.persist(StorageLevel.DISK_ONLY)
    trading_dates = [
        row["date"] for row in stock_base_cached.select("date").distinct().orderBy("date").collect()
    ]
    BATCH_SIZE = 10
    total_batches = (len(trading_dates) + BATCH_SIZE - 1) // BATCH_SIZE
    print(f"[GOLD] {len(trading_dates):,} dates | batch={BATCH_SIZE} | batches={total_batches}", flush=True)

    committed_batch_paths = []
    try:
        for start_idx in range(0, len(trading_dates), BATCH_SIZE):
            batch_dates = trading_dates[start_idx:start_idx + BATCH_SIZE]
            batch_no = start_idx // BATCH_SIZE
            final_path = portfolio_daily_root / f"batch_{batch_no:04d}"
            temp_path = portfolio_daily_root / f"_tmp_batch_{batch_no:04d}"

            if final_path.exists() and any(final_path.glob("*.parquet")):
                committed_batch_paths.append(str(final_path))
                continue

            if temp_path.exists():
                shutil.rmtree(str(temp_path), ignore_errors=True)

            batch_returns = (
                stock_base_cached.filter(F.col("date").isin(batch_dates))
                .select("ticker", "date", "daily_return")
            )
            batch_result = (
                weights_cached.join(batch_returns, "ticker", "inner")
                .groupBy("id_investor", "date")
                .agg(
                    F.sum(
                        F.col("weight") * F.coalesce(F.col("daily_return"), F.lit(0.0))
                    ).alias("portfolio_return")
                )
            )
            batch_result.write.mode("overwrite").parquet(str(temp_path))
            if final_path.exists():
                shutil.rmtree(str(final_path), ignore_errors=True)
            shutil.move(str(temp_path), str(final_path))
            committed_batch_paths.append(str(final_path))
    finally:
        weights_cached.unpersist()
        stock_base_cached.unpersist()

    if not committed_batch_paths:
        raise ValueError("Tidak ada batch portfolio_daily yang berhasil dibuat.")

    portfolio_daily = spark.read.parquet(*committed_batch_paths)
    portfolio_daily = materialize_parquet(
        portfolio_daily, "_staging_portfolio_daily_compacted", spark, "portfolio_daily compacted", gold_dir
    )

    w_order = Window.partitionBy("id_investor").orderBy("date")
    w_running = w_order.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    portfolio_curve = (
        portfolio_daily
        .withColumn(
            "_log_growth",
            F.when(
                F.col("portfolio_return") > -1.0,
                F.log1p("portfolio_return"),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn("_cum_value", F.exp(F.sum("_log_growth").over(w_running)))
        .withColumn("_running_peak", F.max("_cum_value").over(w_running))
        .withColumn(
            "_drawdown",
            F.when(
                F.col("_running_peak") > 0,
                (F.col("_cum_value") / F.col("_running_peak") - 1.0) * 100.0,
            ).otherwise(0.0),
        )
        .withColumn(
            "_rn_desc",
            F.row_number().over(
                Window.partitionBy("id_investor").orderBy(F.col("date").desc())
            ),
        )
    )
    portfolio_curve = materialize_parquet(portfolio_curve, "_staging_portfolio_curve", spark, "portfolio_curve", gold_dir)

    portfolio_stats = (
        portfolio_curve.groupBy("id_investor")
        .agg(
            F.stddev_samp("portfolio_return").alias("_vol_daily"),
            F.avg("portfolio_return").alias("_mean_daily"),
            F.min("_drawdown").alias("_min_drawdown"),
            F.percentile_approx(
                "portfolio_return", F.lit(0.05), F.lit(PERCENTILE_ACCURACY)
            ).alias("_q05"),
        )
        .withColumn(
            "volatilitas_tahunan",
            F.coalesce(F.col("_vol_daily"), F.lit(0.0))
            * F.sqrt(F.lit(TRADING_DAYS_PER_YEAR)) * 100.0,
        )
        .withColumn(
            "sharpe_ratio",
            F.when(
                F.col("_vol_daily") > 0,
                (
                    F.col("_mean_daily") * TRADING_DAYS_PER_YEAR
                    - RISK_FREE_RATE_ANNUAL
                ) / (F.col("_vol_daily") * F.sqrt(F.lit(TRADING_DAYS_PER_YEAR))),
            ).otherwise(0.0),
        )
        .withColumn("var_95_harian", F.greatest(F.lit(0.0), -F.col("_q05") * 100.0))
        .withColumn("max_drawdown", F.abs(F.coalesce(F.col("_min_drawdown"), F.lit(0.0))))
    )
    portfolio_stats = materialize_parquet(portfolio_stats, "_staging_portfolio_stats", spark, "portfolio_stats", gold_dir)

    portfolio_tail = (
        portfolio_curve.join(
            portfolio_stats.select("id_investor", "_q05"), "id_investor"
        )
        .groupBy("id_investor")
        .agg(
            F.first("_q05").alias("_q05"),
            F.avg(
                F.when(
                    F.col("portfolio_return") <= F.col("_q05"),
                    F.col("portfolio_return"),
                )
            ).alias("_tail_mean"),
        )
        .withColumn(
            "cvar_95_harian",
            F.greatest(
                F.greatest(F.lit(0.0), -F.col("_q05") * 100.0),
                -F.coalesce(F.col("_tail_mean"), F.lit(0.0)) * 100.0,
            ),
        )
        .select("id_investor", "cvar_95_harian")
    )
    portfolio_tail = materialize_parquet(portfolio_tail, "_staging_portfolio_tail", spark, "portfolio_tail", gold_dir)

    hhi = weights.groupBy("id_investor").agg(
        F.sum(F.pow("weight", 2)).alias("_hhi")
    )

    wa = weights.select("id_investor", F.col("ticker").alias("ticker_a"))
    wb = weights.select("id_investor", F.col("ticker").alias("ticker_b"))
    held_pairs = (
        wa.join(wb, "id_investor")
        .filter(F.col("ticker_a") < F.col("ticker_b"))
        .join(
            gold_corr.select("ticker_a", "ticker_b", "korelasi_pearson"),
            ["ticker_a", "ticker_b"], "left",
        )
        .groupBy("id_investor")
        .agg(
            F.avg(
                F.when(
                    F.col("korelasi_pearson").isNotNull(),
                    F.greatest(F.lit(0.0), F.col("korelasi_pearson")),
                )
            ).alias("_avg_positive_corr")
        )
    )

    recent10 = (
        portfolio_curve.filter(F.col("_rn_desc") <= 10)
        .groupBy("id_investor")
        .agg(F.stddev_samp("portfolio_return").alias("_sigma_recent"))
    )

    risk_components = (
        portfolio_stats
        .join(portfolio_tail, "id_investor", "left")
        .join(hhi, "id_investor", "left")
        .join(held_pairs, "id_investor", "left")
        .join(recent10, "id_investor", "left")
        .withColumn(
            "_cvar_norm",
            F.least(
                F.lit(1.0),
                F.greatest(
                    F.lit(0.0),
                    F.coalesce(F.col("cvar_95_harian"), F.lit(0.0)) / 8.0,
                ),
            ),
        )
        .withColumn(
            "_vol_ratio",
            F.when(
                F.col("_vol_daily") > 1e-8,
                F.coalesce(F.col("_sigma_recent"), F.col("_vol_daily"))
                / F.col("_vol_daily"),
            ).otherwise(1.0),
        )
        .withColumn("_avg_corr", F.coalesce(F.col("_avg_positive_corr"), F.lit(1.0)))
        .withColumn(
            "_regime_contagion",
            F.least(
                F.lit(1.0),
                F.greatest(
                    F.lit(0.0),
                    F.col("_vol_ratio") * F.col("_avg_corr") / 1.5,
                ),
            ),
        )
        .withColumn(
            "regime_adjusted_risk_score",
            F.round(
                100.0 * (
                    0.45 * F.col("_cvar_norm")
                    + 0.30 * F.coalesce(F.col("_hhi"), F.lit(1.0))
                    + 0.25 * F.col("_regime_contagion")
                ),
                2,
            ),
        )
    )
    risk_components = materialize_parquet(risk_components, "_staging_risk_components", spark, "risk_components", gold_dir)

    holding_totals = holding_totals.withColumnRenamed("id_investor", "investor_id")

    gold_portfolio = (
        investor.select("investor_id", "risk_profile", "provinsi", "pulau")
        .join(holding_totals, "investor_id", "left")
        .join(
            risk_components.select(
                F.col("id_investor").alias("investor_id"),
                "volatilitas_tahunan", "sharpe_ratio",
                "var_95_harian", "max_drawdown",
                F.col("_hhi").alias("hhi"),
                "regime_adjusted_risk_score",
            ),
            "investor_id", "left",
        )
        .join(
            portfolio_tail.select(
                F.col("id_investor").alias("investor_id"), "cvar_95_harian"
            ),
            "investor_id", "left",
        )
        .fillna({
            "total_nilai_portofolio": 0.0, "total_modal_investasi": 0.0,
            "unrealized_pnl": 0.0, "return_persen": 0.0, "jumlah_emiten": 0,
            "var_95_harian": 0.0, "cvar_95_harian": 0.0,
            "volatilitas_tahunan": 0.0, "sharpe_ratio": 0.0,
            "max_drawdown": 0.0, "hhi": 0.0, "regime_adjusted_risk_score": 0.0,
        })
        .withColumn("_computed_at", computed_col)
    )
    gold_portfolio = round_columns(gold_portfolio, {
        "total_nilai_portofolio": 2, "total_modal_investasi": 2,
        "unrealized_pnl": 2, "return_persen": 4, "var_95_harian": 4,
        "cvar_95_harian": 4, "volatilitas_tahunan": 4,
        "sharpe_ratio": 4, "max_drawdown": 4, "hhi": 4,
    })

    # ------------------------------------------------------------------
    # 4. Hierarchical Regional Rollup using Native .rollup() + grouping_id
    #    Mendukung agregasi keseluruhan & per bulan (K3 RM Cabang Alya)
    # ------------------------------------------------------------------
    tx_all = transaksi.withColumn(
        "bulan",
        F.date_format(F.col("waktu_order").cast("timestamp"), "yyyy-MM")
        if "waktu_order" in transaksi.columns
        else F.lit("ALL"),
    ).withColumn(
        "nilai_tx",
        F.when(
            F.upper(F.col("status")) == "FILLED",
            F.col("lot").cast("double") * F.lit(LOT_SIZE) * F.col("harga").cast("double"),
        ).otherwise(0.0),
    ).withColumn(
        "fee_val",
        F.when(
            F.upper(F.col("status")) == "FILLED",
            F.coalesce(F.col("fee").cast("double"), F.lit(0.0)),
        ).otherwise(0.0),
    )

    tx_inv_monthly = tx_all.groupBy(
        F.col("id_investor").alias("investor_id"), "bulan"
    ).agg(
        F.count("*").alias("n_order"),
        F.sum(F.when(F.upper(F.col("status")) != "FILLED", 1).otherwise(0)).alias("n_batal"),
        F.sum("nilai_tx").alias("total_nilai_transaksi"),
        F.sum("fee_val").alias("total_fee"),
    )

    rollup_monthly_base = (
        tx_inv_monthly.join(
            gold_portfolio.select(
                "investor_id", "pulau", "provinsi", "risk_profile",
                "total_nilai_portofolio", "var_95_harian", "regime_adjusted_risk_score",
            ),
            "investor_id",
            "inner",
        )
        .withColumnRenamed("risk_profile", "profil_risiko")
    )

    # Native PySpark .rollup() dengan grouping_id (0..15)
    rollup_monthly = (
        rollup_monthly_base
        .rollup("bulan", "pulau", "provinsi", "profil_risiko")
        .agg(
            F.grouping_id("bulan", "pulau", "provinsi", "profil_risiko").alias("grouping_id"),
            F.countDistinct("investor_id").alias("jumlah_investor"),
            F.sum("n_order").cast("bigint").alias("n_order"),
            F.sum("n_batal").cast("bigint").alias("n_batal"),
            F.sum("total_nilai_transaksi").alias("total_nilai_transaksi"),
            F.sum("total_fee").alias("total_fee"),
            F.avg("total_nilai_portofolio").alias("rata_rata_portofolio"),
            F.avg("var_95_harian").alias("rata_rata_var_95"),
            F.avg("regime_adjusted_risk_score").alias("rata_rata_risk_score"),
        )
        .withColumn(
            "level_agregasi",
            F.when(F.col("grouping_id") == 15, F.lit("NASIONAL"))
            .when(F.col("grouping_id") == 7, F.lit("BULAN_NASIONAL"))
            .when(F.col("grouping_id") == 3, F.lit("BULAN_PULAU"))
            .when(F.col("grouping_id") == 1, F.lit("BULAN_PROVINSI"))
            .when(F.col("grouping_id") == 0, F.lit("BULAN_PROVINSI_PROFIL"))
            .otherwise(F.lit("ROLLUP_CUSTOM")),
        )
    )

    # All-time regional hierarchy (.rollup pulau -> provinsi -> profil_risiko, bulan=NULL)
    inv_alltime = tx_all.groupBy(F.col("id_investor").alias("investor_id")).agg(
        F.count("*").alias("n_order"),
        F.sum(F.when(F.upper(F.col("status")) != "FILLED", 1).otherwise(0)).alias("n_batal"),
        F.sum("nilai_tx").alias("total_nilai_transaksi"),
        F.sum("fee_val").alias("total_fee"),
    )
    rollup_alltime_base = (
        gold_portfolio.join(inv_alltime, "investor_id", "left")
        .fillna({"n_order": 0, "n_batal": 0, "total_nilai_transaksi": 0.0, "total_fee": 0.0})
        .withColumnRenamed("risk_profile", "profil_risiko")
    )
    rollup_alltime = (
        rollup_alltime_base
        .rollup("pulau", "provinsi", "profil_risiko")
        .agg(
            (F.lit(8) + F.grouping_id("pulau", "provinsi", "profil_risiko")).alias("grouping_id"),
            F.countDistinct("investor_id").alias("jumlah_investor"),
            F.sum("n_order").cast("bigint").alias("n_order"),
            F.sum("n_batal").cast("bigint").alias("n_batal"),
            F.sum("total_nilai_transaksi").alias("total_nilai_transaksi"),
            F.sum("total_fee").alias("total_fee"),
            F.avg("total_nilai_portofolio").alias("rata_rata_portofolio"),
            F.avg("var_95_harian").alias("rata_rata_var_95"),
            F.avg("regime_adjusted_risk_score").alias("rata_rata_risk_score"),
        )
        .filter(F.col("grouping_id") < 15)  # Grand total (15) sudah ada di rollup_monthly
        .withColumn("bulan", F.lit(None).cast("string"))
        .withColumn(
            "level_agregasi",
            F.when(F.col("grouping_id") == 11, F.lit("PULAU"))
            .when(F.col("grouping_id") == 9, F.lit("PROVINSI"))
            .when(F.col("grouping_id") == 8, F.lit("PROVINSI_PROFIL"))
            .otherwise(F.lit("ROLLUP_WILAYAH")),
        )
    )

    select_rollup_cols = [
        "grouping_id",
        "level_agregasi",
        "bulan",
        "pulau",
        "provinsi",
        "profil_risiko",
        "jumlah_investor",
        "n_order",
        "n_batal",
        "total_nilai_transaksi",
        "total_fee",
        "rata_rata_portofolio",
        "rata_rata_var_95",
        "rata_rata_risk_score",
    ]
    gold_rollup = (
        rollup_monthly.select(*select_rollup_cols)
        .unionByName(rollup_alltime.select(*select_rollup_cols))
        .withColumn("risk_profile", F.col("profil_risiko"))
        .withColumn("_computed_at", computed_col)
    )
    gold_rollup = round_columns(gold_rollup, {
        "total_nilai_transaksi": 2, "total_fee": 2,
        "rata_rata_portofolio": 2, "rata_rata_var_95": 4,
        "rata_rata_risk_score": 2,
    })

    # ------------------------------------------------------------------
    # 5. Sector Allocation
    # ------------------------------------------------------------------
    total_market_tx = (
        gold_emiten.agg(F.sum("total_nilai_transaksi").alias("total")).first()["total"]
        or 0.0
    )
    gold_sector = (
        gold_emiten.groupBy("sector")
        .agg(
            F.count("ticker").alias("jumlah_emiten"),
            F.sum("total_nilai_transaksi").alias("total_nilai_transaksi"),
            F.avg("return_total_persen").alias("rata_rata_return_persen"),
            F.avg("volatilitas_tahunan").alias("rata_rata_volatilitas"),
        )
        .withColumn(
            "porsi_transaksi_persen",
            F.when(
                F.lit(total_market_tx) != 0,
                F.col("total_nilai_transaksi") / F.lit(total_market_tx) * 100.0,
            ).otherwise(0.0),
        )
        .withColumn("_computed_at", computed_col)
        .select(
            "sector", "jumlah_emiten", "total_nilai_transaksi",
            "porsi_transaksi_persen", "rata_rata_return_persen",
            "rata_rata_volatilitas", "_computed_at",
        )
        .orderBy(F.col("total_nilai_transaksi").desc())
    )
    gold_sector = round_columns(gold_sector, {
        "total_nilai_transaksi": 2, "porsi_transaksi_persen": 4,
        "rata_rata_return_persen": 4, "rata_rata_volatilitas": 4,
    })

    return {
        "gold_kinerja_saham": gold_kinerja,
        "gold_risiko_saham": gold_risiko_saham,
        "gold_kovarians": gold_kovarians,
        "gold_emiten_metrics": gold_emiten,
        "gold_correlation_matrix": gold_corr,
        "gold_portfolio_summary": gold_portfolio,
        "gold_rollup_wilayah": gold_rollup,
        "gold_sector_allocation": gold_sector,
    }


def run_gold_transformation(silver_dir: Path = SILVER_DIR, gold_dir: Path = GOLD_DIR) -> dict:
    started_at = datetime.now()
    gold_dir = Path(gold_dir)
    silver_dir = Path(silver_dir)
    gold_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName(SPARK_CONFIG["app_name"] + "-Gold")
        .master(SPARK_CONFIG["master"])
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "2g"))
        .config("spark.driver.maxResultSize", os.getenv("SPARK_DRIVER_MAX_RESULT_SIZE", "512m"))
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.default.parallelism", "4")
        .config(
            "spark.sql.adaptive.enabled",
            str(SPARK_CONFIG.get("adaptive_enabled", True)).lower(),
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 68)
    print(f"GOLD TRANSFORMATION - NATIVE PYSPARK (T={TRADING_DAYS_PER_YEAR})")
    print(f"Input Silver : {silver_dir}")
    print(f"Output Gold  : {gold_dir}")
    print("=" * 68)

    try:
        outputs = build_gold_tables(spark, silver_dir=silver_dir, gold_dir=gold_dir)
        report = {
            "engine": "pyspark_native",
            "trading_days_per_year": TRADING_DAYS_PER_YEAR,
            "computed_at": started_at.isoformat(),
            "tables": {},
        }
        for table_name in CORE_GOLD_TABLES:
            print(f"\n[PROCESSING] {table_name}", flush=True)
            df = outputs[table_name]
            output_path = gold_dir / table_name
            df.write.mode("overwrite").parquet(str(output_path))
            row_count = spark.read.parquet(str(output_path)).count()
            report["tables"][table_name] = {
                "rows": row_count,
                "path": str(output_path),
            }
            print(f"[OK] {table_name:28} -> {row_count:>10,} rows")

        print("\n[PROCESSING] R2 Supplementary Analytics (Cube, K1-K7, HKI Benchmark, Metadata)", flush=True)
        r2_report = run_supplementary_gold_analytics(spark, silver_dir=silver_dir, gold_dir=gold_dir)
        report["r2_analytics"] = r2_report["tables"]

        (gold_dir / "gold_pipeline_report.json").write_text(
            json.dumps(report, indent=4), encoding="utf-8"
        )
        elapsed = (datetime.now() - started_at).total_seconds()
        print("-" * 68)
        print(f"Gold transformation completed in {elapsed:.2f} seconds.")
    finally:
        spark.stop()

    print("\n[STORAGE] Exporting Gold tables atomically to dist/gold.duckdb...", flush=True)
    storage_report = export_gold_storage(gold_dir=gold_dir)
    report["storage"] = storage_report
    (gold_dir / "gold_pipeline_report.json").write_text(
        json.dumps(report, indent=4), encoding="utf-8"
    )
    print(f"[STORAGE] DuckDB status  : {storage_report['duckdb']['status']} ({storage_report['duckdb']['duckdb_path']})")
    print(f"[STORAGE] Postgres status: {storage_report['postgres']['status']}")
    return report


if __name__ == "__main__":
    run_gold_transformation()
