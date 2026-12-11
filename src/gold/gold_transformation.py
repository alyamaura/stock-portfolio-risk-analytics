"""
Gold Layer Transformation - Stock Portfolio Risk Analytics
Native PySpark implementation for Developer 1.
No Pandas / NumPy / toPandas() is used in this pipeline.
"""

from __future__ import annotations

import json
import shutil
from datetime import datetime

from pyspark import StorageLevel

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from config.config import DATA_DIR, SPARK_CONFIG
from src.analytics.gold_pipeline import run_supplementary_gold_analytics
from src.storage.gold_writer import export_gold_storage
from src.analytics.gold_pipeline import run_supplementary_gold_analytics
from src.storage.gold_writer import export_gold_storage

SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"

TRADING_DAYS_PER_YEAR = 252
RISK_FREE_RATE_ANNUAL = 0.06
LOT_SIZE = 100
PERCENTILE_ACCURACY = 10000

GOLD_TABLES = (
    "gold_portfolio_summary",
    "gold_emiten_metrics",
    "gold_correlation_matrix",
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
    """Daily discrete return untuk emiten dan benchmark IHSG."""
    require_columns(harga, "silver_harga_harian", ["ticker", "date", "close"])
    require_columns(indeks, "silver_indeks_harian", ["index_code", "date", "close_value"])

    w_ticker = Window.partitionBy("ticker").orderBy("date")
    stock_returns = (
        harga.select("ticker", "date", F.col("close").cast("double").alias("close"))
        .withColumn("_prev_close", F.lag("close").over(w_ticker))
        .withColumn(
            "daily_return",
            F.when(
                F.col("_prev_close").isNotNull() & (F.col("_prev_close") != 0),
                F.col("close") / F.col("_prev_close") - 1.0,
            ),
        )
        .drop("_prev_close")
    )

    codes = [r["index_code"] for r in indeks.select("index_code").distinct().collect()]
    if len(codes) > 1:
        ihsg_code = next(
            (c for c in codes if str(c).upper() in {"IHSG", "IDX", "COMPOSITE", "SYNTH-COMP"}),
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
        indeks.select("date", F.col("close_value").cast("double").alias("close_value"))
        .withColumn("_prev_index", F.lag("close_value").over(w_index))
        .withColumn(
            "ihsg_return",
            F.when(
                F.col("_prev_index").isNotNull() & (F.col("_prev_index") != 0),
                F.col("close_value") / F.col("_prev_index") - 1.0,
            ),
        )
        .select("date", "ihsg_return")
    )
    return stock_returns, ihsg_returns


def materialize_parquet(df, path, spark, label):
    """Cut Spark lineage by writing and rereading a durable Parquet checkpoint."""
    path = GOLD_DIR / path
    print(f"[GOLD] Materializing {label} -> {path}", flush=True)
    df.write.mode("overwrite").parquet(str(path))
    return spark.read.parquet(str(path))


def build_gold_tables(spark: SparkSession, silver_dir=SILVER_DIR):
    computed_at = datetime.now()
    computed_col = F.lit(computed_at).cast("timestamp")

    # Read the five existing Silver tables.
    emiten = spark.read.parquet(str(silver_dir / "silver_emiten"))
    investor = spark.read.parquet(str(silver_dir / "silver_investor"))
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

    stock_returns, ihsg_returns = build_returns(harga, indeks)
    stock_base = stock_returns.filter(F.col("daily_return").isNotNull())

    # Only FILLED transactions are included.
    tx = (
        transaksi.filter(F.upper(F.col("status")) == "FILLED")
        .withColumn("sisi", F.upper(F.col("sisi")))
        .withColumn("lot", F.col("lot").cast("double"))
        .withColumn("harga", F.col("harga").cast("double"))
        .withColumn("fee", F.coalesce(F.col("fee").cast("double"), F.lit(0.0)))
        .withColumn("nilai_tx", F.col("lot") * LOT_SIZE * F.col("harga"))
    )

    # ------------------------------------------------------------------
    # 1. Gold emiten metrics
    # ------------------------------------------------------------------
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
        emiten.select("ticker", "company_name", "sector")
        .join(
            stock_stats.select(
                "ticker", "harga_terakhir", "return_1d_persen",
                "return_total_persen", "volatilitas_tahunan", "sharpe_ratio",
            ),
            "ticker", "left",
        )
        .join(stock_tail, "ticker", "left")
        .join(beta, "ticker", "left")
        .join(tx_emiten, "ticker", "left")
        .fillna({
            "harga_terakhir": 0.0, "return_1d_persen": 0.0,
            "return_total_persen": 0.0, "volatilitas_tahunan": 0.0,
            "var_95_harian": 0.0, "cvar_95_harian": 0.0,
            "sharpe_ratio": 0.0, "beta_ihsg": 1.0,
            "total_lot_diperdagangkan": 0.0, "total_nilai_transaksi": 0.0,
        })
        .withColumn("_computed_at", computed_col)
    )
    gold_emiten = round_columns(gold_emiten, {
        "harga_terakhir": 2, "return_1d_persen": 4,
        "return_total_persen": 4, "volatilitas_tahunan": 4,
        "var_95_harian": 4, "cvar_95_harian": 4,
        "sharpe_ratio": 4, "beta_ihsg": 4,
        "total_nilai_transaksi": 2,
    })

    # Break lineage before downstream portfolio calculations.
    gold_emiten = materialize_parquet(gold_emiten, "_staging_gold_emiten", spark, "gold_emiten_metrics")

    # ------------------------------------------------------------------
    # 2. Gold correlation matrix (pairwise complete daily observations)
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
    gold_corr = materialize_parquet(gold_corr, "_staging_gold_correlation", spark, "gold_correlation_matrix")

    # ------------------------------------------------------------------
    # 3. Portfolio holdings and risk metrics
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

    
    # ------------------------------------------------------------------
    # Portfolio daily returns - resumable, independently committed batches
    # ------------------------------------------------------------------
    print("[GOLD] Preparing resumable portfolio daily returns...", flush=True)
    portfolio_daily_root = GOLD_DIR / "_staging_portfolio_daily"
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

            # A batch is reusable only when its committed directory exists.
            if final_path.exists() and any(final_path.glob("*.parquet")):
                print(f"[GOLD] Reusing batch {batch_no + 1}/{total_batches}", flush=True)
                committed_batch_paths.append(str(final_path))
                continue

            if temp_path.exists():
                shutil.rmtree(str(temp_path), ignore_errors=True)

            print(f"[GOLD] Computing batch {batch_no + 1}/{total_batches}", flush=True)
            batch_returns = stock_base_cached.filter(F.col("date").isin(batch_dates)).select("ticker", "date", "daily_return")
            batch_result = (
                weights_cached.join(batch_returns, "ticker", "inner")
                .groupBy("id_investor", "date")
                .agg(F.sum(F.col("weight") * F.coalesce(F.col("daily_return"), F.lit(0.0))).alias("portfolio_return"))
            )
            batch_result.write.mode("overwrite").parquet(str(temp_path))
            # Commit only after Spark finished writing the entire batch.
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
    portfolio_daily = materialize_parquet(portfolio_daily, "_staging_portfolio_daily_compacted", spark, "portfolio_daily compacted")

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

    portfolio_curve = materialize_parquet(portfolio_curve, "_staging_portfolio_curve", spark, "portfolio_curve")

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

    portfolio_stats = materialize_parquet(portfolio_stats, "_staging_portfolio_stats", spark, "portfolio_stats")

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

    portfolio_tail = materialize_parquet(portfolio_tail, "_staging_portfolio_tail", spark, "portfolio_tail")

    hhi = weights.groupBy("id_investor").agg(
        F.sum(F.pow("weight", 2)).alias("_hhi")
    )

    # Mean positive off-diagonal correlation of tickers held by each investor.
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

    risk_components = materialize_parquet(risk_components, "_staging_risk_components", spark, "risk_components")

    holding_totals = holding_totals.withColumnRenamed(
        "id_investor",
        "investor_id"
    )

    gold_portfolio = (
        investor.select("investor_id", "risk_profile", "provinsi", "pulau")
        .join(holding_totals, "investor_id", "left")
        .join(
            risk_components.select(
                F.col("id_investor").alias("investor_id"),
                "volatilitas_tahunan", "sharpe_ratio",
                "var_95_harian", "max_drawdown", "regime_adjusted_risk_score",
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
            "max_drawdown": 0.0, "regime_adjusted_risk_score": 0.0,
        })
        .withColumn("_computed_at", computed_col)
    )
    gold_portfolio = round_columns(gold_portfolio, {
        "total_nilai_portofolio": 2, "total_modal_investasi": 2,
        "unrealized_pnl": 2, "return_persen": 4, "var_95_harian": 4,
        "cvar_95_harian": 4, "volatilitas_tahunan": 4,
        "sharpe_ratio": 4, "max_drawdown": 4,
    })

    # ------------------------------------------------------------------
    # 4. Hierarchical regional rollup
    # ------------------------------------------------------------------
    investor_tx = tx.groupBy(
        F.col("id_investor").alias("investor_id")
    ).agg(F.sum("nilai_tx").alias("total_nilai_transaksi"))

    rollup_base = gold_portfolio.join(
        investor_tx, "investor_id", "left"
    ).fillna({"total_nilai_transaksi": 0.0})

    grouping_sets = [
        ([], "NASIONAL"),
        (["pulau"], "PULAU"),
        (["pulau", "provinsi"], "PROVINSI"),
        (["pulau", "provinsi", "risk_profile"], "PROVINSI_PROFIL"),
    ]
    rollup_parts = []
    for group_cols, level in grouping_sets:
        if group_cols:
            part = rollup_base.groupBy(*group_cols).agg(
                F.count("investor_id").alias("jumlah_investor"),
                F.sum("total_nilai_transaksi").alias("total_nilai_transaksi"),
                F.avg("total_nilai_portofolio").alias("rata_rata_portofolio"),
                F.avg("var_95_harian").alias("rata_rata_var_95"),
                F.avg("regime_adjusted_risk_score").alias("rata_rata_risk_score"),
            )
        else:
            part = rollup_base.agg(
                F.count("investor_id").alias("jumlah_investor"),
                F.sum("total_nilai_transaksi").alias("total_nilai_transaksi"),
                F.avg("total_nilai_portofolio").alias("rata_rata_portofolio"),
                F.avg("var_95_harian").alias("rata_rata_var_95"),
                F.avg("regime_adjusted_risk_score").alias("rata_rata_risk_score"),
            )
        for col_name in ["pulau", "provinsi", "risk_profile"]:
            if col_name not in part.columns:
                part = part.withColumn(col_name, F.lit(None).cast("string"))
        part = (
            part.withColumn("level_agregasi", F.lit(level))
            .withColumn("_computed_at", computed_col)
            .select(
                "level_agregasi", "pulau", "provinsi", "risk_profile",
                "jumlah_investor", "total_nilai_transaksi",
                "rata_rata_portofolio", "rata_rata_var_95",
                "rata_rata_risk_score", "_computed_at",
            )
        )
        rollup_parts.append(part)

    gold_rollup = rollup_parts[0]
    for part in rollup_parts[1:]:
        gold_rollup = gold_rollup.unionByName(part)
    gold_rollup = round_columns(gold_rollup, {
        "total_nilai_transaksi": 2, "rata_rata_portofolio": 2,
        "rata_rata_var_95": 4, "rata_rata_risk_score": 2,
    })

    # ------------------------------------------------------------------
    # 5. Sector allocation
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
        "gold_emiten_metrics": gold_emiten,
        "gold_correlation_matrix": gold_corr,
        "gold_portfolio_summary": gold_portfolio,
        "gold_rollup_wilayah": gold_rollup,
        "gold_sector_allocation": gold_sector,
    }


def run_gold_transformation() -> dict:
    started_at = datetime.now()
    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName(SPARK_CONFIG["app_name"] + "-Gold")
        .master(SPARK_CONFIG["master"])
        .config("spark.driver.memory", "3g")
        .config("spark.executor.memory", "3g")
        .config("spark.driver.maxResultSize", "1g")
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
    print("GOLD TRANSFORMATION - NATIVE PYSPARK")
    print(f"Input Silver : {SILVER_DIR}")
    print(f"Output Gold  : {GOLD_DIR}")
    print("=" * 68)

    try:
        outputs = build_gold_tables(spark, SILVER_DIR)
        report = {
            "engine": "pyspark_native",
            "computed_at": started_at.isoformat(),
            "tables": {},
        }
        for table_name in GOLD_TABLES:
            print(f"\n[PROCESSING] {table_name}", flush=True)
            df = outputs[table_name]
            output_path = GOLD_DIR / table_name
            df.write.mode("overwrite").parquet(str(output_path))
            row_count = spark.read.parquet(str(output_path)).count()
            report["tables"][table_name] = {
                "rows": row_count,
                "path": str(output_path),
            }
            print(f"[OK] {table_name:28} -> {row_count:>10,} rows")

        print("\n[PROCESSING] R2 Supplementary Analytics (Cube, HKI Benchmark, Metadata)", flush=True)
        r2_report = run_supplementary_gold_analytics(spark, silver_dir=SILVER_DIR, gold_dir=GOLD_DIR)
        report["r2_analytics"] = r2_report["tables"]

        (GOLD_DIR / "gold_pipeline_report.json").write_text(
            json.dumps(report, indent=4), encoding="utf-8"
        )
        elapsed = (datetime.now() - started_at).total_seconds()
        print("-" * 68)
        print(f"Gold transformation completed in {elapsed:.2f} seconds.")
    finally:
        spark.stop()

    print("\n[STORAGE] Exporting Gold tables atomically to dist/gold.duckdb...", flush=True)
    storage_report = export_gold_storage(gold_dir=GOLD_DIR)
    report["storage"] = storage_report
    (GOLD_DIR / "gold_pipeline_report.json").write_text(
        json.dumps(report, indent=4), encoding="utf-8"
    )
    print(f"[STORAGE] DuckDB status  : {storage_report['duckdb']['status']} ({storage_report['duckdb']['duckdb_path']})")
    print(f"[STORAGE] Postgres status: {storage_report['postgres']['status']}")
    return report


if __name__ == "__main__":
    run_gold_transformation()
