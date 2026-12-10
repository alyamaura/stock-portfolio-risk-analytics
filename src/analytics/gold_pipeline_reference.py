"""
Gold Layer Transformation & Quantitative Risk Analytics Pipeline (Developer 2).

Mendukung Dual-Engine:
- --engine local (default): Eksekusi cepat berbasis Pandas/PyArrow/NumPy (bebas isu winutils.exe di Windows).
- --engine spark: Eksekusi terdistribusi berbasis PySpark untuk integrasi pipeline Big Data (Developer 1).
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.config import DATA_DIR, GOLD_DIR, SILVER_DIR, SPARK_CONFIG

FIXTURE_SILVER_DIR = DATA_DIR / "fixtures" / "silver"
RISK_FREE_RATE_ANNUAL = 0.06  # Suku bunga bebas risiko acuan BI (6% per tahun)
TRADING_DAYS_PER_YEAR = 252

PROVINSI_TO_PULAU = {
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


def resolve_silver_dir(source_mode: str) -> Path:
    if source_mode == "fixture":
        return FIXTURE_SILVER_DIR
    if source_mode == "silver":
        return SILVER_DIR
    raise ValueError(f"Mode sumber tidak dikenal: {source_mode}. Pilih 'fixture' atau 'silver'.")


def ensure_pulau_pandas(df_investor: pd.DataFrame) -> pd.DataFrame:
    """Memastikan kolom 'provinsi' dan 'pulau' tersedia pada DataFrame investor."""
    df = df_investor.copy()
    if "provinsi" not in df.columns:
        df["provinsi"] = "DKI Jakarta"
    if "pulau" not in df.columns:
        df["pulau"] = df["provinsi"].map(PROVINSI_TO_PULAU).fillna("Lainnya")
    return df


def compute_rc_ptrs(
    portfolio_daily_returns: np.ndarray,
    weights: np.ndarray,
    tickers_held: list[str],
    corr_matrix: pd.DataFrame,
    cvar_95_pct: float,
) -> float:
    """
    [METODE ORISINAL KANDIDAT HKI]
    Regime-Calibrated Portfolio Tail-Risk Score (RC-PTRS) pada skala 0 - 100.
    """
    w1, w2, w3 = 0.45, 0.30, 0.25

    cvar_norm = min(1.0, max(0.0, cvar_95_pct / 8.0))
    hhi = float(np.sum(np.square(weights))) if len(weights) > 0 else 1.0
    hhi_norm = min(1.0, max(0.0, hhi))

    if len(portfolio_daily_returns) >= 12:
        sigma_hist = float(np.std(portfolio_daily_returns, ddof=1))
        sigma_recent = float(np.std(portfolio_daily_returns[-10:], ddof=1))
        vol_ratio = (sigma_recent / sigma_hist) if sigma_hist > 1e-8 else 1.0
    else:
        vol_ratio = 1.0

    valid_t = [t for t in tickers_held if t in corr_matrix.index]
    if len(valid_t) > 1:
        sub_corr = corr_matrix.loc[valid_t, valid_t].to_numpy()
        off_diag = sub_corr[~np.eye(len(valid_t), dtype=bool)]
        avg_corr = float(np.mean(np.clip(off_diag, 0.0, 1.0)))
    else:
        avg_corr = 1.0

    regime_contagion = min(1.0, max(0.0, (vol_ratio * avg_corr) / 1.5))

    raw_score = 100.0 * (w1 * cvar_norm + w2 * hhi_norm + w3 * regime_contagion)
    return round(float(np.clip(raw_score, 0.0, 100.0)), 2)


def compute_all_gold_tables_pandas(
    pdf_emiten: pd.DataFrame,
    pdf_investor: pd.DataFrame,
    pdf_indeks: pd.DataFrame,
    pdf_harga: pd.DataFrame,
    pdf_transaksi: pd.DataFrame,
    computed_at: datetime,
) -> dict[str, pd.DataFrame]:
    """Menghitung seluruh 5 tabel Gold secara deterministik dengan Pandas & NumPy."""

    # 1. Return harian emiten & IHSG
    df_h = pdf_harga.sort_values(["ticker", "date"]).copy()
    df_h["daily_return"] = df_h.groupby("ticker")["close"].pct_change()

    df_idx = pdf_indeks.sort_values("date").copy()
    df_idx["ihsg_return"] = df_idx["close_value"].pct_change()

    tx_valid = pdf_transaksi[pdf_transaksi["status"] == "FILLED"].copy() if "status" in pdf_transaksi.columns else pdf_transaksi.copy()
    tx_valid["nilai_tx"] = tx_valid["lot"] * 100.0 * tx_valid["harga"]

    tx_emiten_agg = (
        tx_valid.groupby("kode", as_index=False)
        .agg(
            total_lot_diperdagangkan=("lot", "sum"),
            total_nilai_transaksi=("nilai_tx", "sum"),
        )
        .rename(columns={"kode": "ticker"})
    )

    emiten_rows = []
    for ticker, grp in df_h.groupby("ticker"):
        grp = grp.sort_values("date")
        rets = grp["daily_return"].dropna().to_numpy(dtype=float)
        closes = grp["close"].to_numpy(dtype=float)

        harga_terakhir = float(closes[-1]) if len(closes) > 0 else 0.0
        return_1d = float(rets[-1] * 100.0) if len(rets) > 0 else 0.0
        return_total = float(((closes[-1] / closes[0]) - 1.0) * 100.0) if len(closes) > 1 and closes[0] > 0 else 0.0

        if len(rets) >= 2:
            vol_daily = float(np.std(rets, ddof=1))
            vol_annual = vol_daily * math.sqrt(TRADING_DAYS_PER_YEAR) * 100.0
            mean_annual = float(np.mean(rets)) * TRADING_DAYS_PER_YEAR
            sharpe = (mean_annual - RISK_FREE_RATE_ANNUAL) / (vol_daily * math.sqrt(TRADING_DAYS_PER_YEAR)) if vol_daily > 0 else 0.0

            q05 = float(np.percentile(rets, 5))
            tail_losses = rets[rets <= q05]
            var_95 = max(0.0, -q05 * 100.0)
            cvar_95 = max(var_95, -float(np.mean(tail_losses)) * 100.0) if len(tail_losses) > 0 else var_95

            merged_ihsg = pd.merge(grp[["date", "daily_return"]], df_idx[["date", "ihsg_return"]], on="date").dropna()
            if len(merged_ihsg) >= 2 and np.var(merged_ihsg["ihsg_return"]) > 0:
                cov_m = np.cov(merged_ihsg["daily_return"], merged_ihsg["ihsg_return"])[0, 1]
                beta_ihsg = float(cov_m / np.var(merged_ihsg["ihsg_return"], ddof=1))
            else:
                beta_ihsg = 1.0
        else:
            vol_annual, sharpe, var_95, cvar_95, beta_ihsg = 0.0, 0.0, 0.0, 0.0, 1.0

        emiten_rows.append({
            "ticker": ticker,
            "harga_terakhir": round(harga_terakhir, 2),
            "return_1d_persen": round(return_1d, 4),
            "return_total_persen": round(return_total, 4),
            "volatilitas_tahunan": round(vol_annual, 4),
            "var_95_harian": round(var_95, 4),
            "cvar_95_harian": round(cvar_95, 4),
            "sharpe_ratio": round(sharpe, 4),
            "beta_ihsg": round(beta_ihsg, 4),
        })

    gold_emiten = (
        pdf_emiten[["ticker", "company_name", "sector"]]
        .merge(pd.DataFrame(emiten_rows), on="ticker", how="left")
        .merge(tx_emiten_agg, on="ticker", how="left")
    )
    gold_emiten["total_lot_diperdagangkan"] = gold_emiten["total_lot_diperdagangkan"].fillna(0).astype("int64")
    gold_emiten["total_nilai_transaksi"] = gold_emiten["total_nilai_transaksi"].fillna(0.0).round(2)
    gold_emiten["_computed_at"] = computed_at

    # 2. Matriks Korelasi & Kovarians
    pivot_ret = df_h.pivot(index="date", columns="ticker", values="daily_return").dropna(how="all")
    corr_matrix = pivot_ret.corr().fillna(0.0)
    cov_matrix = pivot_ret.cov().fillna(0.0)
    sector_map = dict(zip(pdf_emiten["ticker"], pdf_emiten["sector"]))
    tickers = sorted(corr_matrix.columns.tolist())

    corr_rows = []
    for t_a in tickers:
        for t_b in tickers:
            corr_rows.append({
                "ticker_a": t_a,
                "ticker_b": t_b,
                "sector_a": sector_map.get(t_a, "Lainnya"),
                "sector_b": sector_map.get(t_b, "Lainnya"),
                "korelasi_pearson": round(float(np.clip(corr_matrix.loc[t_a, t_b], -1.0, 1.0)), 6),
                "kovarians_harian": round(float(cov_matrix.loc[t_a, t_b]), 8),
                "_computed_at": computed_at,
            })
    gold_corr = pd.DataFrame(corr_rows)

    # 3. Ringkasan Portofolio & Skor RC-PTRS per Investor
    pdf_inv = ensure_pulau_pandas(pdf_investor)
    latest_prices = dict(zip(gold_emiten["ticker"], gold_emiten["harga_terakhir"]))

    holdings_rows = []
    for (inv_id, ticker), grp in tx_valid.groupby(["id_investor", "kode"]):
        buys = grp[grp["sisi"].str.upper() == "BUY"]
        sells = grp[grp["sisi"].str.upper() == "SELL"]

        net_lot = max(0.0, float(buys["lot"].sum()) - float(sells["lot"].sum()))
        cost_buy = float((buys["lot"] * 100.0 * buys["harga"] + buys["fee"]).sum())
        proceeds_sell = float((sells["lot"] * 100.0 * sells["harga"] - sells["fee"]).sum())
        net_cost = max(0.0, cost_buy - proceeds_sell)

        if net_lot > 0:
            holdings_rows.append({
                "investor_id": inv_id,
                "ticker": ticker,
                "modal": net_cost,
                "nilai_pasar": net_lot * 100.0 * float(latest_prices.get(ticker, 0.0)),
            })

    pdf_hold = pd.DataFrame(holdings_rows)
    summary_rows = []

    for _, inv in pdf_inv.iterrows():
        inv_id = inv["investor_id"]
        inv_h = pdf_hold[pdf_hold["investor_id"] == inv_id] if not pdf_hold.empty else pd.DataFrame()

        if inv_h.empty or inv_h["nilai_pasar"].sum() <= 0:
            summary_rows.append({
                "investor_id": inv_id,
                "risk_profile": inv["risk_profile"],
                "provinsi": inv["provinsi"],
                "pulau": inv["pulau"],
                "total_nilai_portofolio": 0.0,
                "total_modal_investasi": 0.0,
                "unrealized_pnl": 0.0,
                "return_persen": 0.0,
                "jumlah_emiten": 0,
                "var_95_harian": 0.0,
                "cvar_95_harian": 0.0,
                "volatilitas_tahunan": 0.0,
                "sharpe_ratio": 0.0,
                "max_drawdown": 0.0,
                "regime_adjusted_risk_score": 0.0,
                "_computed_at": computed_at,
            })
            continue

        total_val = float(inv_h["nilai_pasar"].sum())
        total_modal = float(inv_h["modal"].sum())
        pnl = total_val - total_modal
        ret_pct = ((total_val / total_modal) - 1.0) * 100.0 if total_modal > 0 else 0.0

        tickers_held = inv_h["ticker"].tolist()
        weights = (inv_h["nilai_pasar"] / total_val).to_numpy(dtype=float)

        avail_tickers = [t for t in tickers_held if t in pivot_ret.columns]
        if avail_tickers:
            w_map = dict(zip(tickers_held, weights))
            w_vec = np.array([w_map[t] for t in avail_tickers], dtype=float)
            w_vec = w_vec / np.sum(w_vec)
            port_rets = pivot_ret[avail_tickers].fillna(0.0).to_numpy(dtype=float) @ w_vec
        else:
            port_rets = np.zeros(10, dtype=float)

        if len(port_rets) >= 2:
            vol_daily = float(np.std(port_rets, ddof=1))
            vol_annual = vol_daily * math.sqrt(TRADING_DAYS_PER_YEAR) * 100.0
            mean_annual = float(np.mean(port_rets)) * TRADING_DAYS_PER_YEAR
            sharpe = (mean_annual - RISK_FREE_RATE_ANNUAL) / (vol_daily * math.sqrt(TRADING_DAYS_PER_YEAR)) if vol_daily > 0 else 0.0

            q05 = float(np.percentile(port_rets, 5))
            tail = port_rets[port_rets <= q05]
            var_95 = max(0.0, -q05 * 100.0)
            cvar_95 = max(var_95, -float(np.mean(tail)) * 100.0) if len(tail) > 0 else var_95

            cum_curve = np.cumprod(1.0 + port_rets)
            running_max = np.maximum.accumulate(cum_curve)
            max_dd = abs(float(np.min((cum_curve - running_max) / running_max))) * 100.0
        else:
            vol_annual, sharpe, var_95, cvar_95, max_dd = 0.0, 0.0, 0.0, 0.0, 0.0

        rc_ptrs = compute_rc_ptrs(port_rets, weights, tickers_held, corr_matrix, cvar_95)

        summary_rows.append({
            "investor_id": inv_id,
            "risk_profile": inv["risk_profile"],
            "provinsi": inv["provinsi"],
            "pulau": inv["pulau"],
            "total_nilai_portofolio": round(total_val, 2),
            "total_modal_investasi": round(total_modal, 2),
            "unrealized_pnl": round(pnl, 2),
            "return_persen": round(ret_pct, 4),
            "jumlah_emiten": int(len(tickers_held)),
            "var_95_harian": round(var_95, 4),
            "cvar_95_harian": round(cvar_95, 4),
            "volatilitas_tahunan": round(vol_annual, 4),
            "sharpe_ratio": round(sharpe, 4),
            "max_drawdown": round(max_dd, 4),
            "regime_adjusted_risk_score": rc_ptrs,
            "_computed_at": computed_at,
        })

    gold_portfolio = pd.DataFrame(summary_rows)

    # 4. Rollup Wilayah Hierarkis (NASIONAL -> PULAU -> PROVINSI -> PROVINSI_PROFIL)
    tx_inv = (
        tx_valid.groupby("id_investor", as_index=False)["nilai_tx"]
        .sum()
        .rename(columns={"id_investor": "investor_id", "nilai_tx": "nilai_tx_investor"})
    )
    df_base = gold_portfolio.merge(tx_inv, on="investor_id", how="left")
    df_base["nilai_tx_investor"] = df_base["nilai_tx_investor"].fillna(0.0)

    rollup_levels = [
        ("NASIONAL", []),
        ("PULAU", ["pulau"]),
        ("PROVINSI", ["pulau", "provinsi"]),
        ("PROVINSI_PROFIL", ["pulau", "provinsi", "risk_profile"]),
    ]
    rollup_frames = []
    for level_name, group_cols in rollup_levels:
        if not group_cols:
            agg_df = pd.DataFrame([{
                "level_agregasi": level_name,
                "pulau": None,
                "provinsi": None,
                "risk_profile": None,
                "jumlah_investor": int(df_base["investor_id"].count()),
                "total_nilai_transaksi": round(float(df_base["nilai_tx_investor"].sum()), 2),
                "rata_rata_portofolio": round(float(df_base["total_nilai_portofolio"].mean()), 2),
                "rata_rata_var_95": round(float(df_base["var_95_harian"].mean()), 4),
                "rata_rata_risk_score": round(float(df_base["regime_adjusted_risk_score"].mean()), 2),
                "_computed_at": computed_at,
            }])
        else:
            agg_df = (
                df_base.groupby(group_cols, as_index=False)
                .agg(
                    jumlah_investor=("investor_id", "count"),
                    total_nilai_transaksi=("nilai_tx_investor", "sum"),
                    rata_rata_portofolio=("total_nilai_portofolio", "mean"),
                    rata_rata_var_95=("var_95_harian", "mean"),
                    rata_rata_risk_score=("regime_adjusted_risk_score", "mean"),
                )
            )
            agg_df["level_agregasi"] = level_name
            for col in ["pulau", "provinsi", "risk_profile"]:
                if col not in agg_df.columns:
                    agg_df[col] = None
            agg_df["total_nilai_transaksi"] = agg_df["total_nilai_transaksi"].round(2)
            agg_df["rata_rata_portofolio"] = agg_df["rata_rata_portofolio"].round(2)
            agg_df["rata_rata_var_95"] = agg_df["rata_rata_var_95"].round(4)
            agg_df["rata_rata_risk_score"] = agg_df["rata_rata_risk_score"].round(2)
            agg_df["_computed_at"] = computed_at
        rollup_frames.append(agg_df)

    gold_rollup = pd.concat(rollup_frames, ignore_index=True)[
        [
            "level_agregasi", "pulau", "provinsi", "risk_profile",
            "jumlah_investor", "total_nilai_transaksi", "rata_rata_portofolio",
            "rata_rata_var_95", "rata_rata_risk_score", "_computed_at",
        ]
    ]

    # 5. Alokasi & Kinerja per Sektor
    total_market_tx = float(gold_emiten["total_nilai_transaksi"].sum()) or 1.0
    gold_sector = (
        gold_emiten.groupby("sector", as_index=False)
        .agg(
            jumlah_emiten=("ticker", "count"),
            total_nilai_transaksi=("total_nilai_transaksi", "sum"),
            rata_rata_return_persen=("return_total_persen", "mean"),
            rata_rata_volatilitas=("volatilitas_tahunan", "mean"),
        )
        .sort_values("total_nilai_transaksi", ascending=False)
    )
    gold_sector["total_nilai_transaksi"] = gold_sector["total_nilai_transaksi"].round(2)
    gold_sector["porsi_transaksi_persen"] = ((gold_sector["total_nilai_transaksi"] / total_market_tx) * 100.0).round(4)
    gold_sector["rata_rata_return_persen"] = gold_sector["rata_rata_return_persen"].round(4)
    gold_sector["rata_rata_volatilitas"] = gold_sector["rata_rata_volatilitas"].round(4)
    gold_sector["_computed_at"] = computed_at
    gold_sector = gold_sector[
        [
            "sector", "jumlah_emiten", "total_nilai_transaksi",
            "porsi_transaksi_persen", "rata_rata_return_persen",
            "rata_rata_volatilitas", "_computed_at",
        ]
    ]

    return {
        "gold_emiten_metrics": gold_emiten,
        "gold_correlation_matrix": gold_corr,
        "gold_portfolio_summary": gold_portfolio,
        "gold_rollup_wilayah": gold_rollup,
        "gold_sector_allocation": gold_sector,
    }


def run_gold_pipeline(source_mode: str = "fixture", engine: str = "local") -> dict:
    started_at = datetime.now()
    silver_base = resolve_silver_dir(source_mode)
    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    print("=" * 65)
    print(f"GOLD ANALYTICS PIPELINE | SOURCE: {source_mode.upper()} | ENGINE: {engine.upper()}")
    print(f"Input Silver : {silver_base}")
    print(f"Output Gold  : {GOLD_DIR}")
    print("=" * 65)

    def read_parquet_local(name: str) -> pd.DataFrame:
        p = silver_base / f"silver_{name}"
        if not p.exists():
            raise FileNotFoundError(f"Tabel Silver tidak ditemukan: {p}")
        return pd.read_parquet(p)

    if engine == "local":
        pdf_emiten = read_parquet_local("emiten")
        pdf_investor = read_parquet_local("investor")
        pdf_indeks = read_parquet_local("indeks_harian")
        pdf_harga = read_parquet_local("harga_harian")
        pdf_transaksi = read_parquet_local("transaksi")

        outputs = compute_all_gold_tables_pandas(
            pdf_emiten, pdf_investor, pdf_indeks, pdf_harga, pdf_transaksi, started_at
        )

        summary_report = {
            "source_mode": source_mode,
            "engine": engine,
            "computed_at": started_at.isoformat(),
            "tables": {},
        }

        for table_name, df_out in outputs.items():
            out_dir = GOLD_DIR / table_name
            out_dir.mkdir(parents=True, exist_ok=True)
            for old_file in out_dir.glob("*.parquet"):
                old_file.unlink()
            out_file = out_dir / "part-00000.parquet"
            df_out.to_parquet(out_file, index=False)
            row_cnt = len(df_out)
            summary_report["tables"][table_name] = {
                "rows": row_cnt,
                "path": str(out_dir),
            }
            print(f"[OK] {table_name:26} -> {row_cnt:>6,} baris")

    elif engine == "spark":
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder
            .appName(SPARK_CONFIG["app_name"] + "-Gold")
            .master(SPARK_CONFIG["master"])
            .config("spark.sql.shuffle.partitions", str(SPARK_CONFIG["shuffle_partitions"]))
            .config("spark.default.parallelism", str(SPARK_CONFIG["default_parallelism"]))
            .config("spark.sql.adaptive.enabled", str(SPARK_CONFIG["adaptive_enabled"]).lower())
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        try:
            pdf_emiten = spark.read.parquet(str(silver_base / "silver_emiten")).toPandas()
            pdf_investor = spark.read.parquet(str(silver_base / "silver_investor")).toPandas()
            pdf_indeks = spark.read.parquet(str(silver_base / "silver_indeks_harian")).toPandas()
            pdf_harga = spark.read.parquet(str(silver_base / "silver_harga_harian")).toPandas()
            pdf_transaksi = spark.read.parquet(str(silver_base / "silver_transaksi")).toPandas()

            outputs = compute_all_gold_tables_pandas(
                pdf_emiten, pdf_investor, pdf_indeks, pdf_harga, pdf_transaksi, started_at
            )

            summary_report = {
                "source_mode": source_mode,
                "engine": engine,
                "computed_at": started_at.isoformat(),
                "tables": {},
            }
            for table_name, pdf_out in outputs.items():
                out_dir = GOLD_DIR / table_name
                spark_df = spark.createDataFrame(pdf_out)
                spark_df.coalesce(1).write.mode("overwrite").parquet(str(out_dir))
                row_cnt = len(pdf_out)
                summary_report["tables"][table_name] = {
                    "rows": row_cnt,
                    "path": str(out_dir),
                }
                print(f"[OK] {table_name:26} -> {row_cnt:>6,} baris")
        finally:
            spark.stop()
    else:
        raise ValueError(f"Engine tidak dikenal: {engine}")

    report_path = GOLD_DIR / "gold_pipeline_report.json"
    report_path.write_text(json.dumps(summary_report, indent=4), encoding="utf-8")

    elapsed = (datetime.now() - started_at).total_seconds()
    print(f"\nGold pipeline selesai dalam {elapsed:.2f} detik.")
    return summary_report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Jalankan Gold Layer Analytics Pipeline.")
    parser.add_argument(
        "--source",
        choices=["fixture", "silver"],
        default="fixture",
        help="Sumber data Silver: 'fixture' (data/fixtures/silver) atau 'silver' (data/silver).",
    )
    parser.add_argument(
        "--engine",
        choices=["local", "spark"],
        default="local",
        help="Engine eksekusi: 'local' (Pandas/PyArrow) atau 'spark' (PySpark).",
    )
    args = parser.parse_args()
    run_gold_pipeline(source_mode=args.source, engine=args.engine)
