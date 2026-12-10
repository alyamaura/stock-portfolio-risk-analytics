"""
Monte Carlo Portfolio Simulation & Efficient Frontier Optimizer (Developer 2).

Menyediakan mesin analitik prediktif dan preskriptif untuk lapisan Streamlit UI:
1. Simulasi Monte Carlo multivariat (Cholesky Decomposition) untuk proyeksi nilai portofolio.
2. Optimasi alokasi aset (Maximum Sharpe Ratio & Minimum Volatility) berbasis simulasi Dirichlet.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.config import DATA_DIR, SILVER_DIR

FIXTURE_SILVER_DIR = DATA_DIR / "fixtures" / "silver"
TRADING_DAYS_PER_YEAR = 252
RISK_FREE_RATE_ANNUAL = 0.06


def load_daily_returns(source_mode: str = "fixture") -> pd.DataFrame:
    """Memuat matriks return harian historis (index: date, columns: ticker)."""
    base_dir = FIXTURE_SILVER_DIR if source_mode == "fixture" else SILVER_DIR
    harga_path = base_dir / "silver_harga_harian"
    if not harga_path.exists():
        raise FileNotFoundError(f"Tabel silver_harga_harian tidak ditemukan di {harga_path}")

    df_h = pd.read_parquet(harga_path).sort_values(["ticker", "date"])
    df_h["daily_return"] = df_h.groupby("ticker")["close"].pct_change()
    pivot_ret = df_h.pivot(index="date", columns="ticker", values="daily_return").dropna(how="all")
    return pivot_ret.fillna(0.0)


def run_monte_carlo_simulation(
    returns_df: pd.DataFrame,
    weights: dict[str, float],
    initial_value: float = 100_000_000.0,
    horizon_days: int = 30,
    n_simulations: int = 1000,
    seed: int = 42,
) -> dict:
    """
    Menjalankan simulasi Monte Carlo (Geometric Brownian Motion multivariat berkorelasi)
    untuk memproyeksikan distribusi nilai portofolio selama `horizon_days` hari perdagangan.
    """
    rng = np.random.default_rng(seed)
    tickers = [t for t in weights.keys() if t in returns_df.columns and weights[t] > 0]
    if not tickers:
        raise ValueError("Tidak ada ticker valid dengan bobot > 0 pada data return.")

    w_vec = np.array([weights[t] for t in tickers], dtype=float)
    w_vec = w_vec / np.sum(w_vec)

    sub_ret = returns_df[tickers]
    mu_daily = sub_ret.mean().to_numpy(dtype=float)
    cov_daily = sub_ret.cov().to_numpy(dtype=float)

    # Regularisasi kecil pada diagonal matriks kovarians agar selalu positive-definite
    cov_reg = cov_daily + np.eye(len(tickers)) * 1e-8
    chol_L = np.linalg.cholesky(cov_reg)

    drift = mu_daily - 0.5 * np.diag(cov_daily)
    # Shape: (n_simulations, horizon_days, n_assets)
    z = rng.standard_normal((n_simulations, horizon_days, len(tickers)))
    correlated_shocks = z @ chol_L.T
    daily_log_returns = drift + correlated_shocks
    asset_growth = np.exp(daily_log_returns)

    # Jalur pertumbuhan masing-masing aset dari hari 0 sampai horizon_days
    cum_asset_paths = np.cumprod(asset_growth, axis=1)
    # Nilai portofolio per simulasi dan per hari
    portfolio_paths = initial_value * (cum_asset_paths @ w_vec)
    # Tambahkan titik awal (hari ke-0)
    start_col = np.full((n_simulations, 1), initial_value)
    full_paths = np.hstack([start_col, portfolio_paths])

    terminal_values = full_paths[:, -1]
    terminal_returns_pct = ((terminal_values / initial_value) - 1.0) * 100.0

    p05_var_loss = max(0.0, float(-np.percentile(terminal_returns_pct, 5)))
    tail = terminal_returns_pct[terminal_returns_pct <= np.percentile(terminal_returns_pct, 5)]
    p05_cvar_loss = max(p05_var_loss, float(-np.mean(tail))) if len(tail) > 0 else p05_var_loss

    percentile_df = pd.DataFrame({
        "hari_ke": np.arange(0, horizon_days + 1),
        "p05_pesimis": np.percentile(full_paths, 5, axis=0).round(2),
        "p25_bawah": np.percentile(full_paths, 25, axis=0).round(2),
        "p50_median": np.percentile(full_paths, 50, axis=0).round(2),
        "p75_atas": np.percentile(full_paths, 75, axis=0).round(2),
        "p95_optimis": np.percentile(full_paths, 95, axis=0).round(2),
    })

    return {
        "tickers": tickers,
        "weights": dict(zip(tickers, np.round(w_vec, 4).tolist())),
        "initial_value": round(initial_value, 2),
        "horizon_days": horizon_days,
        "n_simulations": n_simulations,
        "expected_terminal_value": round(float(np.mean(terminal_values)), 2),
        "median_terminal_value": round(float(np.median(terminal_values)), 2),
        "var_95_horizon_persen": round(p05_var_loss, 4),
        "cvar_95_horizon_persen": round(p05_cvar_loss, 4),
        "prob_profit_persen": round(float(np.mean(terminal_values > initial_value) * 100.0), 2),
        "percentile_paths": percentile_df,
    }


def optimize_portfolio_frontier(
    returns_df: pd.DataFrame,
    tickers: Optional[list[str]] = None,
    n_portfolios: int = 3000,
    seed: int = 42,
) -> dict:
    """
    Menghasilkan simulasi Efficient Frontier untuk menemukan alokasi bobot optimal:
    - Maximum Sharpe Ratio (imbal hasil per unit risiko tertinggi)
    - Minimum Volatility (risiko fluktuasi terendah)
    """
    rng = np.random.default_rng(seed)
    selected = [t for t in (tickers or returns_df.columns.tolist()) if t in returns_df.columns]
    if len(selected) < 2:
        raise ValueError("Minimal dibutuhkan 2 emiten untuk optimasi portofolio.")

    sub_ret = returns_df[selected]
    mean_annual = sub_ret.mean().to_numpy(dtype=float) * TRADING_DAYS_PER_YEAR
    cov_annual = sub_ret.cov().to_numpy(dtype=float) * TRADING_DAYS_PER_YEAR

    weights_matrix = rng.dirichlet(np.ones(len(selected)), size=n_portfolios)
    port_returns = weights_matrix @ mean_annual
    port_vols = np.sqrt(np.einsum("ij,jk,ik->i", weights_matrix, cov_annual, weights_matrix))
    port_sharpes = np.where(
        port_vols > 1e-8,
        (port_returns - RISK_FREE_RATE_ANNUAL) / port_vols,
        0.0,
    )

    idx_max_sharpe = int(np.argmax(port_sharpes))
    idx_min_vol = int(np.argmin(port_vols))

    frontier_df = pd.DataFrame({
        "return_tahunan_persen": np.round(port_returns * 100.0, 4),
        "volatilitas_tahunan_persen": np.round(port_vols * 100.0, 4),
        "sharpe_ratio": np.round(port_sharpes, 4),
    })

    return {
        "tickers": selected,
        "max_sharpe": {
            "weights": dict(zip(selected, np.round(weights_matrix[idx_max_sharpe], 4).tolist())),
            "return_tahunan_persen": round(float(port_returns[idx_max_sharpe] * 100.0), 4),
            "volatilitas_tahunan_persen": round(float(port_vols[idx_max_sharpe] * 100.0), 4),
            "sharpe_ratio": round(float(port_sharpes[idx_max_sharpe]), 4),
        },
        "min_volatility": {
            "weights": dict(zip(selected, np.round(weights_matrix[idx_min_vol], 4).tolist())),
            "return_tahunan_persen": round(float(port_returns[idx_min_vol] * 100.0), 4),
            "volatilitas_tahunan_persen": round(float(port_vols[idx_min_vol] * 100.0), 4),
            "sharpe_ratio": round(float(port_sharpes[idx_min_vol]), 4),
        },
        "frontier_samples": frontier_df,
    }


if __name__ == "__main__":
    rets = load_daily_returns("fixture")
    sample_tickers = rets.columns[:4].tolist()
    equal_weights = {t: 1.0 / len(sample_tickers) for t in sample_tickers}

    mc = run_monte_carlo_simulation(rets, equal_weights, initial_value=100_000_000.0, horizon_days=30)
    print("=== Uji Simulasi Monte Carlo (30 Hari) ===")
    print(f"Emiten          : {mc['weights']}")
    print(f"Expected Akhir  : Rp {mc['expected_terminal_value']:,.2f}")
    print(f"VaR 95% Horizon : {mc['var_95_horizon_persen']}%")
    print(f"Prob. Profit    : {mc['prob_profit_persen']}%")

    opt = optimize_portfolio_frontier(rets, tickers=sample_tickers)
    print("\n=== Uji Optimasi Efficient Frontier ===")
    print("Max Sharpe Weights :", opt["max_sharpe"]["weights"], "| Sharpe:", opt["max_sharpe"]["sharpe_ratio"])
    print("Min Vol Weights    :", opt["min_volatility"]["weights"], "| Vol:", opt["min_volatility"]["volatilitas_tahunan_persen"], "%")