"""
Quantitative Portfolio Optimizer & Monte Carlo Simulation (R2.2).

100% bebas Pandas: menggunakan NumPy, SciPy (`scipy.optimize.minimize` SLSQP),
dan DuckDB untuk membaca matriks kovarians serta metrik emiten dari lapisan Gold.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Optional

import duckdb
import numpy as np
from scipy.optimize import minimize

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.config import GOLD_DIR

DEFAULT_DUCKDB_PATH = PROJECT_ROOT / "dist" / "gold.duckdb"
TRADING_DAYS_PER_YEAR = 252
RISK_FREE_RATE_ANNUAL = 0.06


def load_gold_cov_and_returns(
    tickers: Optional[list[str]] = None,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
) -> tuple[list[str], np.ndarray, np.ndarray]:
    """
    Memuat vektor return rata-rata tahunan dan matriks kovarians tahunan
    dari `dist/gold.duckdb` (atau fallback ke `data/gold/*.parquet`) tanpa Pandas.
    """
    use_duckdb = Path(duckdb_path).exists()
    con = duckdb.connect(database=str(duckdb_path) if use_duckdb else ":memory:", read_only=use_duckdb)
    try:
        emiten_src = (
            "gold_emiten_metrics"
            if use_duckdb
            else f"read_parquet('{(Path(gold_dir) / 'gold_emiten_metrics' / '*.parquet').as_posix()}')"
        )
        corr_src = (
            "gold_correlation_matrix"
            if use_duckdb
            else f"read_parquet('{(Path(gold_dir) / 'gold_correlation_matrix' / '*.parquet').as_posix()}')"
        )

        if tickers:
            placeholders = ", ".join(["?"] * len(tickers))
            rows_emiten = con.execute(
                f"""
                SELECT ticker, return_total_persen, volatilitas_tahunan, sharpe_ratio
                FROM {emiten_src}
                WHERE ticker IN ({placeholders})
                ORDER BY ticker
                """,
                list(tickers),
            ).fetchall()
        else:
            rows_emiten = con.execute(
                f"""
                SELECT ticker, return_total_persen, volatilitas_tahunan, sharpe_ratio
                FROM {emiten_src}
                ORDER BY total_nilai_transaksi DESC
                LIMIT 15
                """
            ).fetchall()

        selected = sorted([r[0] for r in rows_emiten])
        if len(selected) < 2:
            raise ValueError("Minimal dibutuhkan 2 emiten valid dari Gold untuk optimasi.")

        # Rekonstruksi return tahunan dari sharpe_ratio & volatilitas_tahunan:
        # mu_annual = R_f + sharpe * sigma_annual
        mu_map: dict[str, float] = {}
        for t, _, vol_pct, sharpe in rows_emiten:
            vol_dec = float(vol_pct or 0.0) / 100.0
            sh = float(sharpe or 0.0)
            mu_map[t] = RISK_FREE_RATE_ANNUAL + sh * vol_dec

        return_rata2 = np.array([mu_map[t] for t in selected], dtype=float)

        ph = ", ".join(["?"] * len(selected))
        cov_rows = con.execute(
            f"""
            SELECT ticker_a, ticker_b, kovarians_harian
            FROM {corr_src}
            WHERE ticker_a IN ({ph}) AND ticker_b IN ({ph})
            """,
            selected + selected,
        ).fetchall()

        idx_map = {t: i for i, t in enumerate(selected)}
        n = len(selected)
        cov_daily = np.zeros((n, n), dtype=float)
        for ta, tb, cov_val in cov_rows:
            i, j = idx_map[ta], idx_map[tb]
            cov_daily[i, j] = float(cov_val or 0.0)
            cov_daily[j, i] = float(cov_val or 0.0)

        kovarians = cov_daily * TRADING_DAYS_PER_YEAR
        return selected, return_rata2, kovarians
    finally:
        con.close()


def efficient_frontier(
    kovarians: np.ndarray,
    return_rata2: np.ndarray,
    n_points: int = 25,
    risk_free_rate: float = RISK_FREE_RATE_ANNUAL,
) -> dict:
    """
    [R2.2] Menghitung kurva Efficient Frontier, bobot Minimum Variance, dan bobot
    Maximum Sharpe Ratio menggunakan `scipy.optimize.minimize` (metode SLSQP).

    Parameters
    ----------
    kovarians : np.ndarray
        Matriks kovarians return aset simetris berukuran (N, N).
    return_rata2 : np.ndarray
        Vektor ekspektasi return tahunan berukuran (N,).
    n_points : int
        Jumlah titik target return pada kurva Efficient Frontier.
    risk_free_rate : float
        Suku bunga bebas risiko tahunan (default 0.06 / 6%).
    """
    cov = np.asarray(kovarians, dtype=float)
    mu = np.asarray(return_rata2, dtype=float).ravel()
    n = len(mu)

    if cov.shape != (n, n):
        raise ValueError(f"Dimensi matriks kovarians {cov.shape} tidak sesuai dengan vektor return ({n},).")
    if n < 2:
        raise ValueError("Minimal dibutuhkan 2 aset untuk optimasi Efficient Frontier.")

    # Regularisasi numerik kecil pada diagonal agar matriks kovarians terjamin positive semi-definite
    cov_reg = 0.5 * (cov + cov.T) + np.eye(n) * 1e-10
    bounds = tuple((0.0, 1.0) for _ in range(n))
    w0 = np.full(n, 1.0 / n, dtype=float)
    sum_constraint = {"type": "eq", "fun": lambda w: np.sum(w) - 1.0}

    def port_return(w: np.ndarray) -> float:
        return float(np.dot(w, mu))

    def port_vol(w: np.ndarray) -> float:
        return float(np.sqrt(max(1e-16, np.dot(w, cov_reg @ w))))

    def neg_sharpe(w: np.ndarray) -> float:
        vol = port_vol(w)
        return -(port_return(w) - risk_free_rate) / vol

    # 1. Minimum Volatility Portfolio
    res_min_vol = minimize(
        port_vol,
        w0,
        method="SLSQP",
        bounds=bounds,
        constraints=[sum_constraint],
        options={"ftol": 1e-12, "maxiter": 500},
    )
    w_min_vol = np.clip(res_min_vol.x, 0.0, 1.0)
    w_min_vol /= np.sum(w_min_vol)

    # 2. Maximum Sharpe Ratio Portfolio
    res_max_sharpe = minimize(
        neg_sharpe,
        w0,
        method="SLSQP",
        bounds=bounds,
        constraints=[sum_constraint],
        options={"ftol": 1e-12, "maxiter": 500},
    )
    w_max_sharpe = np.clip(res_max_sharpe.x, 0.0, 1.0)
    w_max_sharpe /= np.sum(w_max_sharpe)

    # 3. Kurva Efficient Frontier untuk berbagai target return
    r_min = port_return(w_min_vol)
    r_max = float(np.max(mu))
    if r_max <= r_min + 1e-8:
        target_returns = np.array([r_min], dtype=float)
    else:
        target_returns = np.linspace(r_min, r_max, max(2, n_points))

    frontier_points: list[dict] = []
    for target in target_returns:
        target_constraint = {"type": "eq", "fun": lambda w, t=target: np.dot(w, mu) - t}
        res_pt = minimize(
            port_vol,
            w_min_vol,
            method="SLSQP",
            bounds=bounds,
            constraints=[sum_constraint, target_constraint],
            options={"ftol": 1e-10, "maxiter": 400},
        )
        if res_pt.success:
            w_pt = np.clip(res_pt.x, 0.0, 1.0)
            w_pt /= np.sum(w_pt)
            ret_val = port_return(w_pt)
            vol_val = port_vol(w_pt)
            sh_val = (ret_val - risk_free_rate) / vol_val if vol_val > 1e-8 else 0.0
            frontier_points.append({
                "return_tahunan_persen": round(ret_val * 100.0, 4),
                "volatilitas_tahunan_persen": round(vol_val * 100.0, 4),
                "sharpe_ratio": round(sh_val, 4),
                "weights": np.round(w_pt, 6).tolist(),
            })

    ret_ms = port_return(w_max_sharpe)
    vol_ms = port_vol(w_max_sharpe)
    sh_ms = (ret_ms - risk_free_rate) / vol_ms if vol_ms > 1e-8 else 0.0

    ret_mv = port_return(w_min_vol)
    vol_mv = port_vol(w_min_vol)
    sh_mv = (ret_mv - risk_free_rate) / vol_mv if vol_mv > 1e-8 else 0.0

    return {
        "max_sharpe": {
            "weights": np.round(w_max_sharpe, 6).tolist(),
            "return_tahunan_persen": round(ret_ms * 100.0, 4),
            "volatilitas_tahunan_persen": round(vol_ms * 100.0, 4),
            "sharpe_ratio": round(sh_ms, 4),
        },
        "min_volatility": {
            "weights": np.round(w_min_vol, 6).tolist(),
            "return_tahunan_persen": round(ret_mv * 100.0, 4),
            "volatilitas_tahunan_persen": round(vol_mv * 100.0, 4),
            "sharpe_ratio": round(sh_mv, 4),
        },
        "frontier": frontier_points,
    }


def optimize_portfolio_frontier(
    tickers: Optional[list[str]] = None,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    n_points: int = 25,
) -> dict:
    """Wrapper tingkat tinggi yang memuat data Gold dan menjalankan `efficient_frontier`."""
    selected, mu_vec, cov_mat = load_gold_cov_and_returns(
        tickers=tickers, duckdb_path=duckdb_path, gold_dir=gold_dir
    )
    res = efficient_frontier(cov_mat, mu_vec, n_points=n_points)
    res["tickers"] = selected
    res["max_sharpe"]["weights_map"] = dict(zip(selected, res["max_sharpe"]["weights"]))
    res["min_volatility"]["weights_map"] = dict(zip(selected, res["min_volatility"]["weights"]))
    return res


def run_monte_carlo_simulation(
    kovarians_harian: np.ndarray,
    return_harian_rata2: np.ndarray,
    weights: np.ndarray,
    tickers: Optional[list[str]] = None,
    initial_value: float = 100_000_000.0,
    horizon_days: int = 30,
    n_simulations: int = 1000,
    seed: int = 42,
) -> dict:
    """
    Simulasi Monte Carlo multivariat (Geometric Brownian Motion + Cholesky Decomposition)
    menggunakan murni NumPy tanpa Pandas.
    """
    rng = np.random.default_rng(seed)
    cov_daily = np.asarray(kovarians_harian, dtype=float)
    mu_daily = np.asarray(return_harian_rata2, dtype=float).ravel()
    w_vec = np.asarray(weights, dtype=float).ravel()
    w_vec = w_vec / np.sum(w_vec)
    n = len(w_vec)

    cov_reg = 0.5 * (cov_daily + cov_daily.T) + np.eye(n) * 1e-10
    chol_L = np.linalg.cholesky(cov_reg)
    drift = mu_daily - 0.5 * np.diag(cov_reg)

    z = rng.standard_normal((n_simulations, horizon_days, n))
    correlated_shocks = z @ chol_L.T
    asset_growth = np.exp(drift + correlated_shocks)

    cum_asset_paths = np.cumprod(asset_growth, axis=1)
    portfolio_paths = initial_value * (cum_asset_paths @ w_vec)
    start_col = np.full((n_simulations, 1), initial_value)
    full_paths = np.hstack([start_col, portfolio_paths])

    terminal_values = full_paths[:, -1]
    terminal_returns_pct = ((terminal_values / initial_value) - 1.0) * 100.0

    q05 = float(np.percentile(terminal_returns_pct, 5))
    p05_var_loss = max(0.0, -q05)
    tail = terminal_returns_pct[terminal_returns_pct <= q05]
    p05_cvar_loss = max(p05_var_loss, float(-np.mean(tail))) if len(tail) > 0 else p05_var_loss

    return {
        "tickers": tickers or [f"ASSET_{i}" for i in range(n)],
        "weights": np.round(w_vec, 6).tolist(),
        "initial_value": round(initial_value, 2),
        "horizon_days": horizon_days,
        "n_simulations": n_simulations,
        "expected_terminal_value": round(float(np.mean(terminal_values)), 2),
        "median_terminal_value": round(float(np.median(terminal_values)), 2),
        "var_95_horizon_persen": round(p05_var_loss, 4),
        "cvar_95_horizon_persen": round(p05_cvar_loss, 4),
        "prob_profit_persen": round(float(np.mean(terminal_values > initial_value) * 100.0), 2),
        "percentile_paths": {
            "hari_ke": list(range(0, horizon_days + 1)),
            "p05_pesimis": np.round(np.percentile(full_paths, 5, axis=0), 2).tolist(),
            "p25_bawah": np.round(np.percentile(full_paths, 25, axis=0), 2).tolist(),
            "p50_median": np.round(np.percentile(full_paths, 50, axis=0), 2).tolist(),
            "p75_atas": np.round(np.percentile(full_paths, 75, axis=0), 2).tolist(),
            "p95_optimis": np.round(np.percentile(full_paths, 95, axis=0), 2).tolist(),
        },
    }
