"""
Portfolio Optimizer & What-If Risk Simulator (R2.2 - K8 & K9).

Menyelaraskan parameter bursa proyek:
- TRADING_DAYS_PER_YEAR = 242
- RISK_FREE_RATE_ANNUAL = 0.06
- Membaca input dari tabel Gold (`gold_risiko_saham` dan `gold_kovarians`).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path

import duckdb
import numpy as np
from scipy.optimize import minimize

TRADING_DAYS_PER_YEAR = 242
RISK_FREE_RATE_ANNUAL = 0.06

PROFILE_MAX_WEIGHT: dict[str, float] = {
    "Konservatif": 0.25,
    "Moderat": 0.35,
    "Agresif": 0.50,
}


@dataclass
class OptimizationResult:
    tickers: list[str]
    weights: dict[str, float]
    expected_return_annual: float
    volatility_annual: float
    sharpe_ratio: float
    hhi: float
    effective_n: float
    method: str


def load_optimizer_inputs(
    duckdb_path: str | Path = "dist/gold.duckdb",
    tickers: list[str] | None = None,
) -> tuple[list[str], np.ndarray, np.ndarray]:
    """Memuat expected return tahunan (T=242) dan matriks kovarians tahunan dari DuckDB."""
    con = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        if tickers:
            clean_tickers = sorted(set(t.strip().upper() for t in tickers if t.strip()))
            placeholders = ", ".join(f"'{t}'" for t in clean_tickers)
            df_risk = con.execute(
                f"""
                SELECT kode, return_tahunan / 100.0 AS mu_annual
                FROM gold_risiko_saham
                WHERE kode IN ({placeholders})
                ORDER BY kode
                """
            ).fetchall()
        else:
            df_risk = con.execute(
                """
                SELECT kode, return_tahunan / 100.0 AS mu_annual
                FROM gold_risiko_saham
                ORDER BY kode
                """
            ).fetchall()

        if len(df_risk) < 2:
            raise ValueError("Minimal dibutuhkan 2 emiten valid untuk optimasi portofolio.")

        selected_tickers = [r[0] for r in df_risk]
        mu_vec = np.array([float(r[1]) for r in df_risk], dtype=float)
        idx_map = {code: i for i, code in enumerate(selected_tickers)}
        n = len(selected_tickers)

        placeholders = ", ".join(f"'{t}'" for t in selected_tickers)
        cov_rows = con.execute(
            f"""
            SELECT kode_a, kode_b, kovarians_harian
            FROM gold_kovarians
            WHERE kode_a IN ({placeholders})
              AND kode_b IN ({placeholders})
            """
        ).fetchall()

        cov_daily = np.zeros((n, n), dtype=float)
        for kode_a, kode_b, kov in cov_rows:
            i = idx_map[kode_a]
            j = idx_map[kode_b]
            cov_daily[i, j] = float(kov)
            cov_daily[j, i] = float(kov)

        # Konversi kovarians harian menjadi kovarians tahunan (T = 242 hari bursa)
        cov_annual = cov_daily * TRADING_DAYS_PER_YEAR
        # Regularisasi kecil untuk menjamin matriks semi-definit positif
        cov_annual = cov_annual + np.eye(n) * 1e-8
        return selected_tickers, mu_vec, cov_annual
    finally:
        con.close()


def _portfolio_stats(
    weights: np.ndarray,
    mu_annual: np.ndarray,
    cov_annual: np.ndarray,
    rf: float = RISK_FREE_RATE_ANNUAL,
) -> tuple[float, float, float, float, float]:
    port_ret = float(np.dot(weights, mu_annual))
    port_var = float(weights.T @ cov_annual @ weights)
    port_vol = math.sqrt(max(port_var, 0.0))
    sharpe = (port_ret - rf) / port_vol if port_vol > 1e-12 else 0.0
    hhi = float(np.sum(weights ** 2))
    eff_n = (1.0 / hhi) if hhi > 1e-12 else 0.0
    return port_ret, port_vol, sharpe, hhi, eff_n


def optimize_portfolio(
    tickers: list[str],
    mu_annual: np.ndarray,
    cov_annual: np.ndarray,
    objective: str = "max_sharpe",
    risk_profile: str = "Moderat",
    max_weight: float | None = None,
    rf: float = RISK_FREE_RATE_ANNUAL,
) -> OptimizationResult:
    """
    Menjalankan optimasi Mean-Variance Markowitz dengan batasan long-only dan cap bobot.
    - `objective`: 'max_sharpe' atau 'min_variance'
    """
    n = len(tickers)
    if n < 2:
        raise ValueError("Minimal 2 saham diperlukan untuk optimasi.")

    cap = max_weight if max_weight is not None else PROFILE_MAX_WEIGHT.get(risk_profile, 0.35)
    cap = max(cap, 1.0 / n + 1e-4)
    cap = min(cap, 1.0)

    w0 = np.full(n, 1.0 / n, dtype=float)
    bounds = [(0.0, cap) for _ in range(n)]
    constraints = [{"type": "eq", "fun": lambda w: np.sum(w) - 1.0}]

    if objective == "min_variance":
        def obj_fn(w: np.ndarray) -> float:
            return float(w.T @ cov_annual @ w)
    elif objective == "max_sharpe":
        def obj_fn(w: np.ndarray) -> float:
            ret, vol, _, _, _ = _portfolio_stats(w, mu_annual, cov_annual, rf=rf)
            return -(ret - rf) / vol if vol > 1e-12 else 1e6
    else:
        raise ValueError(f"Objective tidak dikenal: {objective}. Gunakan 'max_sharpe' atau 'min_variance'.")

    res = minimize(
        obj_fn,
        w0,
        method="SLSQP",
        bounds=bounds,
        constraints=constraints,
        options={"maxiter": 500, "ftol": 1e-10},
    )

    w_opt = np.clip(res.x if res.success else w0, 0.0, cap)
    w_sum = float(np.sum(w_opt))
    w_opt = (w_opt / w_sum) if w_sum > 0 else w0

    ret, vol, sharpe, hhi, eff_n = _portfolio_stats(w_opt, mu_annual, cov_annual, rf=rf)
    weight_dict = {
        tickers[i]: round(float(w_opt[i]), 6)
        for i in range(n)
        if w_opt[i] > 1e-5
    }

    return OptimizationResult(
        tickers=tickers,
        weights=weight_dict,
        expected_return_annual=round(ret * 100.0, 4),
        volatility_annual=round(vol * 100.0, 4),
        sharpe_ratio=round(sharpe, 4),
        hhi=round(hhi, 4),
        effective_n=round(eff_n, 2),
        method=objective,
    )


def simulate_custom_weights(
    tickers: list[str],
    raw_weights: dict[str, float],
    mu_annual: np.ndarray,
    cov_annual: np.ndarray,
    rf: float = RISK_FREE_RATE_ANNUAL,
) -> OptimizationResult:
    """[K9] Simulasi what-if untuk bobot kustom pilihan pengguna di Streamlit."""
    n = len(tickers)
    w_arr = np.array([max(0.0, float(raw_weights.get(t, 0.0))) for t in tickers], dtype=float)
    total_w = float(np.sum(w_arr))
    if total_w <= 0:
        w_arr = np.full(n, 1.0 / n, dtype=float)
    else:
        w_arr = w_arr / total_w

    ret, vol, sharpe, hhi, eff_n = _portfolio_stats(w_arr, mu_annual, cov_annual, rf=rf)
    weight_dict = {tickers[i]: round(float(w_arr[i]), 6) for i in range(n)}

    return OptimizationResult(
        tickers=tickers,
        weights=weight_dict,
        expected_return_annual=round(ret * 100.0, 4),
        volatility_annual=round(vol * 100.0, 4),
        sharpe_ratio=round(sharpe, 4),
        hhi=round(hhi, 4),
        effective_n=round(eff_n, 2),
        method="custom_simulation",
    )


def efficient_frontier(
    kovarians: np.ndarray,
    return_rata2: np.ndarray,
    tickers: list[str] | None = None,
    n_points: int = 15,
    rf: float = RISK_FREE_RATE_ANNUAL,
) -> dict[str, object]:
    """
    [R2.2] Menghitung kurva Efficient Frontier (Markowitz Mean-Variance)
    menggunakan SciPy SLSQP tanpa ketergantungan PySpark maupun Pandas.
    """
    cov = np.asarray(kovarians, dtype=float)
    mu = np.asarray(return_rata2, dtype=float)

    if cov.ndim != 2 or cov.shape[0] != cov.shape[1]:
        raise ValueError("Matriks kovarians harus berbentuk persegi 2D (N x N).")
    n = cov.shape[0]
    if n < 2 or mu.ndim != 1 or mu.shape[0] != n:
        raise ValueError("Minimal 2 saham diperlukan dan panjang return_rata2 harus sama dengan dimensi kovarians.")
    if n_points < 2:
        raise ValueError("n_points minimal bernilai 2.")

    asset_names = tickers if (tickers and len(tickers) == n) else [f"ASSET_{i+1}" for i in range(n)]
    min_var_res = optimize_portfolio(asset_names, mu, cov, objective="min_variance", risk_profile="Agresif", max_weight=1.0, rf=rf)
    max_sharpe_res = optimize_portfolio(asset_names, mu, cov, objective="max_sharpe", risk_profile="Agresif", max_weight=1.0, rf=rf)

    r_min = min_var_res.expected_return_annual / 100.0
    r_max = max(float(np.max(mu)), r_min)
    target_returns = np.linspace(r_min, r_max, n_points)

    w0 = np.full(n, 1.0 / n, dtype=float)
    bounds = [(0.0, 1.0) for _ in range(n)]
    frontier_points: list[dict[str, object]] = []

    for target_r in target_returns:
        constraints = [
            {"type": "eq", "fun": lambda w: np.sum(w) - 1.0},
            {"type": "eq", "fun": lambda w, tr=target_r: float(np.dot(w, mu)) - tr},
        ]
        opt = minimize(
            lambda w: float(w.T @ cov @ w),
            w0,
            method="SLSQP",
            bounds=bounds,
            constraints=constraints,
            options={"maxiter": 400, "ftol": 1e-9},
        )
        w_pt = np.clip(opt.x if opt.success else w0, 0.0, 1.0)
        w_sum = float(np.sum(w_pt))
        w_pt = (w_pt / w_sum) if w_sum > 0 else w0
        ret, vol, sharpe, hhi, _ = _portfolio_stats(w_pt, mu, cov, rf=rf)
        frontier_points.append({
            "expected_return_annual": round(ret * 100.0, 4),
            "volatility_annual": round(vol * 100.0, 4),
            "sharpe_ratio": round(sharpe, 4),
            "hhi": round(hhi, 4),
            "weights": [round(float(x), 6) for x in w_pt],
        })

    return {
        "tickers": asset_names,
        "min_variance": {
            "expected_return_annual": min_var_res.expected_return_annual,
            "volatility_annual": min_var_res.volatility_annual,
            "sharpe_ratio": min_var_res.sharpe_ratio,
            "weights": min_var_res.weights,
        },
        "max_sharpe": {
            "expected_return_annual": max_sharpe_res.expected_return_annual,
            "volatility_annual": max_sharpe_res.volatility_annual,
            "sharpe_ratio": max_sharpe_res.sharpe_ratio,
            "weights": max_sharpe_res.weights,
        },
        "frontier": frontier_points,
    }
