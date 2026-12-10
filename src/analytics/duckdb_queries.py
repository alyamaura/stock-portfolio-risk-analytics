"""
DuckDB Analytical Query Layer untuk Dashboard Streamlit (Developer 2 -> Developer 3).

Menyediakan antarmuka pembacaan cepat berbasis DuckDB atas file Parquet pada lapisan Gold
(`data/gold/*.parquet`) sehingga lapisan UI tidak perlu menulis kueri SQL mentah.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Optional

import duckdb
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.config import GOLD_DIR


def _parquet_glob(table_name: str, gold_dir: Path = GOLD_DIR) -> str:
    """Mengembalikan path glob Parquet yang aman bagi DuckDB di Windows/Linux."""
    table_dir = gold_dir / table_name
    if not table_dir.exists() or not list(table_dir.glob("*.parquet")):
        raise FileNotFoundError(
            f"Tabel Gold '{table_name}' tidak ditemukan atau kosong di {table_dir}. "
            "Jalankan `python -m src.analytics.gold_pipeline` terlebih dahulu."
        )
    return (table_dir / "*.parquet").as_posix()


def get_connection() -> duckdb.DuckDBPyConnection:
    """Membuka koneksi DuckDB in-memory ringan."""
    return duckdb.connect(database=":memory:")


def get_portfolio_summary(
    investor_id: Optional[str] = None,
    risk_profile: Optional[str] = None,
    pulau: Optional[str] = None,
    gold_dir: Path = GOLD_DIR,
) -> pd.DataFrame:
    """Mengambil ringkasan portofolio & skor RC-PTRS per investor dengan filter opsional."""
    path_glob = _parquet_glob("gold_portfolio_summary", gold_dir)
    conditions = []
    params = []

    if investor_id:
        conditions.append("investor_id = ?")
        params.append(investor_id)
    if risk_profile:
        conditions.append("risk_profile = ?")
        params.append(risk_profile)
    if pulau:
        conditions.append("pulau = ?")
        params.append(pulau)

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    query = f"""
        SELECT *
        FROM read_parquet('{path_glob}')
        {where_clause}
        ORDER BY total_nilai_portofolio DESC
    """
    with get_connection() as con:
        return con.execute(query, params).fetchdf()


def get_emiten_metrics(
    sector: Optional[str] = None,
    tickers: Optional[list[str]] = None,
    gold_dir: Path = GOLD_DIR,
) -> pd.DataFrame:
    """Mengambil metrik risiko & kinerja emiten (VaR, CVaR, Sharpe, Beta IHSG)."""
    path_glob = _parquet_glob("gold_emiten_metrics", gold_dir)
    conditions = []
    params = []

    if sector:
        conditions.append("sector = ?")
        params.append(sector)
    if tickers:
        placeholders = ", ".join(["?"] * len(tickers))
        conditions.append(f"ticker IN ({placeholders})")
        params.extend(tickers)

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    query = f"""
        SELECT *
        FROM read_parquet('{path_glob}')
        {where_clause}
        ORDER BY total_nilai_transaksi DESC
    """
    with get_connection() as con:
        return con.execute(query, params).fetchdf()


def get_correlation_matrix(
    tickers: Optional[list[str]] = None,
    as_pivot: bool = False,
    gold_dir: Path = GOLD_DIR,
) -> pd.DataFrame:
    """
    Mengambil matriks korelasi Pearson antar-emiten.
    Jika `as_pivot=True`, mengembalikan matriks simetris N x N siap untuk heatmap.
    """
    path_glob = _parquet_glob("gold_correlation_matrix", gold_dir)
    conditions = []
    params = []

    if tickers:
        placeholders = ", ".join(["?"] * len(tickers))
        conditions.append(f"ticker_a IN ({placeholders}) AND ticker_b IN ({placeholders})")
        params.extend(tickers)
        params.extend(tickers)

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    query = f"""
        SELECT *
        FROM read_parquet('{path_glob}')
        {where_clause}
        ORDER BY ticker_a, ticker_b
    """
    with get_connection() as con:
        df = con.execute(query, params).fetchdf()

    if as_pivot and not df.empty:
        return df.pivot(index="ticker_a", columns="ticker_b", values="korelasi_pearson")
    return df


def get_rollup_wilayah(
    level_agregasi: str = "PULAU",
    pulau: Optional[str] = None,
    provinsi: Optional[str] = None,
    gold_dir: Path = GOLD_DIR,
) -> pd.DataFrame:
    """
    Mengambil agregasi hierarkis wilayah (`NASIONAL`, `PULAU`, `PROVINSI`, `PROVINSI_PROFIL`).
    """
    valid_levels = {"NASIONAL", "PULAU", "PROVINSI", "PROVINSI_PROFIL"}
    level_upper = level_agregasi.upper()
    if level_upper not in valid_levels:
        raise ValueError(f"level_agregasi harus salah satu dari {valid_levels}")

    path_glob = _parquet_glob("gold_rollup_wilayah", gold_dir)
    conditions = ["level_agregasi = ?"]
    params = [level_upper]

    if pulau:
        conditions.append("pulau = ?")
        params.append(pulau)
    if provinsi:
        conditions.append("provinsi = ?")
        params.append(provinsi)

    where_clause = f"WHERE {' AND '.join(conditions)}"
    query = f"""
        SELECT *
        FROM read_parquet('{path_glob}')
        {where_clause}
        ORDER BY total_nilai_transaksi DESC
    """
    with get_connection() as con:
        return con.execute(query, params).fetchdf()


def get_sector_allocation(gold_dir: Path = GOLD_DIR) -> pd.DataFrame:
    """Mengambil distribusi nilai transaksi, porsi %, dan profil risiko per sektor."""
    path_glob = _parquet_glob("gold_sector_allocation", gold_dir)
    query = f"""
        SELECT *
        FROM read_parquet('{path_glob}')
        ORDER BY total_nilai_transaksi DESC
    """
    with get_connection() as con:
        return con.execute(query).fetchdf()


def get_top_risk_portfolios(limit: int = 10, gold_dir: Path = GOLD_DIR) -> pd.DataFrame:
    """Mengambil daftar investor dengan skor risiko RC-PTRS tertinggi."""
    path_glob = _parquet_glob("gold_portfolio_summary", gold_dir)
    query = f"""
        SELECT
            investor_id,
            risk_profile,
            provinsi,
            pulau,
            total_nilai_portofolio,
            var_95_harian,
            cvar_95_harian,
            max_drawdown,
            regime_adjusted_risk_score
        FROM read_parquet('{path_glob}')
        ORDER BY regime_adjusted_risk_score DESC
        LIMIT ?
    """
    with get_connection() as con:
        return con.execute(query, [limit]).fetchdf()


if __name__ == "__main__":
    print("=== Uji Modul DuckDB Queries (Gold Layer) ===")
    print("\n1. Nasional Rollup:")
    print(get_rollup_wilayah("NASIONAL").to_string(index=False))

    print("\n2. Top 5 Investor Berdasarkan Skor RC-PTRS:")
    print(get_top_risk_portfolios(limit=5).to_string(index=False))

    print("\n3. Alokasi Sektor:")
    print(get_sector_allocation().to_string(index=False))