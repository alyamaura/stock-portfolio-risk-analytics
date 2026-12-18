"""
DuckDB Analytical Query Layer untuk Dashboard Streamlit (R2.4).

100% bebas Pandas: membaca utama dari `dist/gold.duckdb` (dengan fallback otomatis
ke `data/gold/*.parquet`) dan mengembalikan `list[dict]` atau PyArrow Table (`as_arrow=True`).
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Optional

import duckdb
import pyarrow as pa

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.config import GOLD_DIR

DEFAULT_DUCKDB_PATH = PROJECT_ROOT / "dist" / "gold.duckdb"


def _resolve_table_source(
    table_name: str,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
) -> tuple[duckdb.DuckDBPyConnection, str]:
    """
    Membuka koneksi DuckDB ke `dist/gold.duckdb` (read-only) jika tersedia,
    atau membuka `:memory:` dan mengarahkan sumber ke `data/gold/<table_name>/*.parquet`.
    """
    db_file = Path(duckdb_path)
    if db_file.exists():
        con = duckdb.connect(database=str(db_file), read_only=True)
        existing = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
        if table_name in existing:
            return con, table_name
        con.close()

    table_dir = Path(gold_dir) / table_name
    if not table_dir.exists() or not list(table_dir.glob("*.parquet")):
        raise FileNotFoundError(
            f"Tabel Gold '{table_name}' tidak ditemukan di {db_file} maupun {table_dir}. "
            "Jalankan `python -m src.gold.gold_transformation` terlebih dahulu."
        )
    con = duckdb.connect(database=":memory:")
    parquet_glob = (table_dir / "*.parquet").as_posix()
    return con, f"read_parquet('{parquet_glob}')"


def _execute_query(
    table_name: str,
    sql_template: str,
    params: Optional[list[Any]] = None,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
) -> list[dict[str, Any]] | pa.Table:
    con, source_expr = _resolve_table_source(
        table_name=table_name, duckdb_path=duckdb_path, gold_dir=gold_dir
    )
    query = sql_template.format(source=source_expr)
    try:
        if as_arrow:
            rel = con.sql(query, params=params) if params else con.sql(query)
            if hasattr(rel, 'to_arrow_table'):
                return rel.to_arrow_table()
            if hasattr(rel, 'fetch_arrow_table'):
                return rel.fetch_arrow_table()
            return rel.arrow()
        cursor = con.execute(query, params or [])
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]
    finally:
        con.close()


def get_portfolio_summary(
    investor_id: Optional[str] = None,
    risk_profile: Optional[str] = None,
    pulau: Optional[str] = None,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
):
    """Mengambil ringkasan portofolio & skor RC-PTRS per investor."""
    conditions: list[str] = []
    params: list[Any] = []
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
    sql = f"""
        SELECT *
        FROM {{source}}
        {where_clause}
        ORDER BY total_nilai_portofolio DESC
    """
    return _execute_query(
        "gold_portfolio_summary", sql, params, duckdb_path, gold_dir, as_arrow
    )


def get_emiten_metrics(
    sector: Optional[str] = None,
    tickers: Optional[list[str]] = None,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
):
    """Mengambil metrik risiko & kinerja emiten (VaR, CVaR, Sharpe, Beta IHSG)."""
    conditions: list[str] = []
    params: list[Any] = []
    if sector:
        conditions.append("sector = ?")
        params.append(sector)
    if tickers:
        placeholders = ", ".join(["?"] * len(tickers))
        conditions.append(f"ticker IN ({placeholders})")
        params.extend(tickers)

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    sql = f"""
        SELECT *
        FROM {{source}}
        {where_clause}
        ORDER BY total_nilai_transaksi DESC
    """
    return _execute_query(
        "gold_emiten_metrics", sql, params, duckdb_path, gold_dir, as_arrow
    )


def get_correlation_matrix(
    tickers: Optional[list[str]] = None,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
):
    """Mengambil matriks korelasi Pearson & kovarians harian antar-emiten."""
    conditions: list[str] = []
    params: list[Any] = []
    if tickers:
        placeholders = ", ".join(["?"] * len(tickers))
        conditions.append(f"ticker_a IN ({placeholders}) AND ticker_b IN ({placeholders})")
        params.extend(tickers)
        params.extend(tickers)

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    sql = f"""
        SELECT *
        FROM {{source}}
        {where_clause}
        ORDER BY ticker_a, ticker_b
    """
    return _execute_query(
        "gold_correlation_matrix", sql, params, duckdb_path, gold_dir, as_arrow
    )


def get_rollup_wilayah(
    level_agregasi: str = "PULAU",
    pulau: Optional[str] = None,
    provinsi: Optional[str] = None,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
):
    """Mengambil agregasi hierarkis wilayah (`NASIONAL`, `PULAU`, `PROVINSI`, `PROVINSI_PROFIL`)."""
    valid_levels = {"NASIONAL", "PULAU", "PROVINSI", "PROVINSI_PROFIL"}
    level_upper = level_agregasi.upper()
    if level_upper not in valid_levels:
        raise ValueError(f"level_agregasi harus salah satu dari {valid_levels}")

    conditions = ["level_agregasi = ?"]
    params: list[Any] = [level_upper]
    if pulau:
        conditions.append("pulau = ?")
        params.append(pulau)
    if provinsi:
        conditions.append("provinsi = ?")
        params.append(provinsi)

    where_clause = f"WHERE {' AND '.join(conditions)}"
    sql = f"""
        SELECT *
        FROM {{source}}
        {where_clause}
        ORDER BY total_nilai_transaksi DESC
    """
    return _execute_query(
        "gold_rollup_wilayah", sql, params, duckdb_path, gold_dir, as_arrow
    )


def get_sector_allocation(
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
):
    """Mengambil distribusi nilai transaksi, porsi %, dan profil risiko per sektor."""
    sql = """
        SELECT *
        FROM {source}
        ORDER BY total_nilai_transaksi DESC
    """
    return _execute_query(
        "gold_sector_allocation", sql, None, duckdb_path, gold_dir, as_arrow
    )


def get_cube_transaksi(
    sector: Optional[str] = None,
    risk_profile: Optional[str] = None,
    pulau: Optional[str] = None,
    tahun_bulan: Optional[str] = None,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
):
    """Mengambil irisan OLAP multi-dimensi dari `gold_cube_transaksi`."""
    conditions: list[str] = []
    params: list[Any] = []
    if sector is not None:
        conditions.append("sector = ?")
        params.append(sector)
    if risk_profile is not None:
        conditions.append("risk_profile = ?")
        params.append(risk_profile)
    if pulau is not None:
        conditions.append("pulau = ?")
        params.append(pulau)
    if tahun_bulan is not None:
        conditions.append("tahun_bulan = ?")
        params.append(tahun_bulan)

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    sql = f"""
        SELECT *
        FROM {{source}}
        {where_clause}
        ORDER BY total_nilai_transaksi DESC
    """
    return _execute_query(
        "gold_cube_transaksi", sql, params, duckdb_path, gold_dir, as_arrow
    )


def get_hki_benchmark(
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
):
    """Mengambil hasil evaluasi empiris metode orisinal RC-PTRS vs baseline VaR 95%."""
    sql = """
        SELECT *
        FROM {source}
        ORDER BY risk_profile
    """
    return _execute_query(
        "gold_hki_benchmark", sql, None, duckdb_path, gold_dir, as_arrow
    )


def get_gold_metadata(
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
):
    """Mengambil metadata audit jumlah baris dan skema seluruh tabel Gold."""
    sql = """
        SELECT *
        FROM {source}
        ORDER BY table_name
    """
    return _execute_query(
        "gold_metadata", sql, None, duckdb_path, gold_dir, as_arrow
    )


def get_top_risk_portfolios(
    limit: int = 10,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    gold_dir: Path = GOLD_DIR,
    as_arrow: bool = False,
):
    """Mengambil daftar investor dengan skor risiko RC-PTRS tertinggi."""
    sql = """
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
        FROM {source}
        ORDER BY regime_adjusted_risk_score DESC
        LIMIT ?
    """
    return _execute_query(
        "gold_portfolio_summary", sql, [limit], duckdb_path, gold_dir, as_arrow
    )
