"""
Atomic Gold Layer Storage Writer (R2.4).

Menyediakan penyimpanan ganda dari lapisan Gold Parquet (`data/gold/gold_*`):
1. Ekspor atomik ke `dist/gold.duckdb` menggunakan file sementara + `os.replace()`.
2. Sinkronisasi opsional ke PostgreSQL 17 menggunakan `psycopg` ketika variabel
   lingkungan PostgreSQL dikonfigurasi pada `.env`.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Iterable, Optional

import duckdb
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.config import GOLD_DIR

DEFAULT_DUCKDB_PATH = PROJECT_ROOT / "dist" / "gold.duckdb"

ALL_GOLD_TABLES: tuple[str, ...] = (
    "gold_kinerja_saham",
    "gold_risiko_saham",
    "gold_kovarians",
    "gold_emiten_metrics",
    "gold_correlation_matrix",
    "gold_portfolio_summary",
    "gold_rollup_wilayah",
    "gold_sector_allocation",
    "gold_cube_transaksi",
    "gold_ihsg_harian",
    "gold_investor_aktif",
    "gold_aktivitas_order",
    "gold_distribusi_return",
    "gold_intraday_bar",
    "gold_streaming_log",
    "gold_hki_benchmark",
    "gold_data_quality",
    "gold_metadata",
)


def discover_gold_tables(
    gold_dir: Path = GOLD_DIR,
    table_names: Optional[Iterable[str]] = None,
) -> list[str]:
    """Menemukan daftar tabel Gold yang memiliki file Parquet valid pada `gold_dir`."""
    candidates = list(table_names) if table_names is not None else list(ALL_GOLD_TABLES)
    available: list[str] = []
    for name in candidates:
        table_dir = gold_dir / name
        if table_dir.exists() and any(table_dir.glob("*.parquet")):
            available.append(name)
    return available


def write_gold_duckdb_atomic(
    gold_dir: Path = GOLD_DIR,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    table_names: Optional[Iterable[str]] = None,
) -> dict:
    """
    Memuat seluruh tabel Gold Parquet ke berkas DuckDB secara atomik (`os.replace`).

    Proses:
    1. Menulis seluruh tabel ke berkas sementara `.gold.duckdb.tmp`.
    2. Menutup koneksi database secara bersih agar seluruh halaman WAL ter-flush.
    3. Menukar berkas sementara ke `dist/gold.duckdb` via `os.replace()`.
    """
    gold_dir = Path(gold_dir)
    duckdb_path = Path(duckdb_path)
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)

    tables = discover_gold_tables(gold_dir=gold_dir, table_names=table_names)
    if not tables:
        raise FileNotFoundError(
            f"Tidak ada tabel Gold Parquet yang ditemukan di {gold_dir}."
        )

    tmp_path = duckdb_path.parent / f".{duckdb_path.name}.tmp"
    if tmp_path.exists():
        tmp_path.unlink()

    row_counts: dict[str, int] = {}
    con = duckdb.connect(database=str(tmp_path))
    try:
        for table in tables:
            parquet_glob = (gold_dir / table / "*.parquet").as_posix()
            con.execute(
                f"CREATE OR REPLACE TABLE {table} AS "
                f"SELECT * FROM read_parquet('{parquet_glob}')"
            )
            cnt = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            row_counts[table] = int(cnt)
    except Exception:
        con.close()
        if tmp_path.exists():
            tmp_path.unlink()
        raise
    else:
        con.close()

    # Penukaran berkas secara atomik sesuai kontrak R2.4
    os.replace(tmp_path, duckdb_path)

    return {
        "duckdb_path": str(duckdb_path),
        "tables_loaded": len(row_counts),
        "row_counts": row_counts,
        "status": "SUCCESS",
    }


def _resolve_postgres_dsn() -> Optional[str]:
    """Membaca DSN PostgreSQL 17 dari variabel lingkungan / `.env`."""
    load_dotenv(PROJECT_ROOT / ".env", override=False)
    uri = os.getenv("POSTGRES_URI") or os.getenv("DATABASE_URL")
    if uri:
        return uri

    host = os.getenv("PGHOST") or os.getenv("POSTGRES_HOST")
    dbname = os.getenv("PGDATABASE") or os.getenv("POSTGRES_DB")
    user = os.getenv("PGUSER") or os.getenv("POSTGRES_USER")
    password = os.getenv("PGPASSWORD") or os.getenv("POSTGRES_PASSWORD", "")
    port = os.getenv("PGPORT") or os.getenv("POSTGRES_PORT", "5432")

    if host and dbname and user:
        return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"
    return None


def _duckdb_type_to_pg(dtype: str) -> str:
    """Memetakan tipe kolom DuckDB ke tipe data PostgreSQL 17."""
    u = dtype.upper()
    if "BIGINT" in u or "INT64" in u:
        return "BIGINT"
    if "INT" in u:
        return "INTEGER"
    if "DOUBLE" in u or "FLOAT" in u or "DECIMAL" in u:
        return "DOUBLE PRECISION"
    if "BOOL" in u:
        return "BOOLEAN"
    if "TIMESTAMP" in u:
        return "TIMESTAMP"
    if "DATE" in u:
        return "DATE"
    return "TEXT"


def sync_gold_to_postgres(
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    postgres_dsn: Optional[str] = None,
    schema: str = "gold",
    batch_size: int = 5_000,
) -> dict:
    """
    Menyalin tabel dari `dist/gold.duckdb` ke PostgreSQL 17 menggunakan `psycopg`.
    Jika DSN PostgreSQL tidak dikonfigurasi, proses dilewati secara aman.
    """
    dsn = postgres_dsn or _resolve_postgres_dsn()
    if not dsn:
        return {
            "status": "SKIPPED",
            "reason": "Variabel lingkungan PostgreSQL (POSTGRES_URI / PGHOST) belum diatur.",
        }

    import psycopg
    from psycopg import sql

    duck_con = duckdb.connect(database=str(duckdb_path), read_only=True)
    synced: dict[str, int] = {}
    try:
        tables = [
            row[0]
            for row in duck_con.execute("SHOW TABLES").fetchall()
        ]
        with psycopg.connect(dsn) as pg_con:
            with pg_con.cursor() as cur:
                cur.execute(
                    sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                        sql.Identifier(schema)
                    )
                )
                for table in tables:
                    cols_info = duck_con.execute(f"DESCRIBE {table}").fetchall()
                    col_defs = [
                        sql.SQL("{} {}").format(
                            sql.Identifier(col[0]),
                            sql.SQL(_duckdb_type_to_pg(col[1])),
                        )
                        for col in cols_info
                    ]
                    cur.execute(
                        sql.SQL("DROP TABLE IF EXISTS {}.{}").format(
                            sql.Identifier(schema), sql.Identifier(table)
                        )
                    )
                    cur.execute(
                        sql.SQL("CREATE TABLE {}.{} ({})").format(
                            sql.Identifier(schema),
                            sql.Identifier(table),
                            sql.SQL(", ").join(col_defs),
                        )
                    )

                    cursor_duck = duck_con.execute(f"SELECT * FROM {table}")
                    total_inserted = 0
                    copy_stmt = sql.SQL("COPY {}.{} FROM STDIN").format(
                        sql.Identifier(schema), sql.Identifier(table)
                    )
                    with cur.copy(copy_stmt) as copy:
                        while True:
                            rows = cursor_duck.fetchmany(batch_size)
                            if not rows:
                                break
                            for row in rows:
                                copy.write_row(row)
                            total_inserted += len(rows)
                    synced[table] = total_inserted
            pg_con.commit()
    finally:
        duck_con.close()

    return {
        "status": "SUCCESS",
        "schema": schema,
        "tables_synced": len(synced),
        "row_counts": synced,
    }


def export_gold_storage(
    gold_dir: Path = GOLD_DIR,
    duckdb_path: Path = DEFAULT_DUCKDB_PATH,
    sync_postgres: bool = True,
) -> dict:
    """Menjalankan ekspor atomik DuckDB dan sinkronisasi opsional PostgreSQL 17."""
    duck_report = write_gold_duckdb_atomic(gold_dir=gold_dir, duckdb_path=duckdb_path)
    pg_report = (
        sync_gold_to_postgres(duckdb_path=duckdb_path)
        if sync_postgres
        else {"status": "DISABLED"}
    )
    return {
        "duckdb": duck_report,
        "postgres": pg_report,
    }


if __name__ == "__main__":
    result = export_gold_storage()
    print(result)
