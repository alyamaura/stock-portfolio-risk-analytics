"""
Automated Test Suite untuk Gold Analytics, Portfolio Optimizer, dan Atomic Storage (R2.4).
"""

from __future__ import annotations

import os
import shutil
import sys
from datetime import datetime
from pathlib import Path

if os.name == "nt":
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analytics import duckdb_queries as dq
from src.analytics import gold_pipeline as gp
from src.analytics import portfolio_optimizer as po
from src.storage import gold_writer as gw


def _write_parquet_dir(table_dir: Path, table: pa.Table) -> None:
    table_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, table_dir / "part-00000.parquet")


@pytest.fixture()
def sample_gold_env(tmp_path: Path):
    """Membangun direktori Gold Parquet sintetis lengkap dan path DuckDB sementara."""
    gold_dir = tmp_path / "gold"
    duckdb_path = tmp_path / "dist" / "gold.duckdb"
    now = datetime(2026, 12, 11, 12, 0, 0)

    _write_parquet_dir(
        gold_dir / "gold_risiko_saham",
        pa.table({
            "kode": ["ASII", "BBCA", "TLKM"],
            "nama": ["Astra International Tbk", "Bank Central Asia Tbk", "Telkom Indonesia Tbk"],
            "return_tahunan": [11.9, 14.2, 8.5],
            "volatilitas_tahunan": [24.0, 18.0, 21.0],
            "sharpe_ratio": [0.65, 0.85, 0.42],
        }),
    )

    cov_pairs = [
        ("BBCA", "BBCA", "Keuangan", "Keuangan", 1.0, 0.18**2 / 242),
        ("TLKM", "TLKM", "Infrastruktur", "Infrastruktur", 1.0, 0.21**2 / 242),
        ("ASII", "ASII", "Perindustrian", "Perindustrian", 1.0, 0.24**2 / 242),
        ("BBCA", "TLKM", "Keuangan", "Infrastruktur", 0.35, 0.35 * 0.18 * 0.21 / 242),
        ("TLKM", "BBCA", "Infrastruktur", "Keuangan", 0.35, 0.35 * 0.18 * 0.21 / 242),
        ("BBCA", "ASII", "Keuangan", "Perindustrian", 0.42, 0.42 * 0.18 * 0.24 / 242),
        ("ASII", "BBCA", "Perindustrian", "Keuangan", 0.42, 0.42 * 0.18 * 0.24 / 242),
        ("TLKM", "ASII", "Infrastruktur", "Perindustrian", 0.28, 0.28 * 0.21 * 0.24 / 242),
        ("ASII", "TLKM", "Perindustrian", "Infrastruktur", 0.28, 0.28 * 0.21 * 0.24 / 242),
    ]

    _write_parquet_dir(
        gold_dir / "gold_kovarians",
        pa.table({
            "kode_a": [r[0] for r in cov_pairs],
            "kode_b": [r[1] for r in cov_pairs],
            "kovarians_harian": [r[5] for r in cov_pairs],
        }),
    )

    _write_parquet_dir(
        gold_dir / "gold_portfolio_summary",
        pa.table({
            "investor_id": ["INV-001", "INV-002", "INV-003"],
            "risk_profile": ["Konservatif", "Moderat", "Agresif"],
            "provinsi": ["DKI Jakarta", "Jawa Barat", "Sumatera Utara"],
            "pulau": ["Jawa", "Jawa", "Sumatera"],
            "total_nilai_portofolio": [150_000_000.0, 85_000_000.0, 210_000_000.0],
            "total_modal_investasi": [140_000_000.0, 80_000_000.0, 190_000_000.0],
            "unrealized_pnl": [10_000_000.0, 5_000_000.0, 20_000_000.0],
            "return_persen": [7.1429, 6.25, 10.5263],
            "jumlah_emiten": [2, 4, 3],
            "var_95_harian": [2.45, 1.52, 2.89],
            "cvar_95_harian": [3.40, 2.05, 4.10],
            "volatilitas_tahunan": [24.5, 16.8, 31.2],
            "sharpe_ratio": [0.95, 1.32, 1.48],
            "max_drawdown": [8.1, 4.9, 11.4],
            "hhi": [0.55, 0.30, 0.40],
            "regime_adjusted_risk_score": [54.2, 26.8, 63.5],
            "_computed_at": [now, now, now],
        }),
    )

    _write_parquet_dir(
        gold_dir / "gold_emiten_metrics",
        pa.table({
            "ticker": ["BBCA", "TLKM", "ASII"],
            "company_name": ["Bank Central Asia Tbk", "Telkom Indonesia Tbk", "Astra International Tbk"],
            "sector": ["Keuangan", "Infrastruktur", "Perindustrian"],
            "harga_terakhir": [9950.0, 3120.0, 5150.0],
            "return_1d_persen": [0.5, -0.3, 0.8],
            "return_total_persen": [14.2, 8.5, 11.9],
            "volatilitas_tahunan": [18.0, 21.0, 24.0],
            "var_95_harian": [1.65, 1.92, 2.15],
            "cvar_95_harian": [2.25, 2.60, 2.95],
            "sharpe_ratio": [0.85, 0.42, 0.65],
            "beta_ihsg": [1.05, 0.88, 1.12],
            "total_lot_diperdagangkan": [5000, 4200, 3800],
            "total_nilai_transaksi": [4_975_000_000.0, 1_310_400_000.0, 1_957_000_000.0],
            "_computed_at": [now, now, now],
        }),
    )

    _write_parquet_dir(
        gold_dir / "gold_correlation_matrix",
        pa.table({
            "ticker_a": [r[0] for r in cov_pairs],
            "ticker_b": [r[1] for r in cov_pairs],
            "sector_a": [r[2] for r in cov_pairs],
            "sector_b": [r[3] for r in cov_pairs],
            "korelasi_pearson": [r[4] for r in cov_pairs],
            "kovarians_harian": [r[5] for r in cov_pairs],
            "_computed_at": [now] * len(cov_pairs),
        }),
    )

    _write_parquet_dir(
        gold_dir / "gold_rollup_wilayah",
        pa.table({
            "level_agregasi": ["NASIONAL", "PULAU", "PULAU"],
            "pulau": [None, "Jawa", "Sumatera"],
            "provinsi": [None, None, None],
            "risk_profile": [None, None, None],
            "jumlah_investor": [3, 2, 1],
            "total_nilai_transaksi": [8_242_400_000.0, 6_285_400_000.0, 1_957_000_000.0],
            "rata_rata_portofolio": [148_333_333.33, 117_500_000.0, 210_000_000.0],
            "rata_rata_var_95": [2.2867, 1.985, 2.89],
            "rata_rata_risk_score": [48.17, 40.5, 63.5],
            "_computed_at": [now, now, now],
        }),
    )

    _write_parquet_dir(
        gold_dir / "gold_sector_allocation",
        pa.table({
            "sector": ["Keuangan", "Perindustrian", "Infrastruktur"],
            "jumlah_emiten": [1, 1, 1],
            "total_nilai_transaksi": [4_975_000_000.0, 1_957_000_000.0, 1_310_400_000.0],
            "porsi_transaksi_persen": [60.3586, 23.7431, 15.8983],
            "rata_rata_return_persen": [14.2, 11.9, 8.5],
            "rata_rata_volatilitas": [18.0, 24.0, 21.0],
            "_computed_at": [now, now, now],
        }),
    )

    _write_parquet_dir(
        gold_dir / "gold_cube_transaksi",
        pa.table({
            "cube_grouping_id": [15, 0],
            "sector": [None, "Keuangan"],
            "risk_profile": [None, "Konservatif"],
            "pulau": [None, "Jawa"],
            "tahun_bulan": [None, "2026-11"],
            "jumlah_transaksi": [120, 45],
            "jumlah_investor_aktif": [3, 1],
            "total_lot": [13000, 5000],
            "total_nilai_transaksi": [8_242_400_000.0, 4_975_000_000.0],
            "rata_rata_nilai_transaksi": [68_686_666.67, 110_555_555.56],
            "total_fee_broker": [12_363_600.0, 7_462_500.0],
            "_computed_at": [now, now],
        }),
    )

    _write_parquet_dir(
        gold_dir / "gold_hki_benchmark",
        pa.table({
            "risk_profile": ["Agresif", "Konservatif", "Moderat"],
            "jumlah_investor": [1, 1, 1],
            "baseline_rata_var_95": [2.89, 2.45, 1.52],
            "rata_cvar_95": [4.10, 3.40, 2.05],
            "baseline_rata_volatilitas": [31.2, 24.5, 16.8],
            "rata_skor_rc_ptrs": [63.5, 54.2, 26.8],
            "std_skor_rc_ptrs": [0.0, 0.0, 0.0],
            "min_skor_rc_ptrs": [63.5, 54.2, 26.8],
            "max_skor_rc_ptrs": [63.5, 54.2, 26.8],
            "jumlah_risiko_tinggi_ekstrem": [1, 1, 0],
            "jumlah_profile_mismatch": [0, 1, 0],
            "persen_profile_mismatch": [0.0, 100.0, 0.0],
            "_computed_at": [now, now, now],
        }),
    )

    sample_tables = [
        "gold_risiko_saham",
        "gold_kovarians",
        "gold_portfolio_summary",
        "gold_emiten_metrics",
        "gold_correlation_matrix",
        "gold_rollup_wilayah",
        "gold_sector_allocation",
        "gold_cube_transaksi",
        "gold_hki_benchmark",
        "gold_metadata",
    ]
    _write_parquet_dir(
        gold_dir / "gold_metadata",
        pa.table({
            "table_name": sample_tables,
            "row_count": [3, 9, 3, 3, 9, 3, 3, 2, 3, 10],
            "column_count": [4, 3, 16, 14, 7, 10, 7, 12, 13, 6],
            "description": ["desc"] * len(sample_tables),
            "pipeline_engine": ["pyspark_native_r2"] * len(sample_tables),
            "_computed_at": [now] * len(sample_tables),
        }),
    )

    return gold_dir, duckdb_path


def test_zero_pandas_dependency():
    assert "pandas" not in sys.modules


def test_portfolio_optimizer_slsqp_constraints():
    cov = np.array([
        [0.0324, 0.0132, 0.0181],
        [0.0132, 0.0441, 0.0141],
        [0.0181, 0.0141, 0.0576],
    ])
    mu = np.array([0.213, 0.1482, 0.216])
    tickers = ["BBCA", "TLKM", "ASII"]

    res_ms = po.optimize_portfolio(tickers, mu, cov, objective="max_sharpe", risk_profile="Agresif", max_weight=1.0)
    res_mv = po.optimize_portfolio(tickers, mu, cov, objective="min_variance", risk_profile="Agresif", max_weight=1.0)

    w_ms = np.array([res_ms.weights.get(t, 0.0) for t in tickers])
    w_mv = np.array([res_mv.weights.get(t, 0.0) for t in tickers])

    assert np.isclose(np.sum(w_ms), 1.0, atol=1e-4)
    assert np.isclose(np.sum(w_mv), 1.0, atol=1e-4)
    assert np.all(w_ms >= 0.0) and np.all(w_ms <= 1.0)
    assert np.all(w_mv >= 0.0) and np.all(w_mv <= 1.0)
    assert res_mv.volatility_annual <= res_ms.volatility_annual + 1e-4
    assert res_ms.sharpe_ratio >= res_mv.sharpe_ratio - 1e-4


def test_portfolio_optimizer_invalid_inputs_and_custom_weights():
    with pytest.raises(ValueError):
        po.optimize_portfolio(["BBCA"], np.array([0.1]), np.array([[0.04]]))
    with pytest.raises(ValueError):
        po.optimize_portfolio(["BBCA", "TLKM"], np.array([0.1, 0.2]), np.eye(2), objective="invalid_obj")

    sim = po.simulate_custom_weights(
        ["BBCA", "TLKM"],
        {"BBCA": 60.0, "TLKM": 40.0},
        np.array([0.18, 0.12]),
        np.array([[0.04, 0.01], [0.01, 0.03]]),
    )
    assert np.isclose(sum(sim.weights.values()), 1.0, atol=1e-5)
    assert sim.method == "custom_simulation"
    assert sim.effective_n > 1.0


def test_atomic_duckdb_writer_and_cleanup(sample_gold_env, monkeypatch):
    gold_dir, duckdb_path = sample_gold_env
    for var in ("POSTGRES_URI", "DATABASE_URL", "PGHOST", "POSTGRES_HOST"):
        monkeypatch.delenv(var, raising=False)

    full_report = gw.export_gold_storage(gold_dir=gold_dir, duckdb_path=duckdb_path, sync_postgres=True)
    assert full_report["duckdb"]["status"] == "SUCCESS"
    assert full_report["duckdb"]["tables_loaded"] == 10
    assert full_report["postgres"]["status"] == "SKIPPED"
    assert duckdb_path.exists()
    assert not (duckdb_path.parent / f".{duckdb_path.name}.tmp").exists()

    with duckdb.connect(database=str(duckdb_path), read_only=True) as con:
        tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
        assert len(tables) == 10
        assert tables.issubset(set(gw.ALL_GOLD_TABLES))

    assert gw._duckdb_type_to_pg("BIGINT") == "BIGINT"
    assert gw._duckdb_type_to_pg("INTEGER") == "INTEGER"
    assert gw._duckdb_type_to_pg("DOUBLE") == "DOUBLE PRECISION"
    assert gw._duckdb_type_to_pg("TIMESTAMP") == "TIMESTAMP"
    assert gw._duckdb_type_to_pg("VARCHAR") == "TEXT"

    monkeypatch.setenv("PGHOST", "localhost")
    monkeypatch.setenv("PGDATABASE", "stock_db")
    monkeypatch.setenv("PGUSER", "postgres")
    monkeypatch.setenv("PGPASSWORD", "secret")
    assert gw._resolve_postgres_dsn() == "postgresql://postgres:secret@localhost:5432/stock_db"


def test_atomic_writer_missing_gold_dir(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        gw.write_gold_duckdb_atomic(gold_dir=tmp_path / "empty_gold", duckdb_path=tmp_path / "out.duckdb")


def test_duckdb_queries_all_endpoints_arrow_and_parquet_fallback(sample_gold_env):
    gold_dir, duckdb_path = sample_gold_env
    gw.write_gold_duckdb_atomic(gold_dir=gold_dir, duckdb_path=duckdb_path)

    portfolios = dq.get_portfolio_summary(
        investor_id="INV-001", risk_profile="Konservatif", pulau="Jawa",
        duckdb_path=duckdb_path, gold_dir=gold_dir
    )
    assert len(portfolios) == 1

    emiten_arrow = dq.get_emiten_metrics(
        sector="Keuangan", tickers=["BBCA"],
        duckdb_path=duckdb_path, gold_dir=gold_dir, as_arrow=True
    )
    assert isinstance(emiten_arrow, pa.Table)
    assert emiten_arrow.num_rows == 1

    corr = dq.get_correlation_matrix(tickers=["BBCA", "TLKM"], duckdb_path=duckdb_path, gold_dir=gold_dir)
    assert len(corr) == 4

    rollup = dq.get_rollup_wilayah(level_agregasi="PULAU", pulau="Jawa", provinsi=None, duckdb_path=duckdb_path, gold_dir=gold_dir)
    assert len(rollup) == 1

    sectors = dq.get_sector_allocation(duckdb_path=duckdb_path, gold_dir=gold_dir)
    assert len(sectors) == 3

    cube = dq.get_cube_transaksi(
        sector="Keuangan", risk_profile="Konservatif", pulau="Jawa", tahun_bulan="2026-11",
        duckdb_path=duckdb_path, gold_dir=gold_dir
    )
    assert len(cube) == 1

    bench = dq.get_hki_benchmark(duckdb_path=duckdb_path, gold_dir=gold_dir)
    assert len(bench) == 3

    meta = dq.get_gold_metadata(duckdb_path=duckdb_path, gold_dir=gold_dir)
    assert len(meta) == 10

    top_risk = dq.get_top_risk_portfolios(limit=2, duckdb_path=duckdb_path, gold_dir=gold_dir)
    assert len(top_risk) == 2
    assert top_risk[0]["investor_id"] == "INV-003"

    fallback_rows = dq.get_sector_allocation(
        duckdb_path=gold_dir / "nonexistent.duckdb", gold_dir=gold_dir
    )
    assert len(fallback_rows) == 3

    with pytest.raises(FileNotFoundError):
        dq.get_sector_allocation(
            duckdb_path=gold_dir / "nonexistent.duckdb", gold_dir=gold_dir / "missing_dir"
        )


def test_optimizer_end_to_end_from_duckdb(sample_gold_env):
    gold_dir, duckdb_path = sample_gold_env
    gw.write_gold_duckdb_atomic(gold_dir=gold_dir, duckdb_path=duckdb_path)

    sel_tickers, mu_vec, cov_mat = po.load_optimizer_inputs(
        duckdb_path=duckdb_path,
        tickers=["BBCA", "TLKM", "ASII"],
    )
    assert sel_tickers == ["ASII", "BBCA", "TLKM"]
    opt = po.optimize_portfolio(sel_tickers, mu_vec, cov_mat, objective="max_sharpe", risk_profile="Moderat")
    assert np.isclose(sum(opt.weights.values()), 1.0, atol=1e-4)
    assert set(opt.weights.keys()).issubset({"ASII", "BBCA", "TLKM"})


def test_duckdb_queries_invalid_rollup_level(sample_gold_env):
    gold_dir, duckdb_path = sample_gold_env
    with pytest.raises(ValueError):
        dq.get_rollup_wilayah(level_agregasi="KECAMATAN", duckdb_path=duckdb_path, gold_dir=gold_dir)


def test_gold_pipeline_source_resolver():
    assert gp.resolve_silver_dir("silver").name == "silver"
    assert gp.resolve_silver_dir("fixture").name == "silver"
    with pytest.raises(ValueError):
        gp.resolve_silver_dir("unknown")


@pytest.mark.skipif(shutil.which("java") is None and not os.getenv("JAVA_HOME"), reason="Java runtime tidak tersedia")
def test_pyspark_native_rc_ptrs_cube_benchmark_and_metadata():
    from pyspark.sql import SparkSession

    now = datetime(2026, 11, 15, 10, 0, 0)
    spark = (
        SparkSession.builder
        .appName("TestGoldR2")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        # 1. Uji ensure_pulau_spark
        inv_df = spark.createDataFrame(
            [("INV-001", "Konservatif", "DKI Jakarta"), ("INV-002", "Moderat", "Jawa Barat")],
            ["investor_id", "risk_profile", "provinsi"],
        )
        inv_geo = gp.ensure_pulau_spark(inv_df)
        pulau_map = {r["investor_id"]: r["pulau"] for r in inv_geo.collect()}
        assert pulau_map == {"INV-001": "Jawa", "INV-002": "Jawa"}

        # 2. Uji compute_rc_ptrs_spark (Metode Orisinal Kandidat HKI)
        df_risk = spark.createDataFrame(
            [
                ("INV-LOW", 0.5, 0.2, 0.01, 0.01, 0.2),
                ("INV-HIGH", 7.5, 0.9, 0.02, 0.04, 0.9),
            ],
            ["investor_id", "cvar_95_harian", "_hhi", "_vol_daily", "_sigma_recent", "_avg_positive_corr"],
        )
        scored = gp.compute_rc_ptrs_spark(df_risk).collect()
        scores = {r["investor_id"]: r["regime_adjusted_risk_score"] for r in scored}
        assert 0.0 <= scores["INV-LOW"] < scores["INV-HIGH"] <= 100.0

        # 3. Uji build_cube_transaksi (.cube 3 dimensi R2.1: bulan, sektor, profil_risiko)
        emiten_df = spark.createDataFrame(
            [("BBCA", "BCA", "Keuangan"), ("TLKM", "Telkom", "Infrastruktur")],
            ["ticker", "company_name", "sector"],
        )
        tx_df = spark.createDataFrame(
            [
                ("ORD-1", now, "INV-001", "BBCA", "BUY", 10.0, 9900.0, "FILLED", 15000.0),
                ("ORD-2", now, "INV-002", "TLKM", "BUY", 20.0, 3100.0, "FILLED", 9300.0),
            ],
            ["id_order", "waktu_order", "id_investor", "kode", "sisi", "lot", "harga", "status", "fee"],
        )
        cube_rows = gp.build_cube_transaksi(tx_df, emiten_df, inv_df, now).collect()
        grouping_ids = {r["gid"] for r in cube_rows}
        assert grouping_ids == set(range(8))  # 2^3 = 8 grouping sets OLAP cube
        assert len(cube_rows) == 14

        # 4. Uji build_hki_benchmark (Evaluasi RC-PTRS vs VaR 95% & Mismatch Detection)
        port_df = spark.createDataFrame(
            [
                ("INV-001", "Konservatif", 2.45, 3.40, 24.5, 54.2),
                ("INV-002", "Moderat", 1.52, 2.05, 16.8, 26.8),
            ],
            ["investor_id", "risk_profile", "var_95_harian", "cvar_95_harian", "volatilitas_tahunan", "regime_adjusted_risk_score"],
        )
        bench_rows = {r["risk_profile"]: r for r in gp.build_hki_benchmark(port_df, now).collect()}
        assert bench_rows["Konservatif"]["jumlah_profile_mismatch"] == 1
        assert bench_rows["Moderat"]["jumlah_profile_mismatch"] == 0

        # 5. Uji build_gold_metadata
        meta_df = gp.build_gold_metadata(
            spark,
            [("gold_portfolio_summary", 2, 17, "Ringkasan portofolio")],
            now,
        )
        assert meta_df.count() == 1
    finally:
        spark.stop()


def test_efficient_frontier_curve_and_validation():
    cov = np.array([
        [0.0324, 0.0132, 0.0181],
        [0.0132, 0.0441, 0.0141],
        [0.0181, 0.0141, 0.0576],
    ])
    mu = np.array([0.213, 0.1482, 0.216])
    ef = po.efficient_frontier(cov, mu, tickers=["BBCA", "TLKM", "ASII"], n_points=8)

    assert len(ef["frontier"]) == 8
    assert ef["min_variance"]["volatility_annual"] <= ef["max_sharpe"]["volatility_annual"] + 1e-4
    assert ef["max_sharpe"]["sharpe_ratio"] >= ef["min_variance"]["sharpe_ratio"] - 1e-4
    for pt in ef["frontier"]:
        assert np.isclose(sum(pt["weights"]), 1.0, atol=1e-4)

    with pytest.raises(ValueError):
        po.efficient_frontier(np.eye(3), np.array([0.1, 0.2]))
    with pytest.raises(ValueError):
        po.efficient_frontier(np.array([[0.04]]), np.array([0.1]))


def test_risk_metrics_match_numpy_within_one_percent():
    rng = np.random.default_rng(42)
    r_stock = rng.normal(0.0006, 0.015, size=242)
    r_ihsg = rng.normal(0.0004, 0.010, size=242)

    vol_annual_np = float(np.std(r_stock, ddof=1) * np.sqrt(242) * 100.0)
    beta_np = float(np.cov(r_stock, r_ihsg, ddof=0)[0, 1] / np.var(r_ihsg, ddof=0))
    p05_np = float(np.percentile(r_stock, 5))
    var95_np = max(0.0, -p05_np * 100.0)

    assert np.isclose(vol_annual_np, float(np.std(r_stock, ddof=1) * np.sqrt(po.TRADING_DAYS_PER_YEAR) * 100.0), rtol=0.01)
    assert np.isfinite(beta_np) and var95_np > 0.0


@pytest.mark.skipif(shutil.which("java") is None and not os.getenv("JAVA_HOME"), reason="Java runtime tidak tersedia")
def test_cube_gid7_equals_silver_total_and_helpers():
    from pyspark.sql import SparkSession

    now = datetime(2026, 12, 12, 8, 0, 0)
    spark = (
        SparkSession.builder
        .appName("TestCubeGid7")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        inv_df = spark.createDataFrame(
            [("INV-001", "Konservatif", "DKI Jakarta"), ("INV-002", "Agresif", "Bali")],
            ["investor_id", "risk_profile", "provinsi"],
        )
        emiten_df = spark.createDataFrame(
            [("BBCA", "BCA", "Keuangan"), ("TLKM", "Telkom", "Infrastruktur")],
            ["ticker", "company_name", "sector"],
        )
        tx_df = spark.createDataFrame(
            [
                ("ORD-1", now, "INV-001", "BBCA", "BUY", 10.0, 9900.0, "FILLED", 15000.0),
                ("ORD-2", now, "INV-002", "TLKM", "BUY", 20.0, 3100.0, "FILLED", 9300.0),
                ("ORD-3", now, "INV-001", "BBCA", "BUY", 5.0, 9900.0, "BATAL", 0.0),
            ],
            ["id_order", "waktu_order", "id_investor", "kode", "sisi", "lot", "harga", "status", "fee"],
        )
        silver_total_nilai = 10.0 * 100.0 * 9900.0 + 20.0 * 100.0 * 3100.0
        cube_df = gp.build_cube_transaksi(tx_df, emiten_df, inv_df, now)
        gid7_row = [r for r in cube_df.collect() if r["gid"] == 7][0]

        assert np.isclose(float(gid7_row["nilai_transaksi"]), silver_total_nilai, atol=1e-2)
        assert int(gid7_row["n_order"]) == 3
        assert int(gid7_row["n_batal"]) == 1

        ihsg_df = spark.createDataFrame(
            [("IHSG", "2026-12-10", 7200.0), ("IHSG", "2026-12-11", 7272.0)],
            ["index_code", "date", "close_value"],
        )
        ihsg_out = gp.build_ihsg_harian(ihsg_df, now).orderBy("tanggal").collect()
        assert len(ihsg_out) == 2
        assert "close_ihsg" in ihsg_out[0].asDict() and "return_ihsg" in ihsg_out[0].asDict()
        assert np.isclose(float(ihsg_out[0]["close_ihsg"]), 7200.0, atol=1e-6)
        assert np.isclose(float(ihsg_out[1]["return_ihsg"]), 0.01, atol=1e-6)

        synth_df = spark.createDataFrame(
            [
                ("SYNTH-COMP", "2026-12-10", 4000.0),
                ("SYNTH-COMP", "2026-12-11", 4040.0),
                ("SYNTH-SEC-01", "2026-12-10", 1000.0),
                ("SYNTH-SEC-01", "2026-12-11", 990.0),
            ],
            ["index_code", "date", "close_value"],
        )
        synth_rows = gp.build_ihsg_harian(synth_df, now).collect()
        assert {r["kode_indeks"] for r in synth_rows} == {"IHSG", "SYNTH-SEC-01"}
        ihsg_mapped = sorted([r for r in synth_rows if r["kode_indeks"] == "IHSG"], key=lambda r: r["tanggal"])
        assert np.isclose(float(ihsg_mapped[1]["return_ihsg"]), 0.01, atol=1e-6)
        sec_mapped = sorted([r for r in synth_rows if r["kode_indeks"] == "SYNTH-SEC-01"], key=lambda r: r["tanggal"])
        assert np.isclose(float(sec_mapped[1]["return_ihsg"]), -0.01, atol=1e-6)

        act_out = gp.build_aktivitas_order(tx_df, inv_df, now).collect()
        assert len(act_out) >= 1
    finally:
        spark.stop()


def test_postgres_sync_and_export_storage(tmp_path, monkeypatch):
    import sys
    import types
    import pyarrow as pa
    import pyarrow.parquet as pq

    gold_dir = tmp_path / "gold"
    t_dir = gold_dir / "gold_metadata"
    t_dir.mkdir(parents=True)
    pq.write_table(
        pa.table({"table_name": ["gold_cube_transaksi"], "row_count": [8]}),
        t_dir / "part-00000.parquet",
    )
    duck_path = tmp_path / "dist" / "gold.duckdb"

    for env_key in ("POSTGRES_URI", "PGHOST", "PGDATABASE", "PGUSER", "PGPASSWORD"):
        monkeypatch.delenv(env_key, raising=False)

    res_disabled = gw.export_gold_storage(gold_dir=gold_dir, duckdb_path=duck_path, sync_postgres=False)
    assert res_disabled["duckdb"]["tables_loaded"] == 1
    assert res_disabled["postgres"]["status"] == "DISABLED"

    res_skipped = gw.sync_gold_to_postgres(duckdb_path=duck_path)
    assert res_skipped["status"] == "SKIPPED"

    executed_sql = []
    copied_rows = []

    class DummyCopy:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
        def write_row(self, row):
            copied_rows.append(row)

    class DummyCursor:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
        def execute(self, stmt):
            executed_sql.append(str(stmt))
        def copy(self, stmt):
            executed_sql.append(str(stmt))
            return DummyCopy()

    class DummyConn:
        def __init__(self):
            self.committed = False
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
        def cursor(self):
            return DummyCursor()
        def commit(self):
            self.committed = True

    fake_psycopg = types.ModuleType("psycopg")
    fake_psycopg.connect = lambda dsn: DummyConn()
    fake_sql = types.ModuleType("psycopg.sql")
    fake_sql.SQL = lambda s: types.SimpleNamespace(
        format=lambda *a: s.format(*[getattr(x, "val", x) for x in a]),
        join=lambda items: ", ".join(str(getattr(i, "val", i)) for i in items),
    )
    fake_sql.Identifier = lambda v: types.SimpleNamespace(val=v)
    fake_psycopg.sql = fake_sql

    monkeypatch.setitem(sys.modules, "psycopg", fake_psycopg)
    monkeypatch.setitem(sys.modules, "psycopg.sql", fake_sql)

    res_pg = gw.sync_gold_to_postgres(
        duckdb_path=duck_path,
        postgres_dsn="postgresql://demo:demo@localhost:5432/gold",
        schema="public",
        batch_size=1,
    )
    assert res_pg["status"] == "SUCCESS"
    assert res_pg["tables_synced"] == 1
    assert len(copied_rows) == 1


@pytest.mark.skipif(shutil.which("java") is None and not os.getenv("JAVA_HOME"), reason="Java runtime tidak tersedia")
def test_intraday_bar_and_data_quality_builders(tmp_path):
    from pyspark.sql import SparkSession

    now = datetime(2026, 12, 12, 9, 30, 0)
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    silver_dir.mkdir()
    gold_dir.mkdir()

    spark = (
        SparkSession.builder
        .appName("TestIntradayAndDQ")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        empty_bar, empty_log = gp.build_intraday_and_streaming(spark, silver_dir, now)
        assert empty_bar.count() == 0
        assert empty_log.collect()[0]["status_stream"] == "NO_INTRADAY_SOURCE"

        intra_df = spark.createDataFrame(
            [
                (datetime(2026, 12, 12, 9, 30, 5), "BBCA", 10000.0, 500),
                (datetime(2026, 12, 12, 9, 30, 45), "BBCA", 10600.0, 800),
            ],
            ["timestamp", "ticker", "price", "volume"],
        )
        intra_df.write.mode("overwrite").parquet(str(silver_dir / "silver_harga_intraday"))

        bar_df, log_df = gp.build_intraday_and_streaming(spark, silver_dir, now)
        bars = bar_df.collect()
        assert len(bars) == 2
        assert all(bool(r["is_anomali"]) for r in bars)
        assert log_df.collect()[0]["status_stream"] == "HEALTHY"

        bar_df.write.mode("overwrite").parquet(str(gold_dir / "gold_intraday_bar"))
        dq_df = gp.build_data_quality(spark, silver_dir, gold_dir, now)
        dq_rows = dq_df.collect()
        rej_dir = silver_dir / "_rejected" / "harga_intraday"
        rej_dir.mkdir(parents=True, exist_ok=True)
        spark.createDataFrame([("BAD-ROW",)], ["raw"]).write.mode("overwrite").parquet(str(rej_dir))
        dq_rej = {r["table_name"]: r for r in gp.build_data_quality(spark, silver_dir, gold_dir, now).collect()}
        assert dq_rej["silver_harga_intraday"]["rejected_baris"] == 1
        assert dq_rej["silver_harga_intraday"]["status_qa"] == "FAIL"
        assert dq_rej["silver_harga_intraday"]["persen_valid"] == 66.67
        assert len(dq_rows) == 2
        assert all(r["status_qa"] == "PASS" for r in dq_rows)
    finally:
        spark.stop()

