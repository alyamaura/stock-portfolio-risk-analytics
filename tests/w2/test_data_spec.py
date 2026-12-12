"""SPESIFIKASI adapter data (R3.1). Implementasi di app/data.py.

    class GoldTidakDitemukan(Exception)   # berkas tidak ada; pesan memuat path
    class TabelTidakAda(Exception)
    class GoldAdapter (ABC): versi(), ambil_tabel(nama, kolom=None, filter=None)
    class DuckDBAdapter(path, log_path="logs/app.log")   # read_only=True
    class PostgresAdapter(...)                           # boleh stub dulu, tapi subclass GoldAdapter
    ambil_tabel(...) -> list[dict]   (filter = {"kolom": nilai}, sama-dengan saja)
    versi() -> str  (loaded_at terbaru dari gold_metadata; dipakai kunci @st.cache_data)
Aplikasi HANYA membaca tabel Gold (gold_*).
"""
import pytest

pytest.importorskip("app.data")  # lewati sampai modul dibuat; hijau = spesifikasi terpenuhi

from datetime import datetime
import inspect

import duckdb
import pytest

from app.data import (DuckDBAdapter, GoldAdapter, GoldTidakDitemukan,
                      PostgresAdapter, TabelTidakAda)


def test_adapter_abstrak_tidak_bisa_dibuat():
    with pytest.raises(TypeError):
        GoldAdapter()


def test_postgres_adalah_subclass_dengan_metode_sama():
    assert issubclass(PostgresAdapter, GoldAdapter)
    for nama in ("versi", "ambil_tabel"):
        assert hasattr(PostgresAdapter, nama)


def test_filter_gid(mock_gold):
    a = DuckDBAdapter(mock_gold)
    rows = a.ambil_tabel("gold_cube_transaksi", filter={"gid": 7})
    assert len(rows) == 1 and isinstance(rows[0], dict)
    assert rows[0]["nilai_transaksi"] > 0


def test_pilih_kolom(mock_gold):
    rows = DuckDBAdapter(mock_gold).ambil_tabel("gold_risiko_saham", kolom=["kode", "var_95_harian"])
    assert rows and set(rows[0]) == {"kode", "var_95_harian"}


def test_koneksi_read_only(mock_gold):
    DuckDBAdapter(mock_gold).ambil_tabel("gold_risiko_saham")
    # DuckDB menolak membuka berkas yang sama dengan konfigurasi berbeda di satu proses:
    # bila adapter membuka read-write, baris berikut gagal.
    duckdb.connect(str(mock_gold), read_only=True).close()


def test_berkas_tidak_ada_pesan_jelas_dan_log(tmp_path):
    log = tmp_path / "logs" / "app.log"
    with pytest.raises(GoldTidakDitemukan) as e:
        DuckDBAdapter(tmp_path / "tidak_ada.duckdb", log_path=log)
    assert "tidak_ada.duckdb" in str(e.value)
    assert log.exists() and "tidak_ada.duckdb" in log.read_text()


def test_tabel_tidak_ada_dan_injeksi_ditolak(mock_gold):
    a = DuckDBAdapter(mock_gold)
    for nama in ("gold_tidak_ada", "gold_risiko_saham; DROP TABLE gold_risiko_saham"):
        with pytest.raises(TabelTidakAda):
            a.ambil_tabel(nama)


def test_hanya_tabel_gold_boleh_dibaca(mock_gold):
    a = DuckDBAdapter(mock_gold)
    with pytest.raises(TabelTidakAda):
        a.ambil_tabel("silver_transaksi")


def test_versi_mengikuti_loaded_at(tmp_path):
    import sys; sys.path.insert(0, "scripts")
    from buat_mock_gold import buat_mock
    a = buat_mock(tmp_path / "a.duckdb", loaded_at=datetime(2026, 12, 12, 6, 0, 0))
    b = buat_mock(tmp_path / "b.duckdb", loaded_at=datetime(2026, 12, 13, 6, 0, 0))
    va, vb = DuckDBAdapter(a).versi(), DuckDBAdapter(b).versi()
    assert isinstance(va, str) and va != vb
