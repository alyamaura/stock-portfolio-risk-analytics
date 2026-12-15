
"""Tes siklus hidup koneksi dan invalidasi versi adapter Gold."""

import os
from datetime import datetime

import duckdb
import pytest

from app.data import (
    DuckDBAdapter,
    GoldTidakDapatDiakses,
    GoldTidakDitemukan,
    TabelTidakAda,
    _kutip,
)
from buat_mock_gold import buat_mock


def test_semua_koneksi_selalu_ditutup(mock_gold, monkeypatch):
    """Koneksi ditutup setelah operasi berhasil maupun gagal."""
    koneksi_asli = duckdb.connect
    jumlah = {"connect": 0, "close": 0}

    class KoneksiPantau:
        def __init__(self, koneksi):
            self.koneksi = koneksi

        def execute(self, *args, **kwargs):
            return self.koneksi.execute(*args, **kwargs)

        def close(self):
            jumlah["close"] += 1
            return self.koneksi.close()

    def connect_pantau(*args, **kwargs):
        koneksi = koneksi_asli(*args, **kwargs)
        jumlah["connect"] += 1
        return KoneksiPantau(koneksi)

    monkeypatch.setattr("app.data.duckdb.connect", connect_pantau)

    adapter = DuckDBAdapter(mock_gold)

    adapter.versi()
    adapter.ambil_tabel("gold_cube_transaksi")

    with pytest.raises(TabelTidakAda):
        adapter.ambil_tabel("gold_tabel_tidak_ada")

    assert jumlah["connect"] == 3
    assert jumlah["close"] == jumlah["connect"]


def test_koneksi_gagal_retry_dua_kali_dan_dicatat(
    mock_gold, tmp_path, monkeypatch
):
    """Kegagalan koneksi dicoba ulang sekali dan dicatat di log."""
    jumlah_percobaan = {"connect": 0}
    jeda = []

    def connect_gagal(*args, **kwargs):
        jumlah_percobaan["connect"] += 1
        raise RuntimeError("simulasi koneksi gagal")

    monkeypatch.setattr("app.data.duckdb.connect", connect_gagal)
    monkeypatch.setattr("app.data.time.sleep", lambda detik: jeda.append(detik))

    log_path = tmp_path / "logs" / "app.log"
    adapter = DuckDBAdapter(mock_gold, log_path=log_path)

    with pytest.raises(GoldTidakDapatDiakses):
        adapter.versi()

    assert jumlah_percobaan["connect"] == 2
    assert jeda == [0.2]

    isi_log = log_path.read_text(encoding="utf-8")
    assert "percobaan 1/2" in isi_log
    assert "percobaan 2/2" in isi_log
    assert "simulasi koneksi gagal" in isi_log


def test_versi_berubah_setelah_file_diganti(tmp_path):
    """Adapter yang sama membaca loaded_at baru setelah file diganti."""
    path_awal = tmp_path / "gold.duckdb"
    path_baru = tmp_path / "gold_baru.duckdb"

    buat_mock(
        path_awal,
        loaded_at=datetime(2026, 12, 14, 10, 0, 0),
    )

    adapter = DuckDBAdapter(path_awal)
    versi_awal = adapter.versi()

    buat_mock(
        path_baru,
        loaded_at=datetime(2026, 12, 15, 10, 0, 0),
    )

    os.replace(path_baru, path_awal)

    versi_baru = adapter.versi()

    assert versi_awal != versi_baru
    assert "2026-12-14" in versi_awal
    assert "2026-12-15" in versi_baru


def test_versi_fallback_mtime_tanpa_metadata(tmp_path):
    """Database tanpa gold_metadata menggunakan versi mtime."""
    path = tmp_path / "gold_tanpa_metadata.duckdb"

    conn = duckdb.connect(str(path))
    try:
        conn.execute(
            "CREATE TABLE gold_contoh (id INTEGER)"
        )
    finally:
        conn.close()

    adapter = DuckDBAdapter(path)
    versi = adapter.versi()

    assert versi.startswith("mtime:")
    assert versi != ""


def test_logging_gagal_tidak_mengubah_exception(
    mock_gold, tmp_path, monkeypatch
):
    """Kegagalan logging tidak menutupi exception utama."""

    # Siapkan database dan adapter sebelum monkeypatch koneksi dipasang.
    path_hilang = tmp_path / "gold_hilang.duckdb"
    buat_mock(path_hilang)

    folder_logs = tmp_path / "logs"
    adapter_hilang = DuckDBAdapter(
        path_hilang,
        log_path=folder_logs / "app.log",
    )

    # Buat logs sebagai file biasa, bukan direktori.
    folder_logs.write_text("bukan folder", encoding="utf-8")

    jumlah_percobaan = {"connect": 0}

    def connect_gagal(*args, **kwargs):
        jumlah_percobaan["connect"] += 1
        raise RuntimeError("simulasi koneksi gagal")

    monkeypatch.setattr("app.data.duckdb.connect", connect_gagal)

    adapter = DuckDBAdapter(
        mock_gold,
        log_path=folder_logs / "app.log",
    )

    # Kegagalan logging tidak boleh mengubah exception koneksi.
    with pytest.raises(GoldTidakDapatDiakses):
        adapter.versi()

    assert jumlah_percobaan["connect"] == 2

    # Hapus database untuk menguji kondisi GoldTidakDitemukan.
    path_hilang.unlink()
    jumlah_percobaan["connect"] = 0

    with pytest.raises(GoldTidakDitemukan):
        adapter_hilang.versi()

    assert jumlah_percobaan["connect"] == 1


def test_kutip_identifier():
    """Helper meng-escape tanda kutip ganda pada identifier."""
    assert _kutip('a"b') == '"a""b"'


def test_nama_kolom_dengan_kutip_ditolak(tmp_path):
    """Kolom yang memiliki tanda kutip ditolak oleh validasi."""
    path = tmp_path / "gold_kolom_kutip.duckdb"

    conn = duckdb.connect(str(path))
    try:
        conn.execute(
            'CREATE TABLE gold_contoh ("a""b" INTEGER)'
        )
    finally:
        conn.close()

    adapter = DuckDBAdapter(path)

    with pytest.raises(ValueError):
        adapter.ambil_tabel(
            "gold_contoh",
            kolom=['a"b'],
        )
