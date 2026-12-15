
"""Tes penanganan error pemuatan data Gold."""

import logging

import pytest

from app import muat_data
from app.data import GoldTidakDapatDiakses, GoldTidakDitemukan


@pytest.fixture
def mock_streamlit(monkeypatch):
    """Merekam pesan Streamlit tanpa menghentikan pengujian."""
    hasil = {
        "warning": [],
        "error": [],
        "stop": 0,
    }

    monkeypatch.setattr(
        muat_data.st,
        "warning",
        lambda pesan, *args, **kwargs: hasil["warning"].append(pesan),
    )
    monkeypatch.setattr(
        muat_data.st,
        "error",
        lambda pesan, *args, **kwargs: hasil["error"].append(pesan),
    )
    monkeypatch.setattr(
        muat_data.st,
        "stop",
        lambda: hasil.__setitem__("stop", hasil["stop"] + 1),
    )

    return hasil


def test_gold_tidak_ditemukan_menampilkan_warning(
    mock_streamlit,
):
    """Database yang tidak ditemukan menghasilkan warning aman."""
    error = GoldTidakDitemukan(
        r"D:\private\gold.duckdb"
    )

    muat_data.tampilkan_galat_data(error, "Ringkasan")

    assert len(mock_streamlit["warning"]) == 1
    assert mock_streamlit["error"] == []
    assert mock_streamlit["stop"] == 1

    pesan = mock_streamlit["warning"][0]
    assert "belum ditemukan" in pesan.lower()
    assert "gold.duckdb" not in pesan


def test_gold_tidak_dapat_diakses_menampilkan_error(
    mock_streamlit,
):
    """Database yang gagal diakses menghasilkan pesan reload."""
    error = GoldTidakDapatDiakses(
        "detail koneksi internal"
    )

    muat_data.tampilkan_galat_data(error, "Kinerja Saham")

    assert mock_streamlit["warning"] == []
    assert len(mock_streamlit["error"]) == 1
    assert mock_streamlit["stop"] == 1

    pesan = mock_streamlit["error"][0].lower()
    assert "tidak dapat diakses" in pesan
    assert "muat ulang" in pesan
    assert "detail koneksi internal" not in pesan


def test_error_umum_dicatat_ke_log_tanpa_bocor_ke_layar(
    mock_streamlit,
    tmp_path,
    monkeypatch,
):
    """Error umum menyimpan traceback ke log, bukan ke layar."""
    log_path = tmp_path / "logs" / "app.log"
    monkeypatch.setattr(muat_data, "LOG_APLIKASI", log_path)

    try:
        raise ValueError("rahasia-internal")
    except ValueError as error:
        muat_data.tampilkan_galat_data(error, "Ringkasan")

    assert len(mock_streamlit["error"]) == 1
    assert mock_streamlit["stop"] == 1

    pesan_layar = mock_streamlit["error"][0]
    assert "rahasia-internal" not in pesan_layar

    isi_log = log_path.read_text(encoding="utf-8")
    assert "rahasia-internal" in isi_log
    assert "Traceback" in isi_log
    assert "Ringkasan" in isi_log


def test_kegagalan_logging_tidak_menutupi_error_utama(
    mock_streamlit,
    tmp_path,
    monkeypatch,
):
    """Kegagalan membuat file log tidak menghentikan handler."""
    direktori_log = tmp_path / "logs"
    direktori_log.write_text(
        "bukan direktori",
        encoding="utf-8",
    )

    log_path = direktori_log / "app.log"
    monkeypatch.setattr(muat_data, "LOG_APLIKASI", log_path)

    try:
        raise ValueError("error-utama")
    except ValueError as error:
        muat_data.tampilkan_galat_data(error, "Ringkasan")

    assert mock_streamlit["warning"] == []
    assert len(mock_streamlit["error"]) == 1
    assert mock_streamlit["stop"] == 1

    pesan = mock_streamlit["error"][0]
    assert "kesalahan saat memuat data" in pesan.lower()
    assert "error-utama" not in pesan
