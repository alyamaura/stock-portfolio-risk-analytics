
"""Halaman B2 - Kinerja Saham."""

import os
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from app import ui
from app.muat_data import (
    get_adapter,
    get_tabel,
    tampilkan_galat_data,
)
from app.skema import (
    TABEL_KINERJA,
    TABEL_RISIKO,
    KOL_KODE,
    KOL_NAMA,
    KOL_SEKTOR,
    KOL_TANGGAL,
    KOL_CLOSE,
    KOL_MA20,
    KOL_MA50,
    KOL_VOLATILITAS_20D,
    KOL_DRAWDOWN,
    KOL_RETURN_TAHUNAN,
    KOL_VOLATILITAS_TAHUNAN,
    KOL_VAR_95,
    KOL_CVAR_95,
    KOL_SHARPE,
    KOL_BETA_IHSG,
    KOL_MAX_DRAWDOWN,
    KOL_HARGA_TERAKHIR,
)


# --------------------------------------------------
# Fungsi bantu
# --------------------------------------------------

def format_angka(nilai, desimal=2, suffix=""):
    """Memformat angka dan menangani nilai kosong."""
    if pd.isna(nilai):
        return "n/a"

    return f"{float(nilai):,.{desimal}f}{suffix}"


# --------------------------------------------------
# 1. Konfigurasi halaman dan akses
# --------------------------------------------------

ui.kepala_halaman(
    "kinerja_saham",
    "Kinerja Saham",
    "Analisis pergerakan harga, indikator teknikal, dan risiko saham.",
    sumber_gold=[
        TABEL_KINERJA,
        TABEL_RISIKO,
        "gold_metadata",
    ],
)


# --------------------------------------------------
# 2. Koneksi database Gold
# --------------------------------------------------

ROOT = Path(__file__).resolve().parents[2]

DB_PATH = Path(
    os.getenv(
        "GOLD_DUCKDB_PATH",
        str(ROOT / "dist" / "mock_gold.duckdb"),
    )
)

try:
    adapter = get_adapter(str(DB_PATH))
    versi_data = adapter.versi()

    data_risiko = get_tabel(
        str(DB_PATH),
        TABEL_RISIKO,
        versi=versi_data,
    )

except Exception as error:
    tampilkan_galat_data(error, "Kinerja Saham")


if not data_risiko:
    st.warning("Data risiko saham belum tersedia.")
    st.stop()


df_risiko = pd.DataFrame(data_risiko)


# --------------------------------------------------
# 3. Validasi struktur tabel risiko
# --------------------------------------------------

kolom_risiko = [
    KOL_KODE,
    KOL_NAMA,
    KOL_SEKTOR,
    KOL_HARGA_TERAKHIR,
    KOL_RETURN_TAHUNAN,
    KOL_VOLATILITAS_TAHUNAN,
    KOL_VAR_95,
    KOL_CVAR_95,
    KOL_SHARPE,
    KOL_BETA_IHSG,
    KOL_MAX_DRAWDOWN,
]

kolom_tidak_ada = [
    kolom
    for kolom in kolom_risiko
    if kolom not in df_risiko.columns
]

if kolom_tidak_ada:
    st.error(
        "Kolom risiko tidak ditemukan: "
        + ", ".join(kolom_tidak_ada)
    )
    st.stop()


if df_risiko[KOL_KODE].dropna().empty:
    st.warning("Tidak ada kode saham yang tersedia.")
    st.stop()


# --------------------------------------------------
# 4. Filter saham
# --------------------------------------------------

st.subheader("Filter Saham")

df_risiko = df_risiko.sort_values(KOL_KODE)

daftar_kode = (
    df_risiko[KOL_KODE]
    .dropna()
    .unique()
    .tolist()
)

kode = st.selectbox(
    "Pilih kode saham",
    daftar_kode,
    key="kinerja_kode",
)

baris_risiko = df_risiko[
    df_risiko[KOL_KODE] == kode
].iloc[0]


# --------------------------------------------------
# 5. Ambil data historis saham
# --------------------------------------------------

try:
    data_kinerja = get_tabel(
        str(DB_PATH),
        TABEL_KINERJA,
        filter={KOL_KODE: kode},
        versi=versi_data,
    )

except Exception as error:
    tampilkan_galat_data(error, "Kinerja Saham")


if not data_kinerja:
    st.info("Tidak ada data historis untuk saham ini.")
    st.stop()


df = pd.DataFrame(data_kinerja)


# --------------------------------------------------
# 6. Validasi struktur data historis
# --------------------------------------------------

kolom_kinerja = [
    KOL_TANGGAL,
    KOL_CLOSE,
    KOL_MA20,
    KOL_MA50,
    KOL_VOLATILITAS_20D,
    KOL_DRAWDOWN,
]

kolom_tidak_ada = [
    kolom
    for kolom in kolom_kinerja
    if kolom not in df.columns
]

if kolom_tidak_ada:
    st.error(
        "Kolom historis tidak ditemukan: "
        + ", ".join(kolom_tidak_ada)
    )
    st.stop()


df[KOL_TANGGAL] = pd.to_datetime(
    df[KOL_TANGGAL],
    errors="coerce",
)

df = (
    df.dropna(subset=[KOL_TANGGAL])
    .sort_values(KOL_TANGGAL)
)

if df.empty:
    st.warning("Tidak ada tanggal historis yang valid.")
    st.stop()


tanggal_min = df[KOL_TANGGAL].min().date()
tanggal_max = df[KOL_TANGGAL].max().date()


# --------------------------------------------------
# 7. Filter rentang tanggal
# --------------------------------------------------

st.subheader("Filter Periode Grafik")

rentang_tanggal = st.date_input(
    "Rentang tanggal",
    value=(tanggal_min, tanggal_max),
    min_value=tanggal_min,
    max_value=tanggal_max,
    key="kinerja_rentang_tanggal",
)

if not isinstance(rentang_tanggal, (tuple, list)):
    st.info("Silakan pilih tanggal awal dan akhir.")
    st.stop()

if len(rentang_tanggal) != 2:
    st.info("Silakan pilih tanggal awal dan akhir.")
    st.stop()

tanggal_awal, tanggal_akhir = rentang_tanggal

if tanggal_awal > tanggal_akhir:
    st.error("Tanggal awal tidak boleh melewati tanggal akhir.")
    st.stop()


df_filter = df[
    (df[KOL_TANGGAL].dt.date >= tanggal_awal)
    & (df[KOL_TANGGAL].dt.date <= tanggal_akhir)
].copy()

if df_filter.empty:
    st.info("Tidak ada data untuk pilihan ini.")
    st.stop()


# --------------------------------------------------
# 8. Tujuh KPI risiko saham
# --------------------------------------------------

st.subheader(f"Indikator Risiko — {kode}")

k1, k2, k3, k4 = st.columns(4)

with k1:
    st.metric(
        "Return Tahunan (%)",
        format_angka(
            baris_risiko[KOL_RETURN_TAHUNAN],
            suffix="%",
        ),
    )

with k2:
    st.metric(
        "Volatilitas Tahunan (%)",
        format_angka(
            baris_risiko[KOL_VOLATILITAS_TAHUNAN],
            suffix="%",
        ),
    )

with k3:
    st.metric(
        "VaR 95% Harian",
        format_angka(
            baris_risiko[KOL_VAR_95],
            suffix="%",
        ),
    )

with k4:
    st.metric(
        "CVaR 95% Harian",
        format_angka(
            baris_risiko[KOL_CVAR_95],
            suffix="%",
        ),
    )


k5, k6, k7 = st.columns(3)

with k5:
    st.metric(
        "Sharpe Ratio",
        format_angka(baris_risiko[KOL_SHARPE]),
    )

with k6:
    st.metric(
        "Beta IHSG (x)",
        format_angka(
            baris_risiko[KOL_BETA_IHSG],
            suffix="x",
        ),
    )

with k7:
    st.metric(
        "Maximum Drawdown (%)",
        format_angka(
            baris_risiko[KOL_MAX_DRAWDOWN],
            suffix="%",
        ),
    )


st.caption(
    "KPI risiko menggunakan nilai agregat dari gold_risiko_saham. "
    "Filter tanggal hanya memengaruhi grafik historis."
)


# --------------------------------------------------
# 9. Grafik harga penutupan dan moving average
# --------------------------------------------------

st.subheader("Pergerakan Harga dan Moving Average")

fig_harga = go.Figure()

fig_harga.add_trace(
    go.Scatter(
        x=df_filter[KOL_TANGGAL],
        y=df_filter[KOL_CLOSE],
        mode="lines",
        name="Close",
    )
)

fig_harga.add_trace(
    go.Scatter(
        x=df_filter[KOL_TANGGAL],
        y=df_filter[KOL_MA20],
        mode="lines",
        name="MA20",
    )
)

fig_harga.add_trace(
    go.Scatter(
        x=df_filter[KOL_TANGGAL],
        y=df_filter[KOL_MA50],
        mode="lines",
        name="MA50",
    )
)

fig_harga.update_layout(
    xaxis_title="Tanggal",
    yaxis_title="Harga (Rp)",
    hovermode="x unified",
    legend_title="Indikator",
)

st.plotly_chart(
    fig_harga,
    use_container_width=True,
)


# --------------------------------------------------
# 10. Grafik volatilitas 20 hari
# --------------------------------------------------

st.subheader("Volatilitas 20 Hari")

fig_volatilitas = go.Figure()

fig_volatilitas.add_trace(
    go.Scatter(
        x=df_filter[KOL_TANGGAL],
        y=df_filter[KOL_VOLATILITAS_20D],
        mode="lines",
        name="Volatilitas 20D",
        fill="tozeroy",
    )
)

fig_volatilitas.update_layout(
    xaxis_title="Tanggal",
    yaxis_title="Volatilitas (%)",
    hovermode="x unified",
)

st.plotly_chart(
    fig_volatilitas,
    use_container_width=True,
)


# --------------------------------------------------
# 11. Grafik drawdown
# --------------------------------------------------

st.subheader("Drawdown Saham")

fig_drawdown = go.Figure()

fig_drawdown.add_trace(
    go.Scatter(
        x=df_filter[KOL_TANGGAL],
        y=df_filter[KOL_DRAWDOWN] * 100,
        mode="lines",
        name="Drawdown",
        fill="tozeroy",
    )
)

fig_drawdown.update_layout(
    xaxis_title="Tanggal",
    yaxis_title="Drawdown (%)",
    hovermode="x unified",
)

st.plotly_chart(
    fig_drawdown,
    use_container_width=True,
)


# --------------------------------------------------
# 12. Tabel ringkasan risiko
# --------------------------------------------------

st.subheader("Tabel Ringkasan Risiko Saham")

kolom_tabel = [
    KOL_KODE,
    KOL_NAMA,
    KOL_SEKTOR,
    KOL_HARGA_TERAKHIR,
    KOL_RETURN_TAHUNAN,
    KOL_VOLATILITAS_TAHUNAN,
    KOL_VAR_95,
    KOL_CVAR_95,
    KOL_SHARPE,
    KOL_BETA_IHSG,
    KOL_MAX_DRAWDOWN,
]

tabel_risiko = df_risiko[kolom_tabel].copy()

tabel_risiko = tabel_risiko.sort_values(KOL_KODE)

st.dataframe(
    tabel_risiko,
    use_container_width=True,
    hide_index=True,
)


# --------------------------------------------------
# 13. Informasi data
# --------------------------------------------------

st.caption(
    f"Kode saham: {kode} | "
    f"Periode grafik: {tanggal_awal} sampai {tanggal_akhir} | "
    f"Versi Gold: {versi_data or 'Tidak tersedia'}"
)
