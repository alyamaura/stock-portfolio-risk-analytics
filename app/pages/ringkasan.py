
"""Halaman B1 - Ringkasan."""

import os
from pathlib import Path

import pandas as pd
import streamlit as st

from app import akses, auth, ui
from app.kpi import (
    kpi_nilai_transaksi,
    kpi_investor_aktif,
)
from app.muat_data import (
    get_adapter,
    get_cube,
    tampilkan_galat_data,
)
from app.skema import (
    TABEL_CUBE,
    TABEL_INVESTOR_AKTIF,
    DIM_BULAN,
    DIM_SEKTOR,
    KOL_NILAI_TRANSAKSI,
)


# --------------------------------------------------
# 1. Konfigurasi halaman dan akses
# --------------------------------------------------

ui.kepala_halaman(
    "ringkasan",
    "Ringkasan",
    "Ikhtisar aktivitas transaksi dan investor berdasarkan data Gold.",
    sumber_gold=[
        TABEL_CUBE,
        TABEL_INVESTOR_AKTIF,
        "gold_metadata",
    ],
)

user = auth.pengguna_aktif()

# Data mock belum memiliki dimensi provinsi.
# RM Cabang tidak boleh melihat agregat nasional.
if akses.batasi_provinsi(user["role"]):
    st.warning(
        "Data per provinsi belum tersedia pada mock saat ini. "
        "Ringkasan tidak ditampilkan agar data nasional tidak terbuka."
    )
    st.stop()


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

    # Versi Gold dibaca satu kali setiap eksekusi halaman.
    versi_data = adapter.versi()

    # Cube transaksi GID 3: rincian per bulan.
    data_bulanan = get_cube(
        str(DB_PATH),
        versi_data,
        rinci=(DIM_BULAN,),
    )

    # Cube transaksi GID 1: rincian per bulan dan sektor.
    data_sektor = get_cube(
        str(DB_PATH),
        versi_data,
        rinci=(DIM_BULAN, DIM_SEKTOR),
    )

except Exception as error:
    tampilkan_galat_data(error, "Ringkasan")
    st.stop()


# --------------------------------------------------
# 3. Persiapan data
# --------------------------------------------------

if not data_bulanan or not data_sektor:
    st.warning("Data transaksi Gold belum tersedia.")
    st.stop()

df_bulanan = pd.DataFrame(data_bulanan)
df_sektor = pd.DataFrame(data_sektor)

kolom_bulanan = [
    DIM_BULAN,
    KOL_NILAI_TRANSAKSI,
]

kolom_sektor = [
    DIM_BULAN,
    DIM_SEKTOR,
    KOL_NILAI_TRANSAKSI,
]

kolom_tidak_ada = [
    kolom
    for kolom in kolom_bulanan
    if kolom not in df_bulanan.columns
]

if kolom_tidak_ada:
    st.error(
        "Kolom cube bulanan tidak ditemukan: "
        + ", ".join(kolom_tidak_ada)
    )
    st.stop()

kolom_tidak_ada = [
    kolom
    for kolom in kolom_sektor
    if kolom not in df_sektor.columns
]

if kolom_tidak_ada:
    st.error(
        "Kolom cube sektor tidak ditemukan: "
        + ", ".join(kolom_tidak_ada)
    )
    st.stop()

df_bulanan[DIM_BULAN] = (
    df_bulanan[DIM_BULAN].astype(str)
)

df_sektor[DIM_BULAN] = (
    df_sektor[DIM_BULAN].astype(str)
)

bulan_tersedia = sorted(
    df_bulanan[DIM_BULAN]
    .dropna()
    .unique()
    .tolist()
)

if not bulan_tersedia:
    st.warning("Tidak ada periode transaksi yang tersedia.")
    st.stop()


# --------------------------------------------------
# 4. Filter periode
# --------------------------------------------------

st.subheader("Filter Periode")

periode = st.select_slider(
    "Periode",
    options=bulan_tersedia,
    value=(
        bulan_tersedia[0],
        bulan_tersedia[-1],
    ),
    key="ringkasan_periode",
)

bulan_awal, bulan_akhir = periode

if bulan_awal > bulan_akhir:
    st.error("Bulan awal tidak boleh melewati bulan akhir.")
    st.stop()


# --------------------------------------------------
# 5. Perhitungan KPI
# --------------------------------------------------

try:
    # KPI 1: Nilai transaksi dan pembanding periode sebelumnya.
    hasil_transaksi = kpi_nilai_transaksi(
        adapter,
        bulan_awal,
        bulan_akhir,
    )

    nilai_transaksi = hasil_transaksi["nilai"]
    nilai_sebelumnya = hasil_transaksi["sebelumnya"]
    perubahan_transaksi = hasil_transaksi["perubahan_pct"]

    # KPI 2: Investor aktif pada akhir periode terpilih.
    # Pembanding memakai akhir periode sebelumnya yang sama panjang.
    hasil_investor = kpi_investor_aktif(
        adapter,
        bulan_awal,
        bulan_akhir,
    )

    jumlah_investor = hasil_investor["nilai"]
    investor_sebelumnya = hasil_investor["sebelumnya"]
    perubahan_investor = hasil_investor["perubahan_pct"]

except Exception as error:
    tampilkan_galat_data(error, "Perhitungan KPI Ringkasan")
    st.stop()


# --------------------------------------------------
# 6. Tampilan enam KPI
# --------------------------------------------------

st.subheader("Indikator Utama")

k1, k2, k3 = st.columns(3)

# KPI 1: Nilai transaksi.
if perubahan_transaksi is None:
    delta_transaksi = None
    keterangan_transaksi = (
        "Pembanding periode sebelumnya belum tersedia."
    )
else:
    delta_transaksi = f"{perubahan_transaksi:+.2f}%"
    keterangan_transaksi = (
        f"Vs periode sebelumnya: "
        f"Rp {nilai_sebelumnya:,.2f}"
    )

with k1:
    st.metric(
        "Nilai Transaksi",
        f"Rp {nilai_transaksi / 1_000_000_000:,.2f} miliar",
        delta=delta_transaksi,
        help=keterangan_transaksi,
    )

# KPI 2: Investor aktif.
if perubahan_investor is None:
    delta_investor = None
    keterangan_investor = (
        "Pembanding periode sebelumnya belum tersedia."
    )
else:
    delta_investor = f"{perubahan_investor:+.2f}%"
    keterangan_investor = (
        f"Investor aktif pada akhir periode sebelumnya: "
        f"{investor_sebelumnya:,.0f}"
    )

with k2:
    st.metric(
        f"Investor Aktif ({bulan_akhir})",
        f"{jumlah_investor:,.0f}",
        delta=delta_investor,
        help=keterangan_investor,
    )

with k3:
    st.metric(
        "Return Portofolio",
        "Menunggu kontrak",
        help="Menunggu kontrak data kinerja portofolio.",
    )

k4, k5, k6 = st.columns(3)

with k4:
    st.metric(
        "Selisih vs IHSG",
        "Menunggu kontrak",
        help="Menunggu kontrak data return portofolio dan IHSG.",
    )

with k5:
    st.metric(
        "Volatilitas",
        "Menunggu kontrak",
        help="Menunggu kontrak data return portofolio.",
    )

with k6:
    st.metric(
        "VaR 95%",
        "Menunggu kontrak",
        help="Menunggu kontrak data return portofolio.",
    )

st.caption(
    "Investor aktif menggunakan nilai pada bulan terakhir "
    "dari periode terpilih, bukan penjumlahan antarbulan. "
    "Perubahannya dibandingkan dengan bulan terakhir pada "
    "periode sebelumnya yang memiliki panjang sama."
)


# --------------------------------------------------
# 7. Grafik nilai transaksi per bulan
# --------------------------------------------------

st.subheader("Tren Nilai Transaksi per Bulan")

tren = df_bulanan[
    (df_bulanan[DIM_BULAN] >= bulan_awal)
    & (df_bulanan[DIM_BULAN] <= bulan_akhir)
].copy()

tren = (
    tren.groupby(DIM_BULAN)[KOL_NILAI_TRANSAKSI]
    .sum()
    .reset_index()
    .sort_values(DIM_BULAN)
)

if tren.empty:
    st.info("Tidak ada data transaksi pada periode ini.")
else:
    st.bar_chart(
        tren,
        x=DIM_BULAN,
        y=KOL_NILAI_TRANSAKSI,
        x_label="Bulan",
        y_label="Nilai Transaksi (Rp)",
    )


# --------------------------------------------------
# 8. Grafik nilai transaksi per sektor
# --------------------------------------------------

st.subheader("Nilai Transaksi per Sektor")

sektor_periode = df_sektor[
    (df_sektor[DIM_BULAN] >= bulan_awal)
    & (df_sektor[DIM_BULAN] <= bulan_akhir)
].copy()

komposisi = (
    sektor_periode.groupby(DIM_SEKTOR)[KOL_NILAI_TRANSAKSI]
    .sum()
    .sort_values(ascending=False)
    .reset_index()
)

if komposisi.empty:
    st.info("Tidak ada data sektor pada periode ini.")
else:
    st.bar_chart(
        komposisi,
        x=DIM_SEKTOR,
        y=KOL_NILAI_TRANSAKSI,
        x_label="Sektor",
        y_label="Nilai Transaksi (Rp)",
    )


# --------------------------------------------------
# 9. Bukti konsistensi
# --------------------------------------------------

st.subheader("Validasi Ringkasan")

with st.expander(
    "Bukti konsistensi agregasi",
    expanded=False,
):
    total_bulanan = tren[KOL_NILAI_TRANSAKSI].sum()
    total_sektor = komposisi[KOL_NILAI_TRANSAKSI].sum()
    total_kpi = nilai_transaksi

    toleransi_absolut = 0.01
    toleransi_relatif = 1e-9

    def total_konsisten(a, b):
        return abs(a - b) <= max(
            toleransi_absolut,
            toleransi_relatif * max(abs(a), abs(b)),
        )

    konsisten = (
        total_konsisten(total_bulanan, total_sektor)
        and total_konsisten(total_bulanan, total_kpi)
    )

    st.write(
        "Perbandingan total nilai transaksi dari tiga sumber "
        "agregasi untuk periode terpilih."
    )

    st.metric(
        "Total KPI",
        f"Rp {total_kpi:,.2f}",
    )

    st.metric(
        "Total grafik bulanan",
        f"Rp {total_bulanan:,.2f}",
    )

    st.metric(
        "Total grafik sektor",
        f"Rp {total_sektor:,.2f}",
    )

    if konsisten:
        st.success(
            "Lulus: total KPI, grafik bulanan, dan grafik sektor "
            "memiliki nilai yang konsisten."
        )
    else:
        st.error(
            "Total belum konsisten. Periksa filter periode "
            "dan agregasi cube."
        )

    st.caption(
        "Sumber: gold_cube_transaksi dengan GID 3 untuk bulanan "
        "dan GID 1 untuk bulan dan sektor."
    )


# --------------------------------------------------
# 10. Informasi data
# --------------------------------------------------

st.caption(
    f"Periode data: {bulan_awal} sampai {bulan_akhir} "
    f"| Versi Gold: {versi_data or 'Tidak tersedia'}"
)
