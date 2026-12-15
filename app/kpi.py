
"""Fungsi perhitungan KPI dan risiko portofolio."""

import math
import statistics

import numpy as np

from app.cube import pilih_cube
from app.skema import DIM_BULAN, KOL_NILAI_TRANSAKSI


def periode_sebelumnya(awal, akhir, semua_bulan):
    """
    Menentukan periode sebelumnya dengan panjang yang sama.

    Contoh:
    2026-04 sampai 2026-06
    menjadi 2026-01 sampai 2026-03.
    """

    bulan = sorted(set(semua_bulan))

    if awal not in bulan or akhir not in bulan:
        return None

    indeks_awal = bulan.index(awal)
    indeks_akhir = bulan.index(akhir)

    if indeks_awal > indeks_akhir:
        return None

    panjang = indeks_akhir - indeks_awal + 1
    indeks_sebelumnya = indeks_awal - panjang

    if indeks_sebelumnya < 0:
        return None

    return (
        bulan[indeks_sebelumnya],
        bulan[indeks_awal - 1],
    )


def kpi_nilai_transaksi(adapter, awal, akhir):
    """Menghitung nilai transaksi dan perubahannya dari periode sebelumnya."""

    rows = pilih_cube(
        adapter,
        rinci=(DIM_BULAN,),
    )

    semua_bulan = [
        row[DIM_BULAN]
        for row in rows
        if row[DIM_BULAN] is not None
    ]

    periode_lalu = periode_sebelumnya(
        awal,
        akhir,
        semua_bulan,
    )

    rows_sekarang = pilih_cube(
        adapter,
        rinci=(DIM_BULAN,),
        bulan_awal=awal,
        bulan_akhir=akhir,
    )

    nilai_sekarang = sum(
        row[KOL_NILAI_TRANSAKSI] or 0
        for row in rows_sekarang
    )

    if periode_lalu is None:
        return {
            "nilai": nilai_sekarang,
            "sebelumnya": None,
            "perubahan_pct": None,
        }

    rows_sebelumnya = pilih_cube(
        adapter,
        rinci=(DIM_BULAN,),
        bulan_awal=periode_lalu[0],
        bulan_akhir=periode_lalu[1],
    )

    nilai_sebelumnya = sum(
        row[KOL_NILAI_TRANSAKSI] or 0
        for row in rows_sebelumnya
    )

    if nilai_sebelumnya == 0:
        return {
            "nilai": nilai_sekarang,
            "sebelumnya": None,
            "perubahan_pct": None,
        }

    perubahan_pct = (
        (nilai_sekarang - nilai_sebelumnya)
        / nilai_sebelumnya
        * 100
    )

    return {
        "nilai": nilai_sekarang,
        "sebelumnya": nilai_sebelumnya,
        "perubahan_pct": perubahan_pct,
    }


def volatilitas_tahunan(returns, T=242):
    """
    Menghitung volatilitas tahunan dalam persen.

    Menggunakan standar deviasi sampel dikalikan akar T.
    """

    returns = list(returns)

    if len(returns) < 2:
        return 0.0

    return statistics.stdev(returns) * math.sqrt(T) * 100


def var_historis(returns, level=0.95):
    """
    Menghitung Value at Risk historis dalam persen.

    Nilai positif menunjukkan besarnya potensi kerugian.
    """

    returns = list(returns)

    if not 0 < level < 1:
        raise ValueError("level harus berada di antara 0 dan 1.")

    if not returns:
        return 0.0

    kuantil = np.quantile(returns, 1 - level)

    return max(0.0, -float(kuantil) * 100)


def selisih_vs_ihsg(return_port, return_ihsg):
    """Menghitung selisih return portofolio terhadap IHSG."""

    return return_port - return_ihsg
