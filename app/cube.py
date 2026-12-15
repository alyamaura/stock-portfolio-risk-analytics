
"""Fungsi pemilihan agregasi cube transaksi Gold."""

from app.skema import (
    TABEL_CUBE,
    KOL_GID,
    DIM_BULAN,
    DIM_SEKTOR,
    DIM_PROFIL,
)

# Bobot bitmask untuk setiap dimensi.
BOBOT_DIMENSI = {
    DIM_BULAN: 4,
    DIM_SEKTOR: 2,
    DIM_PROFIL: 1,
}


def pilih_gid(rinci=()):
    """Menentukan gid berdasarkan dimensi yang ingin dirinci."""

    rinci = set(rinci)

    dimensi_tidak_dikenal = rinci - set(BOBOT_DIMENSI)
    if dimensi_tidak_dikenal:
        raise ValueError(
            f"Dimensi tidak dikenal: {sorted(dimensi_tidak_dikenal)}"
        )

    gid = 0

    for dimensi, bobot in BOBOT_DIMENSI.items():
        if dimensi not in rinci:
            gid += bobot

    return gid


def pilih_cube(
    adapter,
    rinci=(),
    bulan_awal=None,
    bulan_akhir=None,
):
    """Mengambil data cube untuk tepat satu gid dan rentang bulan."""

    if bulan_awal is not None or bulan_akhir is not None:
        if DIM_BULAN not in rinci:
            raise ValueError(
                "Rentang bulan hanya dapat digunakan jika bulan dirinci."
            )

    if (
        bulan_awal is not None
        and bulan_akhir is not None
        and bulan_awal > bulan_akhir
    ):
        raise ValueError("bulan_awal tidak boleh melewati bulan_akhir.")

    gid = pilih_gid(rinci)

    rows = adapter.ambil_tabel(
        TABEL_CUBE,
        filter={KOL_GID: gid},
    )

    if bulan_awal is not None:
        rows = [
            row for row in rows
            if row[DIM_BULAN] is not None
            and row[DIM_BULAN] >= bulan_awal
        ]

    if bulan_akhir is not None:
        rows = [
            row for row in rows
            if row[DIM_BULAN] is not None
            and row[DIM_BULAN] <= bulan_akhir
        ]

    return rows
