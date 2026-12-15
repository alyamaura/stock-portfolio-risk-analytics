
"""SPESIFIKASI pilih_cube + KPI (R3.2).

app/cube.py
    pilih_gid(rinci) -> int
    pilih_cube(adapter, rinci=(), bulan_awal=None, bulan_akhir=None)

app/kpi.py
    periode_sebelumnya(awal, akhir, semua_bulan)
    kpi_nilai_transaksi(adapter, awal, akhir)
    kpi_investor_aktif(adapter, awal, akhir)
    volatilitas_tahunan(returns, T=242)
    var_historis(returns, level=0.95)
    selisih_vs_ihsg(return_port, return_ihsg)
"""

import math

import pytest

pytest.importorskip("app.cube")
pytest.importorskip("app.kpi")

from app.cube import pilih_cube, pilih_gid
from app.data import DuckDBAdapter
from app.kpi import (
    kpi_nilai_transaksi,
    kpi_investor_aktif,
    periode_sebelumnya,
    selisih_vs_ihsg,
    var_historis,
    volatilitas_tahunan,
)

BULAN = [
    "2026-01",
    "2026-02",
    "2026-03",
    "2026-04",
    "2026-05",
    "2026-06",
]


@pytest.mark.parametrize(
    "rinci,gid",
    [
        ((), 7),
        (("bulan",), 3),
        (("sektor",), 5),
        (("profil_risiko",), 6),
        (("bulan", "sektor"), 1),
        (("bulan", "sektor", "profil_risiko"), 0),
    ],
)
def test_pilih_gid(rinci, gid):
    assert pilih_gid(rinci) == gid


def test_pilih_gid_dimensi_tidak_dikenal():
    with pytest.raises(ValueError):
        pilih_gid(("wilayah",))


def test_pilih_cube_hanya_satu_gid_sehingga_total_tidak_ganda(mock_gold):
    adapter = DuckDBAdapter(mock_gold)

    total = pilih_cube(adapter)[0]["nilai_transaksi"]

    for rinci in [
        ("bulan",),
        ("sektor",),
        ("bulan", "sektor", "profil_risiko"),
    ]:
        hasil = sum(
            row["nilai_transaksi"]
            for row in pilih_cube(adapter, rinci)
        )
        assert hasil == pytest.approx(total, rel=1e-9)


def test_pilih_cube_rentang_bulan(mock_gold):
    adapter = DuckDBAdapter(mock_gold)

    rows = pilih_cube(
        adapter,
        ("bulan",),
        "2026-02",
        "2026-04",
    )

    assert sorted(row["bulan"] for row in rows) == [
        "2026-02",
        "2026-03",
        "2026-04",
    ]


def test_pilih_cube_rentang_tanpa_bulan_ditolak(mock_gold):
    with pytest.raises(ValueError):
        pilih_cube(
            DuckDBAdapter(mock_gold),
            ("sektor",),
            "2026-02",
            "2026-04",
        )


def test_periode_sebelumnya_sama_panjang():
    assert periode_sebelumnya(
        "2026-04",
        "2026-06",
        BULAN,
    ) == ("2026-01", "2026-03")

    assert periode_sebelumnya(
        "2026-03",
        "2026-03",
        BULAN,
    ) == ("2026-02", "2026-02")


def test_periode_sebelumnya_tidak_cukup_data():
    assert periode_sebelumnya(
        "2026-01",
        "2026-03",
        BULAN,
    ) is None

    assert periode_sebelumnya(
        "2026-03",
        "2026-06",
        BULAN,
    ) is None


def test_kpi_nilai_transaksi_cocok_dengan_cube(mock_gold):
    adapter = DuckDBAdapter(mock_gold)

    hasil = kpi_nilai_transaksi(
        adapter,
        "2026-04",
        "2026-06",
    )

    per_bulan = {
        row["bulan"]: row["nilai_transaksi"]
        for row in pilih_cube(adapter, ("bulan",))
    }

    nilai_sekarang = sum(
        per_bulan[bulan]
        for bulan in ("2026-04", "2026-05", "2026-06")
    )

    nilai_sebelumnya = sum(
        per_bulan[bulan]
        for bulan in ("2026-01", "2026-02", "2026-03")
    )

    assert hasil["nilai"] == pytest.approx(nilai_sekarang)
    assert hasil["sebelumnya"] == pytest.approx(nilai_sebelumnya)
    assert hasil["perubahan_pct"] == pytest.approx(
        (nilai_sekarang - nilai_sebelumnya)
        / nilai_sebelumnya
        * 100
    )


def test_kpi_tanpa_periode_sebelumnya_tidak_error(mock_gold):
    hasil = kpi_nilai_transaksi(
        DuckDBAdapter(mock_gold),
        "2026-01",
        "2026-03",
    )

    assert hasil["sebelumnya"] is None
    assert hasil["perubahan_pct"] is None
    assert hasil["nilai"] > 0


def test_volatilitas_tahunan():
    returns = [0.01, -0.01, 0.01, -0.01]

    standar_deviasi = math.sqrt(
        sum(x * x for x in returns) / 3
    )

    assert volatilitas_tahunan(returns) == pytest.approx(
        standar_deviasi * math.sqrt(242) * 100
    )

    assert volatilitas_tahunan(
        returns,
        T=252,
    ) == pytest.approx(
        standar_deviasi * math.sqrt(252) * 100
    )


def test_var_historis_95():
    returns = [
        i / 1000
        for i in range(-100, 101)
    ]

    assert var_historis(returns, 0.95) == pytest.approx(9.0)

    # Tidak ada kerugian: VaR bernilai nol, bukan negatif.
    assert var_historis(
        [0.01, 0.02, 0.03],
        0.95,
    ) == 0.0


def test_selisih_vs_ihsg():
    assert selisih_vs_ihsg(5.0, 3.5) == pytest.approx(1.5)
    assert selisih_vs_ihsg(-1.0, 2.0) == pytest.approx(-3.0)


class AdapterInvestorAktifMock:
    """Mock adapter untuk pengujian KPI investor aktif."""

    def __init__(self, rows):
        self.rows = rows
        self.riwayat_pemanggilan = []

    def ambil_tabel(self, nama, kolom=None, filter=None):
        self.riwayat_pemanggilan.append(
            {
                "nama_tabel": nama,
                "filter": filter,
            }
        )

        if nama == "gold_investor_aktif":
            return self.rows

        if nama == "gold_cube_transaksi":
            return [
                {"bulan": bulan}
                for bulan in BULAN
            ]

        raise ValueError(f"Tabel tidak dikenal: {nama}")


def test_kpi_investor_aktif_normal():
    rows = [
        {"bulan": "2026-01", "investor_aktif": 100},
        {"bulan": "2026-02", "investor_aktif": 110},
        {"bulan": "2026-03", "investor_aktif": 120},
        {"bulan": "2026-04", "investor_aktif": 130},
        {"bulan": "2026-05", "investor_aktif": 140},
        {"bulan": "2026-06", "investor_aktif": 150},
    ]

    adapter = AdapterInvestorAktifMock(rows)

    hasil = kpi_investor_aktif(
        adapter,
        "2026-04",
        "2026-06",
    )

    assert hasil["nilai"] == 150
    assert hasil["sebelumnya"] == 120
    assert hasil["perubahan_pct"] == pytest.approx(25.0)

    # Tabel investor aktif wajib menggunakan GID 3.
    assert {
        "nama_tabel": "gold_investor_aktif",
        "filter": {"gid": 3},
    } in adapter.riwayat_pemanggilan

    # Kalender bulan berasal dari cube transaksi GID 3.
    assert {
        "nama_tabel": "gold_cube_transaksi",
        "filter": {"gid": 3},
    } in adapter.riwayat_pemanggilan


def test_kpi_investor_aktif_pembanding_tidak_tersedia():
    # Kalender tetap Januari-Juni, tetapi data investor
    # hanya tersedia mulai April.
    rows = [
        {"bulan": "2026-04", "investor_aktif": 130},
        {"bulan": "2026-05", "investor_aktif": 140},
        {"bulan": "2026-06", "investor_aktif": 150},
    ]

    hasil = kpi_investor_aktif(
        AdapterInvestorAktifMock(rows),
        "2026-04",
        "2026-06",
    )

    assert hasil["nilai"] == 150
    assert hasil["sebelumnya"] is None
    assert hasil["perubahan_pct"] is None


def test_kpi_investor_aktif_pembanding_nol():
    rows = [
        {"bulan": "2026-01", "investor_aktif": 100},
        {"bulan": "2026-02", "investor_aktif": 110},
        {"bulan": "2026-03", "investor_aktif": 0},
        {"bulan": "2026-04", "investor_aktif": 130},
        {"bulan": "2026-05", "investor_aktif": 140},
        {"bulan": "2026-06", "investor_aktif": 150},
    ]

    hasil = kpi_investor_aktif(
        AdapterInvestorAktifMock(rows),
        "2026-04",
        "2026-06",
    )

    assert hasil["nilai"] == 150
    assert hasil["sebelumnya"] is None
    assert hasil["perubahan_pct"] is None


def test_kpi_investor_aktif_baris_ganda_ditolak():
    rows = [
        {"bulan": "2026-01", "investor_aktif": 100},
        {"bulan": "2026-02", "investor_aktif": 110},
        {"bulan": "2026-03", "investor_aktif": 120},
        {"bulan": "2026-03", "investor_aktif": 125},
        {"bulan": "2026-04", "investor_aktif": 130},
        {"bulan": "2026-05", "investor_aktif": 140},
        {"bulan": "2026-06", "investor_aktif": 150},
    ]

    with pytest.raises(
        ValueError,
        match="lebih dari satu baris",
    ):
        kpi_investor_aktif(
            AdapterInvestorAktifMock(rows),
            "2026-04",
            "2026-06",
        )
