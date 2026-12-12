"""SPESIFIKASI pilih_cube + KPI (R3.2).

app/cube.py
    pilih_gid(rinci) -> int       # rinci = dimensi yang DIRINCI (jadi baris/kolom); sisanya dirangkum
                                  # bitmask: bulan=4, sektor=2, profil_risiko=1; bit 1 = dirangkum
                                  # ValueError bila nama dimensi tak dikenal
    pilih_cube(adapter, rinci=(), bulan_awal=None, bulan_akhir=None) -> list[dict]
                                  # baris gold_cube_transaksi untuk SATU gid; rentang bulan
                                  # inklusif ("YYYY-MM"); ValueError bila rentang bulan diberikan
                                  # tetapi "bulan" tidak ada di rinci
app/kpi.py
    periode_sebelumnya(awal, akhir, semua_bulan) -> (awal2, akhir2) | None
                                  # periode berpanjang sama tepat sebelum [awal, akhir]; None bila data tak cukup
    kpi_nilai_transaksi(adapter, awal, akhir) -> {"nilai","sebelumnya","perubahan_pct"}
                                  # sebelumnya/perubahan_pct = None bila periode sebelumnya tak ada
                                  # atau nilainya 0
    volatilitas_tahunan(returns, T=242) -> float     # persen; stdev sampel * sqrt(T) * 100
    var_historis(returns, level=0.95) -> float       # persen, positif = rugi; -kuantil(1-level)*100, min 0
    selisih_vs_ihsg(return_port, return_ihsg) -> float   # poin persentase (port - ihsg)
"""
import pytest

pytest.importorskip("app.cube"); pytest.importorskip("app.kpi")  # lewati sampai modul dibuat; hijau = spesifikasi terpenuhi

import math

import pytest

from app.cube import pilih_cube, pilih_gid
from app.data import DuckDBAdapter
from app.kpi import (kpi_nilai_transaksi, periode_sebelumnya, selisih_vs_ihsg,
                     var_historis, volatilitas_tahunan)

BULAN = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06"]


@pytest.mark.parametrize("rinci,gid", [
    ((), 7), (("bulan",), 3), (("sektor",), 5), (("profil_risiko",), 6),
    (("bulan", "sektor"), 1), (("bulan", "sektor", "profil_risiko"), 0),
])
def test_pilih_gid(rinci, gid):
    assert pilih_gid(rinci) == gid


def test_pilih_gid_dimensi_tidak_dikenal():
    with pytest.raises(ValueError):
        pilih_gid(("wilayah",))


def test_pilih_cube_hanya_satu_gid_sehingga_total_tidak_ganda(mock_gold):
    a = DuckDBAdapter(mock_gold)
    total = pilih_cube(a)[0]["nilai_transaksi"]
    for rinci in [("bulan",), ("sektor",), ("bulan", "sektor", "profil_risiko")]:
        s = sum(r["nilai_transaksi"] for r in pilih_cube(a, rinci))
        assert s == pytest.approx(total, rel=1e-9)


def test_pilih_cube_rentang_bulan(mock_gold):
    a = DuckDBAdapter(mock_gold)
    rows = pilih_cube(a, ("bulan",), "2026-02", "2026-04")
    assert sorted(r["bulan"] for r in rows) == ["2026-02", "2026-03", "2026-04"]


def test_pilih_cube_rentang_tanpa_bulan_ditolak(mock_gold):
    with pytest.raises(ValueError):
        pilih_cube(DuckDBAdapter(mock_gold), ("sektor",), "2026-02", "2026-04")


def test_periode_sebelumnya_sama_panjang():
    assert periode_sebelumnya("2026-04", "2026-06", BULAN) == ("2026-01", "2026-03")
    assert periode_sebelumnya("2026-03", "2026-03", BULAN) == ("2026-02", "2026-02")


def test_periode_sebelumnya_tidak_cukup_data():
    assert periode_sebelumnya("2026-01", "2026-03", BULAN) is None
    assert periode_sebelumnya("2026-03", "2026-06", BULAN) is None


def test_kpi_nilai_transaksi_cocok_dengan_cube(mock_gold):
    a = DuckDBAdapter(mock_gold)
    k = kpi_nilai_transaksi(a, "2026-04", "2026-06")
    per_bulan = {r["bulan"]: r["nilai_transaksi"] for r in pilih_cube(a, ("bulan",))}
    now = sum(per_bulan[b] for b in ("2026-04", "2026-05", "2026-06"))
    prev = sum(per_bulan[b] for b in ("2026-01", "2026-02", "2026-03"))
    assert k["nilai"] == pytest.approx(now)
    assert k["sebelumnya"] == pytest.approx(prev)
    assert k["perubahan_pct"] == pytest.approx((now - prev) / prev * 100)


def test_kpi_tanpa_periode_sebelumnya_tidak_error(mock_gold):
    k = kpi_nilai_transaksi(DuckDBAdapter(mock_gold), "2026-01", "2026-03")
    assert k["sebelumnya"] is None and k["perubahan_pct"] is None and k["nilai"] > 0


def test_volatilitas_tahunan():
    r = [0.01, -0.01, 0.01, -0.01]
    sd = math.sqrt(sum(x * x for x in r) / 3)
    assert volatilitas_tahunan(r) == pytest.approx(sd * math.sqrt(242) * 100)
    assert volatilitas_tahunan(r, T=252) == pytest.approx(sd * math.sqrt(252) * 100)


def test_var_historis_95():
    r = [i / 1000 for i in range(-100, 101)]  # -10% .. +10%
    assert var_historis(r, 0.95) == pytest.approx(9.0)
    assert var_historis([0.01, 0.02, 0.03], 0.95) == 0.0   # tak ada rugi -> 0, bukan negatif


def test_selisih_vs_ihsg():
    assert selisih_vs_ihsg(5.0, 3.5) == pytest.approx(1.5)
    assert selisih_vs_ihsg(-1.0, 2.0) == pytest.approx(-3.0)
