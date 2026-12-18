"""Uji matriks hak akses dan kerangka navigasi (R3).

EXPECTED adalah salinan independen matriks pada soal (R3.5) supaya perubahan
tidak sengaja pada app/akses.py langsung terdeteksi.
"""
from pathlib import Path

import pytest

from app import akses, auth

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "app"

A, M, N, K, R = akses.ADMIN, akses.MANAJER, akses.ANALIS, akses.KEPATUHAN, akses.RM

# halaman -> {role: level} menurut matriks soal; role yang tidak ada = tidak boleh
EXPECTED_HALAMAN = {
    "ringkasan": {A: "penuh", M: "penuh", N: "penuh", K: "penuh", R: "provinsi_sendiri"},
    "kinerja_saham": {A: "penuh", M: "penuh", N: "penuh"},
    "risiko": {A: "penuh", M: "penuh", N: "penuh"},
    "perilaku_investor": {A: "penuh", M: "penuh", N: "penuh", R: "provinsi_sendiri"},
    "intraday": {A: "penuh", M: "penuh", N: "lihat", K: "penuh"},
    "simulator": {A: "penuh", M: "penuh", N: "penuh"},
    "pipeline": {A: "penuh", M: "lihat", N: "lihat", K: "lihat"},
    "audit_log": {A: "penuh", K: "penuh"},
    "kelola_akun": {A: "penuh"},
    "muat_gold": {A: "penuh"},
}

EXPECTED_AKSI = {
    "tandai_anomali": {K},
    "ubah_ambang_risiko": {M},
    "ekspor_csv_png": {A, M, N},
    "ekspor_audit": {A, K},
    "muat_gold_baru": {A},
    "kelola_akun": {A},
    "baca_audit_log": {A, K},
    "hapus_audit_log": set(),
}


def test_lima_role():
    assert set(akses.ROLES) == {A, M, N, K, R}
    assert set(akses.LABEL_ROLE) == set(akses.ROLES)


@pytest.mark.parametrize("halaman,peta", EXPECTED_HALAMAN.items())
def test_akses_halaman_sesuai_matriks(halaman, peta):
    assert akses.AKSES_HALAMAN[halaman] == peta
    for role in akses.ROLES:
        assert akses.level_halaman(role, halaman) == peta.get(role)
        assert (halaman in akses.halaman_boleh(role)) == (role in peta)


@pytest.mark.parametrize("aksi,roles", EXPECTED_AKSI.items())
def test_aksi_sesuai_matriks(aksi, roles):
    for role in akses.ROLES:
        assert akses.boleh(role, aksi) == (role in roles)


def test_semua_role_bisa_ganti_password_dan_akun_saya():
    for role in akses.ROLES:
        assert akses.boleh(role, "ganti_password_sendiri")
        assert "akun_saya" in akses.halaman_boleh(role)


def test_tidak_ada_role_boleh_hapus_audit_log():
    assert not any(akses.boleh(r, "hapus_audit_log") for r in akses.ROLES)


def test_aksi_tak_dikenal_ditolak():
    assert not akses.boleh(A, "aksi_yang_tidak_ada")


def test_hanya_rm_cabang_dibatasi_provinsi():
    assert [r for r in akses.ROLES if akses.batasi_provinsi(r)] == [R]


def test_setiap_role_punya_ringkasan_sebagai_halaman_default():
    for role in akses.ROLES:
        assert "ringkasan" in akses.halaman_boleh(role)


def test_berkas_halaman_ada_dan_tidak_ada_yatim():
    terdaftar = {Path(berkas).name for _, berkas, _ in akses.HALAMAN.values()}
    for _, berkas, _ in akses.HALAMAN.values():
        assert (APP / berkas).is_file(), f"berkas halaman hilang: {berkas}"
    ada = {p.name for p in (APP / "pages").glob("*.py")}
    assert ada - terdaftar == {"login.py"}, "halaman belum didaftarkan di akses.HALAMAN"


def test_setiap_halaman_memanggil_kepala_halaman_atau_disclaimer():
    for _, berkas, _ in akses.HALAMAN.values():
        isi = (APP / berkas).read_text(encoding="utf-8")
        assert "ui.kepala_halaman(" in isi, f"{berkas} tidak memakai require_role/disclaimer"


def test_pengguna_dev_nonaktif_secara_default(monkeypatch):
    monkeypatch.delenv("APP_DEV_MODE", raising=False)
    monkeypatch.setenv("APP_DEV_ROLE", A)
    assert auth.pengguna_dev() is None


def test_pengguna_dev_menolak_role_tak_valid(monkeypatch):
    monkeypatch.setenv("APP_DEV_MODE", "1")
    monkeypatch.setenv("APP_DEV_ROLE", "superuser")
    assert auth.pengguna_dev() is None


def test_pengguna_dev_aktif_dengan_role_valid(monkeypatch):
    monkeypatch.setenv("APP_DEV_MODE", "1")
    monkeypatch.setenv("APP_DEV_ROLE", K)
    assert auth.pengguna_dev()["role"] == K


def test_pengguna_dev_default_administrator(monkeypatch):
    monkeypatch.setenv("APP_DEV_MODE", "1")
    monkeypatch.delenv("APP_DEV_ROLE", raising=False)
    assert auth.pengguna_dev()["role"] == A


def test_ganti_role_dev_lewat_sidebar(monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("APP_DEV_MODE", "1")
    monkeypatch.setenv("APP_DEV_ROLE", A)
    at = AppTest.from_file(str(APP / "main.py"), default_timeout=30).run()
    assert not at.exception
    assert not any("provinsi cabang" in i.value for i in at.info)

    at.sidebar.selectbox(key="dev_role").select(R).run()
    assert not at.exception
    assert any("provinsi cabang" in i.value for i in at.info)
    assert at.title[0].value == "Ringkasan"


def test_tanpa_mode_dev_hanya_halaman_login(monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.delenv("APP_DEV_MODE", raising=False)
    at = AppTest.from_file(str(APP / "main.py"), default_timeout=30).run()
    assert not at.exception
    assert at.title[0].value == "Login"
    assert len(at.sidebar.selectbox) == 0
