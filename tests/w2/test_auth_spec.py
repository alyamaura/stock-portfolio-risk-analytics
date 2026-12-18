"""SPESIFIKASI login (R3.5). Tulis implementasi di app/auth_store.py sampai hijau.

Antarmuka yang diharapkan (nama harus persis agar tim tidak misscom):
    hash_password(pw) -> str                  # argon2id; ValueError bila < 15 karakter
    verifikasi_password(hash_, pw) -> bool
    class AkunTerkunci(Exception)
    class AuthStore(db_path)
        .buat_user(username, password, role) -> None   # ValueError bila role tak dikenal / password pendek
        .login(username, password, sekarang=None) -> dict | None
              # dict: {"id","username","role","provinsi"}; None bila gagal;
              # AkunTerkunci bila terkunci. `sekarang` (datetime) agar waktu bisa diuji.
        .sesi_valid(waktu_login, sekarang) -> bool     # timeout 30 menit
        .daftar_audit() -> list[dict]                  # minimal kunci: "peristiwa","username","waktu"
"""
import pytest

pytest.importorskip("app.auth_store")  # lewati sampai modul dibuat; hijau = spesifikasi terpenuhi

from datetime import datetime, timedelta

import pytest

from app import akses
from app.auth_store import AkunTerkunci, AuthStore, hash_password, verifikasi_password

PW = "kata-sandi-panjang-15+"
T0 = datetime(2026, 12, 14, 9, 0, 0)


@pytest.fixture()
def store(tmp_path):
    s = AuthStore(tmp_path / "auth.db")
    s.buat_user("alya", PW, akses.ADMIN)
    return s


def test_hash_adalah_argon2id_dan_bukan_plaintext():
    h = hash_password(PW)
    assert h.startswith("$argon2id$")
    assert PW not in h
    assert verifikasi_password(h, PW) is True
    assert verifikasi_password(h, PW + "x") is False


def test_password_kurang_15_karakter_ditolak():
    with pytest.raises(ValueError):
        hash_password("pendek123")


def test_role_tidak_dikenal_ditolak(tmp_path):
    s = AuthStore(tmp_path / "a.db")
    with pytest.raises(ValueError):
        s.buat_user("x", PW, "superuser")


def test_password_tidak_tersimpan_plaintext_di_berkas_db(tmp_path):
    s = AuthStore(tmp_path / "auth.db")
    s.buat_user("alya", PW, akses.ADMIN)
    assert PW.encode() not in (tmp_path / "auth.db").read_bytes()


def test_login_berhasil_mengembalikan_user(store):
    u = store.login("alya", PW, sekarang=T0)
    assert u["username"] == "alya" and u["role"] == akses.ADMIN


def test_login_gagal_mengembalikan_none(store):
    assert store.login("alya", "salah-salah-salah-salah", sekarang=T0) is None
    assert store.login("tidak-ada", PW, sekarang=T0) is None


def test_lima_gagal_mengunci_15_menit_walau_password_benar(store):
    for i in range(5):
        store.login("alya", "salah-salah-salah-salah", sekarang=T0 + timedelta(seconds=i))
    with pytest.raises(AkunTerkunci):
        store.login("alya", PW, sekarang=T0 + timedelta(minutes=5))
    # lewat 15 menit sejak kegagalan terakhir: terbuka lagi
    assert store.login("alya", PW, sekarang=T0 + timedelta(minutes=4, seconds=1) + timedelta(minutes=15)) is not None


def test_empat_gagal_belum_terkunci_dan_sukses_mereset_hitungan(store):
    for i in range(4):
        store.login("alya", "salah-salah-salah-salah", sekarang=T0 + timedelta(seconds=i))
    assert store.login("alya", PW, sekarang=T0 + timedelta(seconds=10)) is not None
    for i in range(4):  # hitungan dimulai dari nol lagi
        store.login("alya", "salah-salah-salah-salah", sekarang=T0 + timedelta(seconds=20 + i))
    assert store.login("alya", PW, sekarang=T0 + timedelta(seconds=40)) is not None


def test_timeout_sesi_30_menit(store):
    assert store.sesi_valid(T0, T0 + timedelta(minutes=29, seconds=59)) is True
    assert store.sesi_valid(T0, T0 + timedelta(minutes=30, seconds=1)) is False


def test_audit_mencatat_berhasil_gagal_dan_terkunci(store):
    store.login("alya", PW, sekarang=T0)
    store.login("alya", "salah-salah-salah-salah", sekarang=T0)
    peristiwa = [a["peristiwa"] for a in store.daftar_audit()]
    assert "login_ok" in peristiwa and "login_gagal" in peristiwa
    for a in store.daftar_audit():
        assert PW not in " ".join(map(str, a.values()))
