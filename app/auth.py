"""Autentikasi dan otorisasi (R3.5) - KERANGKA Progres 1.

Isi sekarang: require_role(), pengguna_aktif(), dan mode pengembangan.
Progres 2-4 menambah: login() dengan argon2id, SQLite auth.db (app_users,
app_roles, audit_log), penguncian akun, timeout sesi, wizard admin pertama.
Lokasi berkas mengikuti struktur repositori pada soal (app/auth.py).
"""
import os

import streamlit as st

from app import akses

SESI_TIMEOUT_DETIK = 30 * 60  # timeout sesi 30 menit (diterapkan di Progres 3)


def pengguna_dev():
    """Pengguna palsu HANYA untuk pengembangan lokal.

    Aktif bila APP_DEV_MODE=1. Role awal dari APP_DEV_ROLE (default administrator);
    role dapat diganti langsung lewat pilihan di sidebar (kunci sesi "dev_role").
    TIDAK boleh aktif di paket rilis. Dihapus setelah login selesai (Progres 2).
    """
    if os.environ.get("APP_DEV_MODE") != "1":
        return None
    role = os.environ.get("APP_DEV_ROLE") or akses.ADMIN
    try:
        pilihan = st.session_state.get("dev_role")
    except Exception:  # di luar eksekusi Streamlit (mis. pytest)
        pilihan = None
    if pilihan in akses.ROLES:
        role = pilihan
    if role not in akses.ROLES:
        return None
    return {
        "id": 0,
        "username": f"dev-{role}",
        "role": role,
        "provinsi": os.environ.get("APP_DEV_PROVINSI") or None,
    }


def pengguna_aktif():
    """Pengguna yang sedang login (st.session_state['user']) atau None."""
    return st.session_state.get("user") or pengguna_dev()


def require_role(*role_boleh):
    """Hentikan halaman bila pengguna belum login atau role tidak berwenang."""
    user = pengguna_aktif()
    if user is None or user["role"] not in role_boleh:
        st.error("Anda tidak punya akses ke halaman ini.")
        st.stop()
