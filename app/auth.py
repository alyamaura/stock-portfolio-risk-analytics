"""Autentikasi dan otorisasi aplikasi R3.5."""

import os
from datetime import datetime
from pathlib import Path

import streamlit as st

from app import akses
from app.auth_store import AuthStore


SESI_TIMEOUT_DETIK = 30 * 60

ROOT = Path(__file__).resolve().parent.parent
AUTH_DB_PATH = ROOT / "auth.db"


def auth_store():
    """Membuat koneksi pengelola autentikasi."""
    return AuthStore(AUTH_DB_PATH)


def pengguna_aktif():
    """Mengembalikan pengguna yang sedang login jika sesinya masih valid."""

    # Mode development: gunakan role yang dipilih melalui sidebar.
    dev_user = pengguna_dev()

    if dev_user is not None:
        role = st.session_state.get("dev_role", dev_user["role"])

        if role not in akses.ROLES:
            role = dev_user["role"]

        return {**dev_user, "role": role}

    user = st.session_state.get("user")

    if user is None:
        return None

    waktu_login = st.session_state.get("waktu_login")

    if waktu_login is None or not auth_store().sesi_valid(
        waktu_login, datetime.now()
    ):
        st.session_state.pop("user", None)
        st.session_state.pop("waktu_login", None)
        st.session_state["sesi_kedaluwarsa"] = True
        return None

    return user


def logout():
    """Menghapus informasi sesi pengguna."""
    st.session_state.pop("user", None)
    st.session_state.pop("waktu_login", None)


def require_role(*role_boleh):
    """Menghentikan halaman bila pengguna belum login atau tidak berwenang."""
    user = pengguna_aktif()

    if user is None or user["role"] not in role_boleh:
        st.error("Anda tidak punya akses ke halaman ini.")
        st.stop()


def pengguna_dev():
    """Mengembalikan pengguna simulasi jika mode development aktif."""
    if os.getenv("APP_DEV_MODE") != "1":
        return None

    role = os.getenv("APP_DEV_ROLE", akses.ADMIN)

    if role not in akses.ROLES:
        return None

    return {
        "id": 0,
        "username": "developer",
        "role": role,
        "provinsi": None,
    }
