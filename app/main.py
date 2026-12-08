"""Entrypoint aplikasi stock-portfolio-risk-analytics (R3).

Jalankan dari akar repositori:
    streamlit run app/main.py

Navigasi hanya mendaftarkan halaman yang boleh dibuka role pengguna
(app/akses.py). Halaman yang tidak didaftarkan tidak bisa dibuka lewat URL.
"""
import os
import sys
from pathlib import Path

# agar `from app import ...` bekerja lewat `streamlit run` maupun paket PyInstaller
_ROOT = str(Path(__file__).resolve().parent.parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import streamlit as st  # noqa: E402

from app import akses, auth  # noqa: E402

st.set_page_config(page_title="Stock Portfolio Risk Analytics", layout="wide")

user = auth.pengguna_aktif()

if os.environ.get("APP_DEV_MODE") == "1" and user is not None and st.session_state.get("user") is None:
    # hanya pengembangan: ganti role langsung untuk demo navigasi per role
    _awal = os.environ.get("APP_DEV_ROLE")
    st.sidebar.selectbox(
        "Role (mode pengembangan)",
        akses.ROLES,
        index=akses.ROLES.index(_awal if _awal in akses.ROLES else akses.ADMIN),
        format_func=lambda r: akses.LABEL_ROLE[r],
        key="dev_role",
    )

if user is None:
    pg = st.navigation([st.Page("pages/login.py", title="Login", default=True)])
else:
    bagian = {}
    for h in akses.halaman_boleh(user["role"]):
        judul, berkas, kelompok = akses.HALAMAN[h]
        bagian.setdefault(kelompok, []).append(
            st.Page(berkas, title=judul, url_path=h, default=(h == "ringkasan"))
        )
    pg = st.navigation(bagian)

    st.sidebar.markdown(f"**{user['username']}**  \n{akses.LABEL_ROLE[user['role']]}")
    if akses.batasi_provinsi(user["role"]) and user.get("provinsi"):
        st.sidebar.caption(f"Provinsi: {user['provinsi']}")
    if st.session_state.get("user") is not None:
        if st.sidebar.button("Logout"):
            st.session_state.pop("user", None)
            st.rerun()
    else:
        st.sidebar.warning("MODE PENGEMBANGAN (APP_DEV_MODE)")

pg.run()
