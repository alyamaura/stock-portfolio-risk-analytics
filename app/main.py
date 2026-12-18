"""Entrypoint aplikasi stock-portfolio-risk-analytics (R3)."""

import sys
from pathlib import Path

_ROOT = str(Path(__file__).resolve().parent.parent)

if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import streamlit as st

from app import akses, auth


st.set_page_config(
    page_title="Stock Portfolio Risk Analytics",
    layout="wide",
)

dev_user = auth.pengguna_dev()

if dev_user is not None:
    role_pilihan = st.sidebar.selectbox(
        "Mode pengembangan — role",
        options=akses.ROLES,
        format_func=lambda role: akses.LABEL_ROLE[role],
        index=akses.ROLES.index(dev_user["role"]),
        key="dev_role",
    )
    user = {**dev_user, "role": role_pilihan}
else:
    user = auth.pengguna_aktif()

if user is None:
    pg = st.navigation([
        st.Page("pages/login.py", title="Login", default=True)
    ])
else:
    bagian = {}

    for h in akses.halaman_boleh(user["role"]):
        judul, berkas, kelompok = akses.HALAMAN[h]

        bagian.setdefault(kelompok, []).append(
            st.Page(
                berkas,
                title=judul,
                url_path=h,
                default=(h == "ringkasan"),
            )
        )

    pg = st.navigation(bagian)

    st.sidebar.markdown(
        f"**{user['username']}**  \n{akses.LABEL_ROLE[user['role']]}"
    )

    if akses.batasi_provinsi(user["role"]) and user.get("provinsi"):
        st.sidebar.caption(f"Provinsi: {user['provinsi']}")

    if st.sidebar.button("Logout"):
        auth.logout()
        st.rerun()

pg.run()
