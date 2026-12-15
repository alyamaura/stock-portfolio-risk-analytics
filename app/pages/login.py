"""Halaman login aplikasi."""

import streamlit as st

from app import auth, ui
from app.auth_store import AkunTerkunci


st.title("Login")
st.caption(ui.DISCLAIMER)

if st.session_state.pop("sesi_kedaluwarsa", False):
    st.warning("Sesi Anda telah berakhir. Silakan login kembali.")

if st.session_state.get("user") is not None:
    st.success("Anda sudah login.")
    st.stop()

with st.form("form_login"):
    username = st.text_input("Username")
    password = st.text_input("Password", type="password")
    submit = st.form_submit_button("Login", use_container_width=True)

if submit:
    if not username.strip() or not password:
        st.warning("Username dan password wajib diisi.")
    else:
        try:
            user = auth.auth_store().login(username.strip(), password)

            if user is None:
                st.error("Username atau password salah.")
            else:
                st.session_state["user"] = user
                from datetime import datetime
                st.session_state["waktu_login"] = datetime.now().isoformat()
                st.session_state.pop("sesi_kedaluwarsa", None)
                st.success("Login berhasil.")
                st.rerun()

        except AkunTerkunci:
            st.error(
                "Akun Anda terkunci sementara karena terlalu banyak "
                "percobaan login. Silakan coba kembali setelah 15 menit."
            )
