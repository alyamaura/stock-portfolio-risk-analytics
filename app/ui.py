"""Komponen antarmuka bersama (R3)."""
import streamlit as st

from app import akses, auth

DISCLAIMER = "Data sintetis, bukan rekomendasi investasi."


def kepala_halaman(halaman_id, judul, deskripsi, sumber_gold=(), rencana=()):
    """Kepala standar setiap halaman: cek role, judul, disclaimer, rangka halaman.

    require_role dipanggil di sini sehingga setiap halaman terlindungi walau
    diakses lewat URL langsung.
    """
    auth.require_role(*akses.role_untuk_halaman(halaman_id))
    role = auth.pengguna_aktif()["role"]
    level = akses.level_halaman(role, halaman_id)

    st.title(judul)
    st.caption(DISCLAIMER)
    if level == akses.LIHAT:
        st.info("Akses hanya-lihat untuk peran Anda.")
    elif level == akses.PROVINSI:
        st.info("Data dibatasi pada provinsi cabang Anda.")
    st.write(deskripsi)

    with st.expander("Rangka halaman (belum diimplementasikan)", expanded=True):
        if rencana:
            st.markdown("**Komponen yang direncanakan**")
            st.markdown("\n".join(f"- {r}" for r in rencana))
        if sumber_gold:
            st.markdown("**Sumber data (usulan, final mengikuti docs/kontrak_gold.md)**")
            st.markdown("\n".join(f"- `{s}`" for s in sumber_gold))
