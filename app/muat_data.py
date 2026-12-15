
"""Fungsi pemuatan data Gold dengan cache Streamlit."""

import logging
from pathlib import Path

import streamlit as st

from app.data import (
    DuckDBAdapter,
    GoldTidakDitemukan,
    GoldTidakDapatDiakses,
)


# --------------------------------------------------
# Konfigurasi logging
# --------------------------------------------------

LOG_APLIKASI = Path("logs/app.log")


# --------------------------------------------------
# Penanganan error pemuatan data
# --------------------------------------------------

def tampilkan_galat_data(error, halaman):
    """Menampilkan pesan error yang aman dan mencatat detail internal."""

    if isinstance(error, GoldTidakDitemukan):
        st.warning(
            "Data Gold belum ditemukan. Pastikan database sudah tersedia "
            "dan coba muat ulang aplikasi."
        )

    elif isinstance(error, GoldTidakDapatDiakses):
        st.error(
            "Database Gold tidak dapat diakses. "
            "Silakan muat ulang aplikasi. Jika masalah berlanjut, "
            "hubungi administrator."
        )

    else:
        st.error(
            "Terjadi kesalahan saat memuat data. "
            "Silakan coba muat ulang aplikasi."
        )

        logger = logging.getLogger("app.muat_data")
        logger.setLevel(logging.ERROR)
        logger.propagate = False

        handler = None

        try:
            LOG_APLIKASI.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            handler = logging.FileHandler(
                LOG_APLIKASI,
                encoding="utf-8",
            )

            handler.setFormatter(
                logging.Formatter(
                    "%(asctime)s - %(levelname)s - %(message)s"
                )
            )

            logger.addHandler(handler)

            logger.error(
                "Gagal memuat data Gold pada halaman %s.",
                halaman,
                exc_info=error,
            )

        except Exception:
            # Kegagalan logging tidak boleh menutupi error utama.
            pass

        finally:
            if handler is not None:
                try:
                    logger.removeHandler(handler)
                except Exception:
                    pass

                try:
                    handler.close()
                except Exception:
                    pass

    st.stop()


# --------------------------------------------------
# Adapter database Gold
# --------------------------------------------------

@st.cache_resource
def _get_adapter_cached(
    path: str,
    ukuran_file: int,
    waktu_modifikasi_ns: int,
):
    """Membuat adapter baru ketika identitas file database berubah."""
    return DuckDBAdapter(path)


def get_adapter(path: str):
    """Mengambil adapter berdasarkan identitas file database."""
    path_absolut = Path(path).resolve()

    if not path_absolut.is_file():
        return DuckDBAdapter(path_absolut)

    stat = path_absolut.stat()

    return _get_adapter_cached(
        str(path_absolut),
        stat.st_size,
        stat.st_mtime_ns,
    )


# --------------------------------------------------
# Pengambilan tabel Gold
# --------------------------------------------------

@st.cache_data
def get_tabel(path: str, nama: str, kolom=None, filter=None, versi=None):
    """Mengambil tabel Gold dengan cache berdasarkan versi data."""
    adapter = get_adapter(path)

    return adapter.ambil_tabel(
        nama=nama,
        kolom=kolom,
        filter=filter,
    )


# --------------------------------------------------
# Pengambilan cube Gold
# --------------------------------------------------

@st.cache_data
def get_cube(
    path: str,
    versi: str,
    rinci=(),
    bulan_awal=None,
    bulan_akhir=None,
):
    """Mengambil agregasi cube dengan cache berdasarkan versi Gold."""
    from app.cube import pilih_cube

    adapter = get_adapter(path)

    return pilih_cube(
        adapter,
        rinci=rinci,
        bulan_awal=bulan_awal,
        bulan_akhir=bulan_akhir,
    )
