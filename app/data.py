
"""Adapter pembacaan data Gold."""

import logging
import re
import time
from abc import ABC, abstractmethod
from pathlib import Path

import duckdb


def _kutip(nama: str) -> str:
    """Mengutip identifier SQL dan mengamankan tanda kutip ganda."""
    return '"' + nama.replace('"', '""') + '"'


class GoldTidakDitemukan(Exception):
    """Dilempar ketika file database Gold tidak ditemukan."""


class GoldTidakDapatDiakses(Exception):
    """Dilempar ketika koneksi database Gold gagal dibuka."""


class TabelTidakAda(Exception):
    """Dilempar ketika tabel Gold tidak ditemukan atau tidak diizinkan."""


class GoldAdapter(ABC):
    """Kelas dasar abstrak untuk adapter Gold."""

    @abstractmethod
    def versi(self) -> str:
        raise NotImplementedError

    @abstractmethod
    def ambil_tabel(self, nama, kolom=None, filter=None) -> list[dict]:
        raise NotImplementedError


class DuckDBAdapter(GoldAdapter):
    """Adapter pembacaan database Gold menggunakan koneksi singkat."""

    def __init__(self, path, log_path="logs/app.log"):
        self.path = Path(path)
        self.log_path = Path(log_path)

        if not self.path.is_file():
            self._catat_log(
                "Database Gold tidak ditemukan: %s", self.path
            )
            raise GoldTidakDitemukan(
                f"Database Gold tidak ditemukan pada path: {self.path}"
            )

    def _catat_log(self, pesan, *args, exc_info=False):
        """Menulis log tanpa mempertahankan file handler terbuka."""
        handler = None
        logger = None

        try:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)

            handler = logging.FileHandler(
                self.log_path,
                encoding="utf-8",
            )
            logger = logging.Logger("duckdb_adapter", level=logging.ERROR)
            logger.propagate = False
            logger.addHandler(handler)

            handler.setFormatter(
                logging.Formatter(
                    "%(asctime)s %(levelname)s %(message)s"
                )
            )
            logger.error(pesan, *args, exc_info=exc_info)

        except Exception:
            # Kegagalan logging tidak boleh mengganti exception utama.
            pass

        finally:
            if handler is not None:
                try:
                    if logger is not None:
                        logger.removeHandler(handler)
                except Exception:
                    pass
                finally:
                    try:
                        handler.close()
                    except Exception:
                        pass

    def _buka_koneksi(self):
        """Membuka koneksi read-only dengan satu kali percobaan ulang."""
        error_terakhir = None

        for percobaan in range(2):
            try:
                return duckdb.connect(
                    str(self.path),
                    read_only=True,
                )

            except Exception as error:
                error_terakhir = error

                self._catat_log(
                    "Gagal membuka database Gold (percobaan %s/2): %s",
                    percobaan + 1,
                    self.path,
                    exc_info=True,
                )

                if not self.path.is_file():
                    raise GoldTidakDitemukan(
                        "Database Gold tidak ditemukan. "
                        "Silakan periksa kembali ketersediaan data."
                    ) from error

                if percobaan == 0:
                    time.sleep(0.2)

        raise GoldTidakDapatDiakses(
            "Database Gold sedang tidak dapat diakses. "
            "Silakan coba muat ulang halaman."
        ) from error_terakhir

    def _versi_fallback(self) -> str:
        """Menghasilkan versi berdasarkan mtime jika metadata tidak tersedia."""
        try:
            return f"mtime:{self.path.stat().st_mtime_ns}"

        except OSError:
            self._catat_log(
                "Gagal membaca waktu modifikasi database Gold: %s",
                self.path,
                exc_info=True,
            )
            return f"mtime:tidak-tersedia:{self.path}"

    def versi(self) -> str:
        """Mengembalikan loaded_at terbaru atau fallback mtime."""
        conn = self._buka_koneksi()

        try:
            tabel_tersedia = {
                row[0]
                for row in conn.execute("SHOW TABLES").fetchall()
            }

            if "gold_metadata" not in tabel_tersedia:
                return self._versi_fallback()

            struktur = conn.execute(
                f"DESCRIBE {_kutip('gold_metadata')}"
            ).fetchall()

            kolom_tersedia = {row[0] for row in struktur}

            if "loaded_at" not in kolom_tersedia:
                return self._versi_fallback()

            hasil = conn.execute(
                f"""
                SELECT MAX({_kutip("loaded_at")})
                FROM {_kutip("gold_metadata")}
                WHERE {_kutip("loaded_at")} IS NOT NULL
                """
            ).fetchone()

            if hasil is None or hasil[0] is None:
                return self._versi_fallback()

            return str(hasil[0])

        finally:
            conn.close()

    def ambil_tabel(self, nama, kolom=None, filter=None) -> list[dict]:
        """Mengambil data tabel Gold dengan filter opsional."""

        # Validasi nama tabel: hanya tabel dengan prefix gold_.
        if not isinstance(nama, str) or not re.fullmatch(
            r"gold_[A-Za-z0-9_]+", nama
        ):
            raise TabelTidakAda(f"Nama tabel tidak valid: {nama}")

        conn = self._buka_koneksi()

        try:
            tabel_tersedia = {
                row[0]
                for row in conn.execute("SHOW TABLES").fetchall()
            }

            if nama not in tabel_tersedia:
                raise TabelTidakAda(
                    f"Tabel Gold tidak ditemukan: {nama}"
                )

            # Ambil struktur kolom tabel.
            struktur = conn.execute(
                f"DESCRIBE {_kutip(nama)}"
            ).fetchall()

            kolom_tersedia = [row[0] for row in struktur]

            # Validasi kolom yang diminta.
            if kolom is None:
                kolom_pakai = kolom_tersedia

            else:
                if not isinstance(kolom, (list, tuple)) or not kolom:
                    raise ValueError(
                        "Kolom harus berupa list atau tuple yang tidak kosong."
                    )

                if not all(
                    isinstance(k, str)
                    and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", k)
                    and k in kolom_tersedia
                    for k in kolom
                ):
                    raise ValueError(
                        "Terdapat kolom yang tidak tersedia atau tidak valid."
                    )

                kolom_pakai = list(kolom)

            # Susun query menggunakan identifier yang sudah di-escape.
            daftar_kolom = ", ".join(
                _kutip(k) for k in kolom_pakai
            )

            sql = (
                f"SELECT {daftar_kolom} "
                f"FROM {_kutip(nama)}"
            )
            parameter = []

            # Filter menggunakan parameter agar nilai tidak disisipkan
            # langsung ke dalam query SQL.
            if filter is not None:
                if not isinstance(filter, dict):
                    raise ValueError(
                        "Filter harus berupa dictionary."
                    )

                kondisi = []

                for k, v in filter.items():
                    if (
                        not isinstance(k, str)
                        or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", k)
                        or k not in kolom_tersedia
                    ):
                        raise ValueError(
                            f"Kolom filter tidak tersedia atau tidak valid: {k}"
                        )

                    kondisi.append(f"{_kutip(k)} = ?")
                    parameter.append(v)

                if kondisi:
                    sql += " WHERE " + " AND ".join(kondisi)

            hasil = conn.execute(sql, parameter).fetchall()

            return [
                dict(zip(kolom_pakai, baris))
                for baris in hasil
            ]

        finally:
            conn.close()


class PostgresAdapter(GoldAdapter):
    """Kerangka adapter untuk PostgreSQL."""

    def __init__(self, *args, **kwargs):
        pass

    def versi(self) -> str:
        raise NotImplementedError

    def ambil_tabel(self, nama, kolom=None, filter=None) -> list[dict]:
        raise NotImplementedError
