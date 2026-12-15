"""Penyimpanan akun, autentikasi, dan audit login (R3.5)."""

import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

from argon2 import PasswordHasher
from argon2.exceptions import (
    InvalidHashError,
    VerificationError,
    VerifyMismatchError,
)

from app import akses


# Konfigurasi autentikasi
BATAS_GAGAL_LOGIN = 5
DURASI_KUNCI = timedelta(minutes=15)
SESI_TIMEOUT = timedelta(minutes=30)
ARGON2 = PasswordHasher()


class AkunTerkunci(Exception):
    """Dilempar ketika akun masih berada dalam masa penguncian."""


def _sekarang(nilai=None):
    return nilai if nilai is not None else datetime.now()


def hash_password(pw):
    """Menghasilkan hash Argon2id. Password minimal 15 karakter."""
    if not isinstance(pw, str) or len(pw) < 15:
        raise ValueError("Password minimal harus 15 karakter.")
    return ARGON2.hash(pw)


def verifikasi_password(hash_, pw):
    """Memeriksa password terhadap hash Argon2id."""
    try:
        return ARGON2.verify(hash_, pw)
    except (VerifyMismatchError, VerificationError, InvalidHashError, TypeError):
        return False


class AuthStore:
    """Mengelola akun, proses login, penguncian, dan audit menggunakan SQLite."""

    def __init__(self, db_path):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._inisialisasi_db()

    def _koneksi(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _inisialisasi_db(self):
        with self._koneksi() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS app_roles (
                    role TEXT PRIMARY KEY
                )
            """)

            conn.execute("""
                CREATE TABLE IF NOT EXISTS app_users (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT NOT NULL UNIQUE,
                    password_hash TEXT NOT NULL,
                    role TEXT NOT NULL,
                    provinsi TEXT,
                    gagal_login INTEGER NOT NULL DEFAULT 0,
                    terkunci_sampai TEXT,
                    FOREIGN KEY (role) REFERENCES app_roles(role)
                )
            """)

            conn.execute("""
                CREATE TABLE IF NOT EXISTS audit_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    peristiwa TEXT NOT NULL,
                    username TEXT NOT NULL,
                    waktu TEXT NOT NULL
                )
            """)

            for role in akses.ROLES:
                conn.execute(
                    "INSERT OR IGNORE INTO app_roles (role) VALUES (?)",
                    (role,),
                )

    def _catat_audit(self, conn, peristiwa, username, waktu):
        conn.execute(
            """
            INSERT INTO audit_log (peristiwa, username, waktu)
            VALUES (?, ?, ?)
            """,
            (peristiwa, username, waktu.isoformat()),
        )

    def buat_user(self, username, password, role):
        """Membuat akun baru dengan password yang sudah di-hash."""
        if role not in akses.ROLES:
            raise ValueError("Role tidak dikenal.")

        password_hash = hash_password(password)

        with self._koneksi() as conn:
            conn.execute(
                """
                INSERT INTO app_users (username, password_hash, role)
                VALUES (?, ?, ?)
                """,
                (username, password_hash, role),
            )

    def login(self, username, password, sekarang=None):
        """Memverifikasi login dan mengembalikan data pengguna jika berhasil."""
        waktu = _sekarang(sekarang)

        with self._koneksi() as conn:
            user = conn.execute(
                "SELECT * FROM app_users WHERE username = ?",
                (username,),
            ).fetchone()

            if user is None:
                self._catat_audit(conn, "login_gagal", username, waktu)
                return None

            terkunci_sampai = user["terkunci_sampai"]

            if terkunci_sampai:
                batas_waktu = datetime.fromisoformat(terkunci_sampai)

                if waktu < batas_waktu:
                    self._catat_audit(conn, "akun_terkunci", username, waktu)
                    conn.commit()
                    raise AkunTerkunci("Akun masih terkunci.")

                # Masa penguncian sudah berakhir.
                conn.execute(
                    """
                    UPDATE app_users
                    SET gagal_login = 0, terkunci_sampai = NULL
                    WHERE id = ?
                    """,
                    (user["id"],),
                )
                user = conn.execute(
                    "SELECT * FROM app_users WHERE id = ?",
                    (user["id"],),
                ).fetchone()

            if not verifikasi_password(user["password_hash"], password):
                jumlah_gagal = user["gagal_login"] + 1
                waktu_kunci = None

                if jumlah_gagal >= BATAS_GAGAL_LOGIN:
                    waktu_kunci = (waktu + DURASI_KUNCI).isoformat()

                conn.execute(
                    """
                    UPDATE app_users
                    SET gagal_login = ?, terkunci_sampai = ?
                    WHERE id = ?
                    """,
                    (jumlah_gagal, waktu_kunci, user["id"]),
                )

                self._catat_audit(conn, "login_gagal", username, waktu)

                if waktu_kunci is not None:
                    self._catat_audit(conn, "akun_terkunci", username, waktu)

                return None

            # Login berhasil: reset penghitung kegagalan.
            conn.execute(
                """
                UPDATE app_users
                SET gagal_login = 0, terkunci_sampai = NULL
                WHERE id = ?
                """,
                (user["id"],),
            )

            self._catat_audit(conn, "login_ok", username, waktu)

            return {
                "id": user["id"],
                "username": user["username"],
                "role": user["role"],
                "provinsi": user["provinsi"],
            }

    def sesi_valid(self, waktu_login, sekarang):
        """Memeriksa apakah sesi masih berlaku dalam batas 30 menit."""
        if isinstance(waktu_login, str):
            waktu_login = datetime.fromisoformat(waktu_login)

        if isinstance(sekarang, str):
            sekarang = datetime.fromisoformat(sekarang)

        selisih = sekarang - waktu_login
        return timedelta(0) <= selisih <= SESI_TIMEOUT

    def daftar_audit(self):
        """Mengambil seluruh catatan audit berdasarkan urutan waktu."""
        with self._koneksi() as conn:
            rows = conn.execute(
                """
                SELECT peristiwa, username, waktu
                FROM audit_log
                ORDER BY id
                """
            ).fetchall()

        return [dict(row) for row in rows]
