"""Wizard pembuatan akun administrator pertama."""

import sys
from pathlib import Path
from getpass import getpass
import sqlite3

ROOT = Path(__file__).resolve().parent.parent

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import akses
from app.auth import AUTH_DB_PATH, auth_store


def main():
    store = auth_store()

    with sqlite3.connect(AUTH_DB_PATH) as conn:
        jumlah_admin = conn.execute(
            "SELECT COUNT(*) FROM app_users WHERE role = ?",
            (akses.ADMIN,),
        ).fetchone()[0]

    if jumlah_admin > 0:
        print("Akun administrator sudah tersedia.")
        return

    print("=== Pembuatan Administrator Pertama ===")

    username = input("Username administrator: ").strip()

    if not username:
        print("Username tidak boleh kosong.")
        return

    password = getpass("Password (minimal 15 karakter): ")
    konfirmasi = getpass("Ulangi password: ")

    if password != konfirmasi:
        print("Password dan konfirmasi tidak sama.")
        return

    try:
        store.buat_user(username, password, akses.ADMIN)
        print(f"Akun administrator '{username}' berhasil dibuat.")

    except ValueError as e:
        print(f"Gagal membuat akun: {e}")

    except sqlite3.IntegrityError:
        print("Username sudah digunakan.")


if __name__ == "__main__":
    main()
