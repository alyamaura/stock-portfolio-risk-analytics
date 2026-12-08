from app import ui

ui.kepala_halaman(
    "akun_saya",
    "Akun Saya",
    "Ganti password sendiri dan informasi akun.",
    sumber_gold=["auth.db: tabel app_users"],
    rencana=["Ganti password (aturan NIST SP 800-63B-4)", "Informasi role dan provinsi"],
)
