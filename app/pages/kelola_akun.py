from app import ui

ui.kepala_halaman(
    "kelola_akun",
    "Kelola Akun",
    "Manajemen akun dan role (khusus Administrator Sistem).",
    sumber_gold=["auth.db: tabel app_users, app_roles"],
    rencana=["Tambah, nonaktifkan, dan reset akun", "Atur role dan provinsi (RM Cabang)"],
)
