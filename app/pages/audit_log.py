from app import ui

ui.kepala_halaman(
    "audit_log",
    "Audit Log",
    "Riwayat login, ekspor, perubahan ambang, pengelolaan akun, dan pemuatan Gold.",
    sumber_gold=["auth.db: tabel audit_log (SQLite lokal)"],
    rencana=["Tabel audit dengan filter", "Ekspor audit (Administrator dan Petugas Kepatuhan)", "Tidak ada aksi hapus untuk role mana pun"],
)
