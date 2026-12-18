from app import ui

ui.kepala_halaman(
    "muat_gold",
    "Muat Data Gold",
    "Memuat berkas gold.duckdb baru tanpa memasang ulang aplikasi (khusus Administrator Sistem).",
    sumber_gold=["gold.duckdb"],
    rencana=["Unggah atau pilih berkas gold.duckdb baru", "Validasi struktur tabel sebelum dipakai", "Catat ke audit log"],
)
