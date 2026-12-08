from app import ui

ui.kepala_halaman(
    "ringkasan",
    "Ringkasan",
    "Enam KPI utama dengan pembanding periode sebelumnya yang sama panjang.",
    sumber_gold=["gold_cube_transaksi (dipilih lewat pilih_cube)", "gold_rollup_wilayah (RM Cabang)", "gold_metadata"],
    rencana=[
        "Filter: periode (bulan), sektor, profil risiko",
        "6 KPI: nilai transaksi, investor aktif, return portofolio, selisih vs IHSG, volatilitas, VaR 95%",
        "Tren nilai transaksi per bulan dan komposisi per sektor",
    ],
)
