from app import ui

ui.kepala_halaman(
    "perilaku_investor",
    "Perilaku Investor",
    "Pola aktivitas transaksi investor.",
    sumber_gold=["gold_cube_transaksi", "gold_rollup_wilayah", "tabel aktivitas jam x hari (usulan, K5)", "ringkasan sebaran return (usulan, K6)"],
    rencana=[
        "Heatmap aktivitas investor berdasarkan jam x hari",
        "Box plot return",
        "Analisis transaksi berdasarkan profil risiko",
    ],
)
