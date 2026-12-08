from app import ui

ui.kepala_halaman(
    "kinerja_saham",
    "Kinerja Saham",
    "Pergerakan harga dan kinerja per saham.",
    sumber_gold=["gold_kinerja_saham", "gold_risiko_saham"],
    rencana=[
        "Candlestick dengan Moving Average 20 dan 50 hari",
        "Treemap saham per sektor",
        "Return dan volatilitas per saham",
    ],
)
