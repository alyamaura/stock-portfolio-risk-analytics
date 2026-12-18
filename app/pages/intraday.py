from app import ui

ui.kepala_halaman(
    "intraday",
    "Pemantauan Intraday",
    "Bar streaming, harga intraday, dan tanda anomali.",
    sumber_gold=["bar intraday 1 dan 5 menit (usulan, K7)", "anomali intraday (usulan, K7)", "log streaming (usulan, K7)"],
    rencana=[
        "Bar streaming dan harga intraday per saham",
        "Tanda anomali harga-volume",
        "Status event dan waktu pembaruan",
        "Tandai anomali sudah ditinjau (khusus Petugas Kepatuhan)",
    ],
)
