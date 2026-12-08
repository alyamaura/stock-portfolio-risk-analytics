from app import ui

ui.kepala_halaman(
    "pipeline",
    "Pipeline & Kualitas Data",
    "Kesehatan pipeline dan kualitas data.",
    sumber_gold=["gold_data_quality", "gold_metadata", "log streaming (usulan, K7)"],
    rencana=[
        "Jumlah baris Bronze, Silver, dan Gold",
        "Data rejected per aturan dan persentase data valid",
        "Log pipeline, durasi proses, status streaming",
    ],
)
