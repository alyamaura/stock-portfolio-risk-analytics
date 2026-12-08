from app import ui

ui.kepala_halaman(
    "simulator",
    "Simulator Portofolio",
    "Hitung risiko portofolio dari saham dan bobot pilihan.",
    sumber_gold=["gold_kovarians", "gold_risiko_saham", "gold_kinerja_saham", "fungsi efficient_frontier dan skor metode orisinal dari R2 (K8)"],
    rencana=[
        "Pilih saham dan bobot, atau unggah CSV komposisi (total bobot divalidasi)",
        "Return, volatilitas, VaR, CVaR, skor metode orisinal",
        "Posisi portofolio pada efficient frontier",
    ],
)
