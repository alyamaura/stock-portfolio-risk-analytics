from app import ui

ui.kepala_halaman(
    "risiko",
    "Risiko",
    "Profil risiko saham: beta, Sharpe Ratio, VaR dan CVaR, drawdown.",
    sumber_gold=["gold_risiko_saham", "gold_kovarians", "gold_kinerja_saham"],
    rencana=[
        "Scatter risiko-return",
        "Heatmap korelasi (dihitung dari kovarians)",
        "Drawdown, beta, Sharpe Ratio, VaR dan CVaR",
        "Ambang risiko (hanya Manajer Risiko yang dapat mengubah)",
    ],
)
