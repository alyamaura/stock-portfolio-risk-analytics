"""
Generator Data Fixture Silver (Mini Dataset) untuk Pengembangan & Pengujian Gold Layer.
Menghasilkan data Parquet di data/fixtures/silver/ sesuai skema Silver D1.
"""

from pathlib import Path
from datetime import datetime, timedelta
import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_SILVER_DIR = PROJECT_ROOT / "data" / "fixtures" / "silver"


def generate_silver_fixtures(seed: int = 42) -> Path:
    rng = np.random.default_rng(seed)
    FIXTURE_SILVER_DIR.mkdir(parents=True, exist_ok=True)
    now_ts = datetime.now()

    # 1. silver_emiten (10 emiten lintas 5 sektor)
    emiten_data = [
        ("BBCA", "Bank Central Asia Tbk", "Keuangan"),
        ("BBRI", "Bank Rakyat Indonesia Tbk", "Keuangan"),
        ("BMRI", "Bank Mandiri Tbk", "Keuangan"),
        ("TLKM", "Telkom Indonesia Tbk", "Infrastruktur"),
        ("ISAT", "Indosat Ooredoo Hutchison Tbk", "Infrastruktur"),
        ("ASII", "Astra International Tbk", "Perindustrian"),
        ("UNTR", "United Tractors Tbk", "Energi"),
        ("ADRO", "Alamtri Resources Indonesia Tbk", "Energi"),
        ("ICBP", "Indofood CBP Sukses Makmur Tbk", "Barang Konsumen Primer"),
        ("UNVR", "Unilever Indonesia Tbk", "Barang Konsumen Primer"),
    ]
    df_emiten = pd.DataFrame(emiten_data, columns=["ticker", "company_name", "sector"])
    df_emiten["_processed_at"] = now_ts
    df_emiten["_source_layer"] = "bronze"
    (FIXTURE_SILVER_DIR / "silver_emiten").mkdir(exist_ok=True)
    df_emiten.to_parquet(FIXTURE_SILVER_DIR / "silver_emiten" / "part-00000.parquet", index=False)

    # 2. silver_investor (30 investor tersebar di berbagai provinsi & profil risiko)
    wilayah_list = [
        ("DKI Jakarta", "Jawa"),
        ("Jawa Barat", "Jawa"),
        ("Jawa Timur", "Jawa"),
        ("Sumatera Utara", "Sumatera"),
        ("Sumatera Selatan", "Sumatera"),
        ("Kalimantan Timur", "Kalimantan"),
        ("Sulawesi Selatan", "Sulawesi"),
        ("Bali", "Bali-Nusa Tenggara"),
    ]
    profil_list = ["Konservatif", "Moderat", "Agresif"]

    investors = []
    for i in range(1, 31):
        prov, pulau = wilayah_list[i % len(wilayah_list)]
        profil = profil_list[i % len(profil_list)]
        investors.append({
            "investor_id": f"INV-{i:04d}",
            "age": int(rng.integers(21, 58)),
            "risk_profile": profil,
            "provinsi": prov,
            "pulau": pulau,
            "_processed_at": now_ts,
            "_source_layer": "bronze",
        })
    df_investor = pd.DataFrame(investors)
    (FIXTURE_SILVER_DIR / "silver_investor").mkdir(exist_ok=True)
    df_investor.to_parquet(FIXTURE_SILVER_DIR / "silver_investor" / "part-00000.parquet", index=False)

    # Buat 90 hari kerja bursa terakhir
    dates = pd.bdate_range(end=datetime(2026, 12, 10), periods=90)

    # 3. silver_indeks_harian (IHSG)
    ihsg_returns = rng.normal(0.0004, 0.0085, size=len(dates))
    ihsg_close = 7200.0 * np.cumprod(1 + ihsg_returns)
    df_indeks = pd.DataFrame({
        "index_code": "IHSG",
        "date": dates.date,
        "close_value": np.round(ihsg_close, 2),
        "year": dates.year,
        "month": dates.month,
        "_processed_at": now_ts,
        "_source_layer": "bronze",
    })
    (FIXTURE_SILVER_DIR / "silver_indeks_harian").mkdir(exist_ok=True)
    df_indeks.to_parquet(FIXTURE_SILVER_DIR / "silver_indeks_harian" / "part-00000.parquet", index=False)

    # 4. silver_harga_harian (90 hari x 10 emiten)
    base_prices = {
        "BBCA": 9800, "BBRI": 4600, "BMRI": 6200, "TLKM": 2950, "ISAT": 2400,
        "ASII": 5100, "UNTR": 26500, "ADRO": 2800, "ICBP": 11200, "UNVR": 2100,
    }
    harga_rows = []
    latest_prices = {}
    for ticker, _, _ in emiten_data:
        beta = rng.uniform(0.7, 1.4)
        idio_vol = rng.uniform(0.010, 0.022)
        daily_ret = beta * ihsg_returns + rng.normal(0.0002, idio_vol, size=len(dates))
        closes = base_prices[ticker] * np.cumprod(1 + daily_ret)
        closes = np.round(closes / 25) * 25  # Fraksi harga BEI kelipatan 25
        closes = np.maximum(closes, 100.0)
        latest_prices[ticker] = float(closes[-1])

        for idx, d in enumerate(dates):
            c = float(closes[idx])
            o = float(closes[idx - 1]) if idx > 0 else float(base_prices[ticker])
            h = max(o, c) * float(rng.uniform(1.002, 1.025))
            l = min(o, c) * float(rng.uniform(0.975, 0.998))
            harga_rows.append({
                "ticker": ticker,
                "date": d.date(),
                "open": round(o, 2),
                "high": round(h, 2),
                "low": round(l, 2),
                "close": round(c, 2),
                "year": d.year,
                "month": d.month,
                "_processed_at": now_ts,
                "_source_layer": "bronze",
            })
    df_harga = pd.DataFrame(harga_rows)
    (FIXTURE_SILVER_DIR / "silver_harga_harian").mkdir(exist_ok=True)
    df_harga.to_parquet(FIXTURE_SILVER_DIR / "silver_harga_harian" / "part-00000.parquet", index=False)

    # 5. silver_transaksi (600 transaksi valid: mayoritas BUY agar ada posisi kepemilikan)
    tx_rows = []
    holdings = {(inv["investor_id"], t): 0 for inv in investors for t, _, _ in emiten_data}

    for tx_idx in range(1, 601):
        inv_id = f"INV-{int(rng.integers(1, 31)):04d}"
        ticker = emiten_data[int(rng.integers(0, len(emiten_data)))][0]
        d = dates[int(rng.integers(0, len(dates)))]
        waktu = datetime.combine(d.date(), datetime.min.time()) + timedelta(
            hours=int(rng.integers(9, 16)),
            minutes=int(rng.integers(0, 59)),
        )

        # Cari harga close pada tanggal tersebut
        price_match = df_harga[(df_harga["ticker"] == ticker) & (df_harga["date"] == d.date())]["close"]
        harga = float(price_match.iloc[0]) if not price_match.empty else latest_prices[ticker]

        current_lot = holdings[(inv_id, ticker)]
        if current_lot >= 10 and rng.random() < 0.30:
            sisi = "SELL"
            lot = int(rng.integers(1, max(2, current_lot // 2 + 1)))
            holdings[(inv_id, ticker)] -= lot
        else:
            sisi = "BUY"
            lot = int(rng.integers(5, 50))
            holdings[(inv_id, ticker)] += lot

        nilai = lot * 100 * harga
        fee = round(nilai * (0.0015 if sisi == "BUY" else 0.0025), 2)

        tx_rows.append({
            "id_order": f"ORD-{tx_idx:06d}",
            "waktu_order": waktu,
            "id_investor": inv_id,
            "kode": ticker,
            "sisi": sisi,
            "lot": lot,
            "harga": harga,
            "status": "FILLED",
            "fee": fee,
            "year": d.year,
            "month": d.month,
            "_processed_at": now_ts,
            "_source_layer": "bronze",
        })

    df_tx = pd.DataFrame(tx_rows)
    (FIXTURE_SILVER_DIR / "silver_transaksi").mkdir(exist_ok=True)
    df_tx.to_parquet(FIXTURE_SILVER_DIR / "silver_transaksi" / "part-00000.parquet", index=False)

    print(f"[OK] Fixture Silver berhasil dibuat di: {FIXTURE_SILVER_DIR}")
    print(f"     - silver_emiten        : {len(df_emiten)} baris")
    print(f"     - silver_investor      : {len(df_investor)} baris")
    print(f"     - silver_indeks_harian : {len(df_indeks)} baris")
    print(f"     - silver_harga_harian  : {len(df_harga)} baris")
    print(f"     - silver_transaksi     : {len(df_tx)} baris")
    return FIXTURE_SILVER_DIR


if __name__ == "__main__":
    generate_silver_fixtures()