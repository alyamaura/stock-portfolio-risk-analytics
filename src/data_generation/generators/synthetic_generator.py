"""
Synthetic data generator for Stock Portfolio Risk Analytics.

Generated datasets:
1. emiten.csv
2. investor.csv
3. indeks_harian.csv

All generated data is synthetic and reproducible.
"""

from pathlib import Path

import numpy as np
import pandas as pd

from config.config import get_profile, LANDING_DIR


# =========================================================
# CONFIGURATION
# =========================================================

SEED = 42
RNG = np.random.default_rng(SEED)
GEO_RNG = np.random.default_rng(SEED + 1)

SECTORS = [
    "Energy",
    "Basic Materials",
    "Industrials",
    "Consumer Cyclicals",
    "Consumer Non-Cyclicals",
    "Healthcare",
    "Financials",
    "Properties & Real Estate",
    "Technology",
    "Infrastructure",
    "Transportation & Logistics",
]

OUTPUT_DIR = LANDING_DIR / "generated"


# =========================================================
# 1. GENERATE EMITEN
# =========================================================

def generate_emiten(total_tickers: int = 120) -> pd.DataFrame:
    """Generate synthetic stock issuer master data."""

    records = []

    for i in range(1, total_tickers + 1):
        sector = SECTORS[(i - 1) % len(SECTORS)]

        records.append({
            "ticker": f"SYN{i:03d}",
            "company_name": f"Synthetic Company {i:03d}",
            "sector": sector,
            "listing_date": (
                pd.Timestamp("2010-01-01")
                + pd.Timedelta(days=int(RNG.integers(0, 5000)))
            ).date(),
            "market_cap": round(
                float(RNG.uniform(1_000_000_000, 500_000_000_000)),
                2,
            ),
            "is_active": True,
        })

    return pd.DataFrame(records)


# =========================================================
# 2. GENERATE INVESTOR
# =========================================================

# Province-to-island mapping.
# Uses Indonesia's 38 provinces and the project's six island groups.
PROVINCE_TO_ISLAND = {
    # Sumatera (10 provinces)
    "Aceh": "Sumatera",
    "Sumatera Utara": "Sumatera",
    "Sumatera Barat": "Sumatera",
    "Riau": "Sumatera",
    "Jambi": "Sumatera",
    "Sumatera Selatan": "Sumatera",
    "Bengkulu": "Sumatera",
    "Lampung": "Sumatera",
    "Kepulauan Bangka Belitung": "Sumatera",
    "Kepulauan Riau": "Sumatera",

    # Jawa (6 provinces)
    "DKI Jakarta": "Jawa",
    "Jawa Barat": "Jawa",
    "Jawa Tengah": "Jawa",
    "DI Yogyakarta": "Jawa",
    "Jawa Timur": "Jawa",
    "Banten": "Jawa",

    # Kalimantan (5 provinces)
    "Kalimantan Barat": "Kalimantan",
    "Kalimantan Tengah": "Kalimantan",
    "Kalimantan Selatan": "Kalimantan",
    "Kalimantan Timur": "Kalimantan",
    "Kalimantan Utara": "Kalimantan",

    # Sulawesi (6 provinces)
    "Sulawesi Utara": "Sulawesi",
    "Gorontalo": "Sulawesi",
    "Sulawesi Tengah": "Sulawesi",
    "Sulawesi Barat": "Sulawesi",
    "Sulawesi Selatan": "Sulawesi",
    "Sulawesi Tenggara": "Sulawesi",

    # Bali-Nusa Tenggara (3 provinces)
    "Bali": "Bali-Nusa Tenggara",
    "Nusa Tenggara Barat": "Bali-Nusa Tenggara",
    "Nusa Tenggara Timur": "Bali-Nusa Tenggara",

    # Maluku-Papua (8 provinces)
    "Maluku": "Maluku-Papua",
    "Maluku Utara": "Maluku-Papua",
    "Papua": "Maluku-Papua",
    "Papua Barat": "Maluku-Papua",
    "Papua Selatan": "Maluku-Papua",
    "Papua Tengah": "Maluku-Papua",
    "Papua Pegunungan": "Maluku-Papua",
    "Papua Barat Daya": "Maluku-Papua",
}


def generate_investor(total_investors: int) -> pd.DataFrame:
    """Generate synthetic investor master data, including province and island."""

    risk_profiles = ["Conservative", "Moderate", "Aggressive"]
    provinces = list(PROVINCE_TO_ISLAND.keys())

    records = []

    registration_dates = pd.to_datetime(
        RNG.choice(
            pd.date_range("2020-01-01", "2025-12-31"),
            size=total_investors,
        )
    )

    # Assign a province once per investor; derive island from the mapping
    # so province and island can never contradict each other.
    investor_provinces = GEO_RNG.choice(provinces, size=total_investors)

    for i in range(1, total_investors + 1):
        province = str(investor_provinces[i - 1])

        records.append({
            "investor_id": f"INV{i:07d}",
            "investor_name": f"Investor {i:07d}",
            "age": int(RNG.integers(18, 66)),
            "risk_profile": str(
                RNG.choice(
                    risk_profiles,
                    p=[0.30, 0.45, 0.25],
                )
            ),
            "registration_date": registration_dates[i - 1].date(),
            "initial_balance": round(
                float(RNG.uniform(1_000_000, 500_000_000)),
                2,
            ),
            "provinsi": province,
            "pulau": PROVINCE_TO_ISLAND[province],
        })

    return pd.DataFrame(records)


# =========================================================
# 3. GENERATE DAILY INDEX
# =========================================================

def generate_indeks_harian(
    start_date: str = "2022-01-03",
    end_date: str = "2025-12-31",
) -> pd.DataFrame:
    """
    Generate synthetic daily composite and sector indices.

    Uses Geometric Brownian Motion (GBM).
    Business days are used as an approximation;
    this is not the official Indonesian exchange calendar.
    """

    dates = pd.bdate_range(start=start_date, end=end_date)

    index_definitions = [
        ("SYNTH-COMP", "Synthetic Composite Index")
    ]

    for i, sector in enumerate(SECTORS, start=1):
        index_definitions.append((
            f"SYNTH-SEC-{i:02d}",
            f"Synthetic {sector} Index",
        ))

    records = []

    for index_code, index_name in index_definitions:
        initial_value = float(RNG.uniform(900, 2_000))
        daily_drift = float(RNG.uniform(0.0001, 0.0005))
        daily_volatility = float(RNG.uniform(0.008, 0.018))

        daily_returns = RNG.normal(
            loc=daily_drift,
            scale=daily_volatility,
            size=len(dates),
        )

        prices = initial_value * np.cumprod(1 + daily_returns)

        for date, price, daily_return in zip(
            dates,
            prices,
            daily_returns,
        ):
            records.append({
                "index_code": index_code,
                "index_name": index_name,
                "date": date.date(),
                "close_value": round(float(price), 4),
                "daily_return": round(float(daily_return), 8),
            })

    return pd.DataFrame(records)


# =========================================================
# 4. SAVE DATASETS
# =========================================================

def save_datasets(
    emiten_df: pd.DataFrame,
    investor_df: pd.DataFrame,
    indeks_df: pd.DataFrame,
) -> None:
    """Save generated datasets as CSV files."""

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    emiten_df.to_csv(
        OUTPUT_DIR / "emiten.csv",
        index=False,
    )

    investor_df.to_csv(
        OUTPUT_DIR / "investor.csv",
        index=False,
    )

    indeks_df.to_csv(
        OUTPUT_DIR / "indeks_harian.csv",
        index=False,
    )

    print("\nDatasets saved successfully:")
    print(f"Output directory: {OUTPUT_DIR}")


# =========================================================
# 5. MAIN EXECUTION
# =========================================================

def main(profile_name: str = "lite") -> None:
    """Run the synthetic data generation pipeline."""

    config = get_profile(profile_name)

    total_tickers = config["total_tickers"]
    total_investors = config["total_investors"]

    print("=" * 60)
    print("SYNTHETIC DATA GENERATOR")
    print("=" * 60)

    print(f"Profile          : {profile_name.upper()}")
    print(f"Total tickers    : {total_tickers:,}")
    print(f"Total sectors    : {config['total_sectors']:,}")
    print(f"Total investors  : {total_investors:,}")
    print(f"Random seed      : {config['random_seed']}")

    # Generate datasets
    emiten_df = generate_emiten(total_tickers)
    investor_df = generate_investor(total_investors)
    indeks_df = generate_indeks_harian()

    # Save datasets
    save_datasets(
        emiten_df,
        investor_df,
        indeks_df,
    )

    # Display validation summary
    print("\n" + "=" * 60)
    print("GENERATION SUMMARY")
    print("=" * 60)

    print(f"Emiten rows       : {len(emiten_df):,}")
    print(f"Investor rows     : {len(investor_df):,}")
    print(f"Daily index rows  : {len(indeks_df):,}")

    print("\nSector distribution:")
    print(emiten_df["sector"].value_counts().sort_index())

    print("\nValidation:")
    print(f"Unique tickers    : {emiten_df['ticker'].nunique():,}")
    print(f"Unique investors  : {investor_df['investor_id'].nunique():,}")
    print(f"Missing values    : {emiten_df.isna().sum().sum() + investor_df.isna().sum().sum() + indeks_df.isna().sum().sum()}")

    print("\nSynthetic data generation completed.")


if __name__ == "__main__":
    main("lite")