"""
Synthetic stock price generator.

Generates daily OHLCV data for synthetic issuers
using Geometric Brownian Motion and sector index returns.
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from config.config import get_profile, LANDING_DIR


# =========================================================
# CONFIGURATION
# =========================================================

OUTPUT_DIR = LANDING_DIR / "generated"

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


# =========================================================
# 1. LOAD INPUT DATA
# =========================================================

def load_input_data():
    """Load issuer and daily index datasets."""

    emiten_path = OUTPUT_DIR / "emiten.csv"
    indeks_path = OUTPUT_DIR / "indeks_harian.csv"

    if not emiten_path.exists():
        raise FileNotFoundError(f"File not found: {emiten_path}")

    if not indeks_path.exists():
        raise FileNotFoundError(f"File not found: {indeks_path}")

    emiten_df = pd.read_csv(emiten_path)
    indeks_df = pd.read_csv(indeks_path)

    indeks_df["date"] = pd.to_datetime(indeks_df["date"])

    return emiten_df, indeks_df


# =========================================================
# 2. GENERATE PRICE HISTORY
# =========================================================

def generate_price_history(
    emiten_df: pd.DataFrame,
    indeks_df: pd.DataFrame,
    seed: int = 42,
) -> pd.DataFrame:
    """
    Generate synthetic daily stock prices.

    Stock returns combine sector index returns
    and idiosyncratic random movements.
    """

    rng = np.random.default_rng(seed)

    records = []

    dates = sorted(indeks_df["date"].unique())

    for _, issuer in emiten_df.iterrows():

        ticker = issuer["ticker"]
        sector = issuer["sector"]

        sector_number = SECTORS.index(sector) + 1
        sector_code = f"SYNTH-SEC-{sector_number:02d}"

        sector_data = (
            indeks_df[
                indeks_df["index_code"] == sector_code
            ]
            .sort_values("date")
            .set_index("date")
        )

        initial_price = float(rng.uniform(500, 10_000))

        beta = float(rng.uniform(0.7, 1.4))
        daily_volatility = float(rng.uniform(0.008, 0.025))
        daily_drift = float(rng.uniform(0.0001, 0.0005))

        previous_close = initial_price

        for date in dates:

            market_return = float(
                sector_data.loc[date, "daily_return"]
            )

            idiosyncratic_return = rng.normal(
                loc=0,
                scale=daily_volatility,
            )

            daily_return = (
                daily_drift
                + beta * market_return
                + idiosyncratic_return
            )

            close = previous_close * np.exp(daily_return)

            overnight_return = rng.normal(0, 0.003)
            open_price = previous_close * np.exp(overnight_return)

            intraday_range = abs(rng.normal(0.008, 0.004))

            high = max(open_price, close) * (1 + intraday_range)
            low = min(open_price, close) * (1 - intraday_range)

            volume = int(
                rng.lognormal(mean=11, sigma=0.8)
            )

            records.append({
                "ticker": ticker,
                "date": pd.Timestamp(date),
                "open": round(float(open_price), 2),
                "high": round(float(high), 2),
                "low": round(float(low), 2),
                "close": round(float(close), 2),
                "adjusted_close": round(float(close), 2),
                "volume": volume,
                "daily_return": round(float(daily_return), 8),
            })

            previous_close = close

    return pd.DataFrame(records)


# =========================================================
# 3. SAVE DATASET
# =========================================================

def save_price_history(price_df: pd.DataFrame):

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output_path = OUTPUT_DIR / "price_history.csv"

    price_df.to_csv(
        output_path,
        index=False,
    )

    print(f"\nPrice history saved: {output_path}")


# =========================================================
# 4. VALIDATION
# =========================================================

def validate_price_history(price_df: pd.DataFrame):

    print("\n" + "=" * 55)
    print("PRICE HISTORY VALIDATION")
    print("=" * 55)

    print(f"Total rows       : {len(price_df):,}")
    print(f"Unique tickers   : {price_df['ticker'].nunique():,}")
    print(f"Unique dates     : {price_df['date'].nunique():,}")
    print(f"Missing values   : {price_df.isna().sum().sum():,}")
    print(
        f"Duplicate keys   : "
        f"{price_df.duplicated(['ticker', 'date']).sum():,}"
    )

    valid_ohlc = (
        (price_df["high"] >= price_df["open"])
        & (price_df["high"] >= price_df["close"])
        & (price_df["low"] <= price_df["open"])
        & (price_df["low"] <= price_df["close"])
        & (price_df["low"] > 0)
    )

    print(f"Valid OHLC rows  : {valid_ohlc.sum():,}")
    print(f"Invalid OHLC     : {(~valid_ohlc).sum():,}")


# =========================================================
# 5. MAIN EXECUTION
# =========================================================

def main(profile_name: str = "lite"):

    config = get_profile(profile_name)

    print("=" * 55)
    print("SYNTHETIC PRICE GENERATOR")
    print("=" * 55)

    print(f"Profile       : {profile_name.upper()}")
    print(f"Random seed   : {config['random_seed']}")

    emiten_df, indeks_df = load_input_data()

    print(f"Loaded issuers: {len(emiten_df):,}")
    print(f"Index rows    : {len(indeks_df):,}")

    price_df = generate_price_history(
        emiten_df=emiten_df,
        indeks_df=indeks_df,
        seed=config["random_seed"],
    )

    save_price_history(price_df)

    validate_price_history(price_df)

    print("\nSynthetic price generation completed.")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        choices=["lite", "full"],
        default="lite",
    )

    args = parser.parse_args()

    main(args.profile)
    