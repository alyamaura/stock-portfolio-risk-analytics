"""
Synthetic transaction generator.

Generates transaction records using synthetic:
- Investor master data
- Issuer master data
- Historical stock prices

Output:
data/landing/generated/transaksi.csv
"""

from pathlib import Path

import numpy as np
import pandas as pd

from config.config import (
    LANDING_DIR,
    get_profile,
)


# ============================================================
# PATH CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]

GENERATED_DIR = LANDING_DIR / "generated"

EMITEN_FILE = GENERATED_DIR / "emiten.csv"
INVESTOR_FILE = GENERATED_DIR / "investor.csv"
PRICE_FILE = GENERATED_DIR / "price_history.csv"

OUTPUT_FILE = GENERATED_DIR / "transaksi.csv"


# ============================================================
# GENERATOR
# ============================================================

def generate_transactions(profile_name="lite"):

    config = get_profile(profile_name)

    total_transactions = config["total_transactions"]
    dirty_ratio = config["dirty_data_ratio"]
    random_seed = config["random_seed"]

    rng = np.random.default_rng(random_seed)

    print("=" * 60)
    print("SYNTHETIC TRANSACTION GENERATOR")
    print("=" * 60)

    print(f"Profile             : {profile_name.upper()}")
    print(f"Target transactions : {total_transactions:,}")
    print(f"Dirty data ratio    : {dirty_ratio:.2%}")

    # --------------------------------------------------------
    # 1. LOAD SOURCE DATA
    # --------------------------------------------------------

    print("\n[1/5] Loading source datasets...")

    for file_path in [EMITEN_FILE, INVESTOR_FILE, PRICE_FILE]:
        if not file_path.exists():
            raise FileNotFoundError(
                f"Required source file not found: {file_path}"
            )

    emiten = pd.read_csv(EMITEN_FILE)
    investor = pd.read_csv(INVESTOR_FILE)
    prices = pd.read_csv(PRICE_FILE)

    required_emiten = {"ticker"}
    required_investor = {"investor_id"}
    required_prices = {"ticker", "date", "close"}

    if not required_emiten.issubset(emiten.columns):
        raise ValueError("Invalid emiten.csv columns.")

    if not required_investor.issubset(investor.columns):
        raise ValueError("Invalid investor.csv columns.")

    if not required_prices.issubset(prices.columns):
        raise ValueError("Invalid price_history.csv columns.")

    # --------------------------------------------------------
    # 2. FILTER PROJECT PERIOD
    # --------------------------------------------------------

    print("[2/5] Preparing market prices...")

    prices["date"] = pd.to_datetime(prices["date"])

    prices = prices[
        (prices["date"] >= "2024-01-01")
        & (prices["date"] <= "2025-12-31")
    ].copy()

    prices = prices[
        prices["ticker"].isin(emiten["ticker"])
        & (prices["close"] > 0)
    ].reset_index(drop=True)

    if prices.empty:
        raise ValueError(
            "No valid price records found for 2024-2025."
        )

    investor_ids = investor["investor_id"].dropna().to_numpy()

    if len(investor_ids) == 0:
        raise ValueError("No valid investor IDs found.")

    print(f"Available issuers : {emiten['ticker'].nunique():,}")
    print(f"Available investors: {len(investor_ids):,}")
    print(f"Available prices   : {len(prices):,}")

    # --------------------------------------------------------
    # 3. GENERATE VALID TRANSACTIONS
    # --------------------------------------------------------

    print("[3/5] Generating transactions...")

    # Sample actual ticker/date/close combinations.
    sampled_positions = rng.integers(
        0,
        len(prices),
        size=total_transactions
    )

    sampled_prices = prices.iloc[sampled_positions].reset_index(drop=True)

    tickers = sampled_prices["ticker"].to_numpy()
    dates = sampled_prices["date"].to_numpy()
    market_prices = sampled_prices["close"].to_numpy(dtype=float)

    selected_investors = rng.choice(
        investor_ids,
        size=total_transactions
    )

    # BUY / SELL
    sides = rng.choice(
        ["BUY", "SELL"],
        size=total_transactions,
        p=[0.55, 0.45]
    )

    # Integer lot quantities.
    lots = rng.integers(
        1,
        101,
        size=total_transactions
    )

    # Small variation around the reference closing price.
    price_factors = rng.uniform(
        0.995,
        1.005,
        size=total_transactions
    )

    transaction_prices = np.round(
        market_prices * price_factors,
        2
    )

    # Random order time between 09:00 and 15:50.
    seconds_after_open = rng.integers(
        0,
        6 * 60 * 60 + 50 * 60,
        size=total_transactions
    )

    order_times = (
        pd.to_datetime(dates)
        + pd.to_timedelta(9 * 60 * 60, unit="s")
        + pd.to_timedelta(seconds_after_open, unit="s")
    )

    statuses = rng.choice(
        ["FILLED", "PENDING", "CANCELLED"],
        size=total_transactions,
        p=[0.85, 0.10, 0.05]
    )

    # Assumed fee: 0.15% of transaction value.
    transaction_values = (
        transaction_prices * lots * 100
    )

    fees = np.round(
        transaction_values * 0.0015,
        2
    )

    transactions = pd.DataFrame({
        "id_order": [
            f"ORD{i:09d}"
            for i in range(1, total_transactions + 1)
        ],
        "waktu_order": order_times,
        "id_investor": selected_investors,
        "kode": tickers,
        "sisi": sides,
        "lot": lots.astype(float),
        "harga": transaction_prices,
        "status": statuses,
        "fee": fees,
    })

    # --------------------------------------------------------
    # 4. INJECT DIRTY DATA
    # --------------------------------------------------------

    print("[4/5] Injecting dirty data...")

    dirty_count = int(
        total_transactions * dirty_ratio
    )

    # Divide dirty records into five categories.
    category_size = dirty_count // 5

    dirty_indices = rng.choice(
        total_transactions,
        size=dirty_count,
        replace=False
    )

    categories = [
        dirty_indices[
            i * category_size:(i + 1) * category_size
        ]
        for i in range(5)
    ]

    # A. Invalid price: zero or negative.
    idx = categories[0]
    half = len(idx) // 2

    transactions.loc[idx[:half], "harga"] = 0
    transactions.loc[idx[half:], "harga"] = -100

    # B. Fractional lot.
    idx = categories[1]
    transactions.loc[idx, "lot"] = (
        transactions.loc[idx, "lot"].astype(float) + 0.5
    )

    # C. Unregistered issuer code.
    idx = categories[2]
    transactions.loc[idx, "kode"] = "INVALID"

    # D. Duplicate order IDs.
    idx = categories[3]
    duplicate_sources = rng.integers(
        0,
        total_transactions - dirty_count,
        size=len(idx)
    )

    source_ids = transactions["id_order"].to_numpy()
    transactions.loc[idx, "id_order"] = source_ids[duplicate_sources]

    # E. Orders on a weekend.
    idx = categories[4]
    transactions.loc[idx, "waktu_order"] = pd.Timestamp(
        "2024-01-06 10:00:00"
    )

    # --------------------------------------------------------
    # 5. SAVE OUTPUT AND VALIDATE
    # --------------------------------------------------------

    print("[5/5] Saving transaction dataset...")

    GENERATED_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    transactions["waktu_order"] = (
        pd.to_datetime(transactions["waktu_order"])
        .dt.strftime("%Y-%m-%d %H:%M:%S")
    )

    transactions.to_csv(
        OUTPUT_FILE,
        index=False
    )

    duplicate_ids = transactions["id_order"].duplicated().sum()

    invalid_prices = (
        transactions["harga"] <= 0
    ).sum()

    fractional_lots = (
        transactions["lot"] % 1 != 0
    ).sum()

    invalid_tickers = (
        ~transactions["kode"].isin(emiten["ticker"])
    ).sum()

    weekend_orders = (
        pd.to_datetime(transactions["waktu_order"]).dt.dayofweek >= 5
    ).sum()

    print("\n" + "=" * 60)
    print("TRANSACTION GENERATION REPORT")
    print("=" * 60)

    print(f"Total rows       : {len(transactions):,}")
    print(f"Unique investors : {transactions['id_investor'].nunique():,}")
    print(f"Unique tickers   : {transactions['kode'].nunique():,}")
    print(f"Duplicate IDs    : {duplicate_ids:,}")
    print(f"Invalid prices   : {invalid_prices:,}")
    print(f"Fractional lots  : {fractional_lots:,}")
    print(f"Invalid tickers  : {invalid_tickers:,}")
    print(f"Weekend orders   : {weekend_orders:,}")

    print(f"\nOutput: {OUTPUT_FILE}")
    print("Generation completed.")

    return transactions


# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":
    generate_transactions("lite")
