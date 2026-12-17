"""
Synthetic intraday event generator.

Creates 500,000 events for LITE and 5,000,000 for FULL by sampling
the existing daily price history. Output: landing/generated/harga_intraday.csv
"""
import argparse
import logging
from pathlib import Path

import numpy as np
import pandas as pd

from config.config import LANDING_DIR, get_profile

OUTPUT_DIR = LANDING_DIR / "generated"
PRICE_FILE = OUTPUT_DIR / "price_history.csv"
LOG_DIR = Path(__file__).resolve().parents[3] / "logs" / "data-engineering" / "bronze"


def setup_logger():
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("data_engineering.bronze.intraday")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logger.addHandler(logging.StreamHandler())
    file_handler = logging.FileHandler(
        LOG_DIR / f"intraday_generator_{pd.Timestamp.now():%Y%m%d_%H%M%S}.log",
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    return logger


def generate_intraday(profile_name="lite"):
    logger = setup_logger()
    config = get_profile(profile_name)
    target_rows = 500_000 if profile_name == "lite" else 5_000_000
    dirty_ratio = float(config["dirty_data_ratio"])
    rng = np.random.default_rng(int(config["random_seed"]))

    if not PRICE_FILE.exists():
        raise FileNotFoundError(f"Required source not found: {PRICE_FILE}")

    prices = pd.read_csv(PRICE_FILE, parse_dates=["date"])
    required = {"ticker", "date", "open", "high", "low", "close"}
    missing = required - set(prices.columns)
    if missing:
        raise ValueError(f"price_history.csv missing columns: {sorted(missing)}")
    prices = prices.dropna(subset=["ticker", "date", "high", "low"])
    prices = prices[(prices["high"] > 0) & (prices["low"] > 0)]
    if prices.empty:
        raise ValueError("No usable daily price rows found.")

    logger.info("Generating intraday events | profile=%s | target=%s",
                profile_name.upper(), f"{target_rows:,}")
    sampled = rng.integers(0, len(prices), size=target_rows)
    base = prices.iloc[sampled].reset_index(drop=True)

    low = base["low"].to_numpy(dtype="float64")
    high = base["high"].to_numpy(dtype="float64")
    open_price = base["open"].to_numpy(dtype="float64")
    close_price = base["close"].to_numpy(dtype="float64")

    # Event price stays within the sampled daily low/high range for clean rows.
    fraction = rng.random(target_rows)
    price = low + fraction * (high - low)
    price = np.where(np.isfinite(price), price, (open_price + close_price) / 2)

    seconds = rng.integers(0, 6 * 60 * 60 + 50 * 60, size=target_rows)
    timestamps = (
        pd.to_datetime(base["date"]).dt.normalize()
        + pd.to_timedelta(9 * 60 * 60 + seconds, unit="s")
    )

    # Volume is a positive integer event size.
    volume = rng.integers(1, 10_001, size=target_rows, dtype=np.int64)
    result = pd.DataFrame({
        "timestamp": timestamps,
        "ticker": base["ticker"].astype(str).to_numpy(),
        "price": np.round(price, 2),
        "volume": volume,
    })

    # Inject 1% dirty events, split across the four schema-supported checks.
    dirty_count = int(target_rows * dirty_ratio)
    if dirty_count:
        dirty_idx = rng.choice(target_rows, size=dirty_count, replace=False)
        groups = np.array_split(dirty_idx, 4)
        if len(groups[0]):
            result.loc[groups[0][:len(groups[0]) // 2], "price"] = 0.0
            result.loc[groups[0][len(groups[0]) // 2:], "price"] = -1.0
        if len(groups[1]):
            result.loc[groups[1], "volume"] = 0
        if len(groups[2]):
            result.loc[groups[2], "ticker"] = "INVALID"
        if len(groups[3]):
            # Weekend timestamp: Saturday 2024-01-06 at market hours.
            result.loc[groups[3], "timestamp"] = pd.Timestamp("2024-01-06 10:00:00")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output = OUTPUT_DIR / "harga_intraday.csv"
    result.to_csv(output, index=False, date_format="%Y-%m-%d %H:%M:%S")
    logger.info("Saved %s rows to %s", f"{len(result):,}", output)
    logger.info("Dirty events injected: %s (%.2f%%)", f"{dirty_count:,}", dirty_ratio * 100)
    logger.info("Unique tickers: %s", f"{result['ticker'].nunique():,}")
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", choices=["lite", "full"], default="lite")
    args = parser.parse_args()
    generate_intraday(args.profile)
