"""
Synthetic dividend generator.

Creates approximately 300 dividend events for 2024-2025.
Output: landing/generated/dividen.csv
"""
import logging
from pathlib import Path

import numpy as np
import pandas as pd

from config.config import LANDING_DIR, get_profile

OUTPUT_DIR = LANDING_DIR / "generated"
EMITEN_FILE = OUTPUT_DIR / "emiten.csv"
LOG_DIR = Path(__file__).resolve().parents[3] / "logs" / "data-engineering" / "bronze"


def setup_logger():
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("data_engineering.bronze.dividend")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logger.addHandler(logging.StreamHandler())
    handler = logging.FileHandler(
        LOG_DIR / f"dividend_generator_{pd.Timestamp.now():%Y%m%d_%H%M%S}.log",
        encoding="utf-8",
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger


def generate_dividends(profile_name="lite"):
    logger = setup_logger()
    config = get_profile(profile_name)
    rng = np.random.default_rng(int(config["random_seed"]))

    if not EMITEN_FILE.exists():
        raise FileNotFoundError(f"Required source not found: {EMITEN_FILE}")

    issuers = pd.read_csv(EMITEN_FILE)
    if "ticker" not in issuers.columns or issuers["ticker"].dropna().empty:
        raise ValueError("emiten.csv must contain non-empty ticker values.")

    tickers = issuers["ticker"].dropna().astype(str).unique()
    row_count = 300
    selected = rng.choice(tickers, size=row_count, replace=True)

    # Cum dates are distributed over the project period.
    start = pd.Timestamp("2024-01-01")
    end = pd.Timestamp("2025-12-31")
    day_offsets = rng.integers(0, (end - start).days + 1, size=row_count)
    dates = start + pd.to_timedelta(day_offsets, unit="D")
    dividends = np.round(rng.uniform(10.0, 500.0, size=row_count), 2)

    result = pd.DataFrame({
        "ticker": selected,
        "cum_date": dates,
        "dividend_per_share": dividends,
    })

    # Inject a small amount of dirty data for Silver quality checks.
    dirty_count = max(1, int(row_count * float(config["dirty_data_ratio"])))
    dirty_idx = rng.choice(row_count, size=dirty_count, replace=False)
    result.loc[dirty_idx[0], "dividend_per_share"] = -5.0
    if dirty_count > 1:
        result.loc[dirty_idx[1:], "ticker"] = "INVALID"

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output = OUTPUT_DIR / "dividen.csv"
    result.to_csv(output, index=False, date_format="%Y-%m-%d")
    logger.info("Saved %s dividend rows to %s", f"{len(result):,}", output)
    logger.info("Dirty rows injected: %s", f"{dirty_count:,}")
    return output


if __name__ == "__main__":
    generate_dividends("lite")
