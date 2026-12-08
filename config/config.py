"""
Central configuration for Stock Portfolio Risk Analytics.

Synthetic data is the primary dataset.
Real market data from Yahoo Finance is optional
and used only as a reference dataset.
"""

from pathlib import Path

# =========================================================
# PROJECT PATHS
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = PROJECT_ROOT / "data"

LANDING_DIR = DATA_DIR / "landing"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
CHECKPOINT_DIR = DATA_DIR / "checkpoints"

REFERENCE_DIR = DATA_DIR / "reference"
YAHOO_DATA_DIR = REFERENCE_DIR / "yahoo_finance"

OUTPUT_DIR = PROJECT_ROOT / "output"
LOG_DIR = PROJECT_ROOT / "logs"


# =========================================================
# DATA SOURCE CONFIGURATION
# =========================================================

DATA_SOURCE_CONFIG = {
    # Primary source
    "primary_source": "synthetic",

    # Optional reference source
    "reference_source": "yahoo_finance",
    "use_real_data": False,

    # Yahoo Finance configuration
    "yahoo_finance": {
        "provider": "yfinance",
        "tickers": [
            "BBCA.JK",
            "BBRI.JK",
            "BMRI.JK",
            "TLKM.JK",
            "ASII.JK",
        ],
        "period": "2y",
        "interval": "1d",
        "auto_adjust": True,
        "storage_format": "parquet",
    },
}


# =========================================================
# COMMON SYNTHETIC DATA CONFIGURATION
# =========================================================

COMMON_CONFIG = {
    "total_tickers": 120,
    "total_sectors": 11,

    "dirty_data_ratio": 0.01,
    "manipulation_patterns": 20,

    "random_seed": 42,
    "price_model": "geometric_brownian_motion",
}


# =========================================================
# DATA GENERATION PROFILES
# =========================================================

PROFILES = {
    "lite": {
        "total_transactions": 1_000_000,
        "total_investors": 20_000,
    },

    "full": {
        "total_transactions": 10_000_000,
        "total_investors": 200_000,
    },
}


# =========================================================
# STREAMING CONFIGURATION
# =========================================================

STREAMING_CONFIG = {
    "events_per_batch": 5_000,
    "batch_interval_seconds": 5,

    "delayed_event_ratio": 0.02,
    "min_delay_minutes": 5,
    "max_delay_minutes": 20,

    "watermark_minutes": 10,
    "max_files_per_trigger": 1,

    "checkpoint_dir": str(CHECKPOINT_DIR),
}


# =========================================================
# SPARK CONFIGURATION
# =========================================================

SPARK_CONFIG = {
    "app_name": "StockPortfolioRiskAnalytics",
    "master": "local[2]",

    "shuffle_partitions": 8,
    "default_parallelism": 8,

    "adaptive_enabled": True,
}


# =========================================================
# CONFIGURATION ACCESSOR
# =========================================================

def get_profile(profile_name: str) -> dict:
    """Return configuration for the selected data profile."""

    profile_name = profile_name.lower()

    if profile_name not in PROFILES:
        raise ValueError(
            f"Unknown profile: {profile_name}. "
            f"Choose from: {list(PROFILES.keys())}"
        )

    return {
        **COMMON_CONFIG,
        **PROFILES[profile_name],
    }


# =========================================================
# DIRECTORY INITIALIZATION
# =========================================================

def create_project_directories():
    """Create required project directories."""

    directories = [
        LANDING_DIR,
        BRONZE_DIR,
        SILVER_DIR,
        GOLD_DIR,
        CHECKPOINT_DIR,
        REFERENCE_DIR,
        YAHOO_DATA_DIR,
        OUTPUT_DIR,
        LOG_DIR,
    ]

    for directory in directories:
        directory.mkdir(parents=True, exist_ok=True)


# =========================================================
# MAIN
# =========================================================

if __name__ == "__main__":

    create_project_directories()

    selected_profile = get_profile("lite")

    print("=" * 55)
    print("STOCK PORTFOLIO RISK ANALYTICS")
    print("=" * 55)

    print("Selected profile: LITE")
    print(f"Configuration: {selected_profile}")

    print(f"Primary data source: {DATA_SOURCE_CONFIG['primary_source']}")
    print(f"Real data enabled: {DATA_SOURCE_CONFIG['use_real_data']}")

    print(f"Project root: {PROJECT_ROOT}")
    print("Project directories initialized successfully.")