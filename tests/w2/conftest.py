import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from buat_mock_gold import buat_mock  # noqa: E402


@pytest.fixture()
def mock_gold(tmp_path):
    return buat_mock(tmp_path / "gold.duckdb")
