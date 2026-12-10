import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from opp_history.generate import write_landing  # noqa: E402
from opp_history.lakehouse import Lakehouse  # noqa: E402
from opp_history.pipeline import backfill  # noqa: E402
from opp_history.spark import get_spark  # noqa: E402

START = date(2026, 9, 1)
DAYS = 12


@pytest.fixture(scope="session")
def spark():
    s = get_spark("opp-history-tests")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def built(spark, tmp_path_factory):
    """Generate 12 days of extracts and run the full pipeline once."""
    root = tmp_path_factory.mktemp("lakehouse")
    truth = write_landing(str(root), START, DAYS, seed=7)
    lh = Lakehouse(spark, str(root))
    runs = backfill(lh)
    return lh, truth, runs
