from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from opp_history.model import GOLD_SNAPSHOT, GOLD_TRANSITIONS, SILVER_HISTORY, SILVER_QUARANTINE
from opp_history.pipeline import run_day


def _norm(v):
    return None if v is None else str(Decimal(str(v)).quantize(Decimal("0.01")))


def test_snapshots_match_true_daily_state(built):
    """Rebuilding each day from the SCD2 history gives back the exact source state."""
    lh, truth, _ = built
    snap = lh.read(GOLD_SNAPSHOT).select(
        "snapshot_date", "opportunity_id", "stage_name", "amount", "close_date", "owner_id", "is_won"
    ).collect()
    got = {(r.snapshot_date.isoformat(), r.opportunity_id):
           (r.stage_name, _norm(r.amount), r.close_date.isoformat(), r.owner_id, r.is_won) for r in snap}
    expected = {}
    for day, ext in truth.items():
        for oid, rec in ext.truth.items():
            expected[(day, oid)] = (rec["StageName"], _norm(rec["Amount"]), rec["CloseDate"], rec["OwnerId"],
                                    rec["IsWon"])
    assert got == expected


def test_scd2_invariants(built):
    lh, _, _ = built
    h = lh.read(SILVER_HISTORY)
    # exactly one current version per opportunity
    assert h.groupBy("opportunity_id").agg(F.sum(F.col("is_current").cast("int")).alias("n")) \
            .filter("n != 1").count() == 0
    # closed versions have valid_to > valid_from; current versions are open-ended
    assert h.filter("NOT is_current AND (valid_to IS NULL OR valid_to <= valid_from)").count() == 0
    assert h.filter("is_current AND valid_to IS NOT NULL").count() == 0
    # intervals are contiguous: each valid_to equals the next version's valid_from
    a, b = h.alias("a"), h.alias("b")
    joined = a.join(b, (F.col("a.opportunity_id") == F.col("b.opportunity_id"))
                    & (F.col("b.version_number") == F.col("a.version_number") + 1))
    assert joined.filter(F.col("a.valid_to") != F.col("b.valid_from")).count() == 0
    # consecutive versions always differ on tracked columns
    assert joined.filter(F.col("a.row_hash") == F.col("b.row_hash")).count() == 0


def test_run_counters_match_simulation(built):
    _, truth, runs = built
    for run in runs:
        s = truth[run["run_date"]].stats
        assert run["bronze_rows"] == s["rows"]
        assert run["silver_quarantined_rows"] == s["corrupt"]
        assert run["silver_duplicates_removed"] == s["duplicates"]
        assert run["scd2_inserted"] == s["expected_inserts"]
        assert run["scd2_updated"] == s["expected_updates"]
        assert run["scd2_unchanged"] == s["expected_unchanged"]  # "touched" rows create no version
        assert run["scd2_stale"] == 0


def test_bad_rows_are_quarantined_not_loaded(built):
    lh, truth, _ = built
    total_corrupt = sum(e.stats["corrupt"] for e in truth.values())
    q = lh.read(SILVER_QUARANTINE)
    assert q.count() == total_corrupt
    assert q.filter("dq_errors = ''").count() == 0
    h = lh.read(SILVER_HISTORY)
    assert h.filter(F.col("opportunity_id").startswith("006ZZ")).count() == 0


def test_rerun_is_idempotent(built):
    lh, truth, _ = built
    last = max(truth)
    cols = ["opportunity_id", "version_number", "row_hash", "valid_from", "valid_to", "is_current"]
    before = sorted(lh.read(SILVER_HISTORY).select(*cols).collect())
    run_day(lh, last)
    after = sorted(lh.read(SILVER_HISTORY).select(*cols).collect())
    assert before == after


def test_out_of_order_load_is_rejected(built):
    lh, truth, _ = built
    with pytest.raises(ValueError):
        run_day(lh, min(truth))


def test_stage_transitions(built):
    lh, _, _ = built
    t = lh.read(GOLD_TRANSITIONS)
    h = lh.read(SILVER_HISTORY)
    # one creation row per opportunity
    assert t.filter("from_stage IS NULL").count() == h.select("opportunity_id").distinct().count()
    assert t.filter("from_stage = to_stage").count() == 0
    assert t.filter("from_stage IS NOT NULL AND days_in_from_stage < 0").count() == 0
