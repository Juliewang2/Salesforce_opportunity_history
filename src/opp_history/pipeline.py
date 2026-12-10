"""Orchestration: one daily run = bronze -> silver -> SCD2 history -> gold.

On Microsoft Fabric this module is called from a notebook activity of a Data
Pipeline, with `run_date` passed as a pipeline parameter.

CLI (local):
    python -m opp_history.pipeline generate --start 2026-09-01 --days 60
    python -m opp_history.pipeline backfill
    python -m opp_history.pipeline run --date 2026-10-30
"""
import argparse
import json
import time
from datetime import date, datetime, timezone

from pyspark.sql import Row
from pyspark.sql import functions as F

from .bronze_silver import build_silver, ingest_bronze, read_changes
from .gold import build_gold
from .lakehouse import Lakehouse
from .model import LANDING_PARTS, OPS_RUNS, SILVER_HISTORY
from .scd2 import apply_scd2, max_load_date
from .spark import get_spark


def run_day(lh: Lakehouse, run_date: str, with_gold: bool = True) -> dict:
    started = datetime.now(timezone.utc)
    t0 = time.time()
    dim = lh.read(SILVER_HISTORY) if lh.exists(SILVER_HISTORY) else None
    last = max_load_date(dim)
    if last is not None and last > date.fromisoformat(run_date):
        raise ValueError(f"run_date {run_date} is older than the last load ({last}); use backfill.")

    metrics = {"run_date": run_date, "bronze_rows": ingest_bronze(lh, run_date)}
    metrics.update(build_silver(lh, run_date))
    new_dim, scd_stats = apply_scd2(dim, read_changes(lh, run_date), run_date)
    lh.overwrite(new_dim, SILVER_HISTORY)
    metrics.update(scd_stats)
    if with_gold:
        metrics.update(build_gold(lh, run_date))
    metrics["duration_s"] = round(time.time() - t0, 2)

    log = lh.spark.createDataFrame([Row(**{k: v for k, v in metrics.items() if k != "run_date"},
                                        started_at=started)]) \
        .withColumn("run_date", F.lit(run_date).cast("date"))
    lh.overwrite_partitions(log, OPS_RUNS, "run_date")
    return metrics


def landing_dates(lh: Lakehouse) -> list[str]:
    folders = lh.list_dirs(lh.files_path(*LANDING_PARTS))
    return sorted(f.split("=", 1)[1] for f in folders if f.startswith("extract_date="))


def backfill(lh: Lakehouse, verbose: bool = False) -> list[dict]:
    """Rebuild everything from the landing zone, in date order."""
    dates = landing_dates(lh)
    if not dates:
        raise FileNotFoundError("No landing extracts found")
    for name in (SILVER_HISTORY,):
        if lh.exists(name):
            fs, p = lh._fs(lh.table_path(name))
            fs.delete(p, True)
    results = []
    for i, d in enumerate(dates):
        m = run_day(lh, d, with_gold=(i == len(dates) - 1))
        if verbose:
            print(json.dumps(m))
        results.append(m)
    return results


def main(argv=None):
    ap = argparse.ArgumentParser(prog="opp_history")
    ap.add_argument("--root", default="lakehouse", help="Lakehouse root (local folder or abfss:// path)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate", help="simulate Salesforce extracts into Files/landing")
    g.add_argument("--start", default="2026-09-01")
    g.add_argument("--days", type=int, default=60)
    g.add_argument("--seed", type=int, default=42)
    r = sub.add_parser("run", help="process one extract date")
    r.add_argument("--date", required=True)
    sub.add_parser("backfill", help="rebuild all tables from every landing extract")
    args = ap.parse_args(argv)

    if args.cmd == "generate":
        from .generate import write_landing
        out = write_landing(args.root, date.fromisoformat(args.start), args.days, seed=args.seed)
        rows = sum(e.stats["rows"] for e in out.values())
        print(f"{len(out)} daily extracts written ({rows} rows) under {args.root}/Files/{'/'.join(LANDING_PARTS)}")
        return

    lh = Lakehouse(get_spark(), args.root)
    if args.cmd == "run":
        print(json.dumps(run_day(lh, args.date), indent=2))
    else:
        res = backfill(lh, verbose=True)
        print(f"Backfill done: {len(res)} days")


if __name__ == "__main__":
    main()
