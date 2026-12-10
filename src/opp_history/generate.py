"""Simulate daily incremental Salesforce Opportunity extracts.

Each extract contains the records whose LastModifiedDate falls on that day, as a
Copy activity filtering on SystemModstamp would return them. Realistic noise is
injected: exact duplicates, "touched" records with no business change, and
malformed rows that the silver layer must quarantine.

The simulator also returns the true end-of-day state, used by the tests to prove
that the daily snapshots rebuilt from the SCD2 history are exact.
"""
import json
import os
import random
import string
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta

from .model import API_TO_SILVER, LANDING_PARTS, STAGES, TRACKED_COLS

_ALNUM = string.ascii_letters + string.digits
_STAGE = {s[0]: s for s in STAGES}
_OPEN_ORDERED = [s[0] for s in STAGES if not s[4]]
_PRODUCTS = ["Accounts Payable", "Order Management", "Procurement", "Cash Collection", "Supplier Portal"]
_TRACKED_API = [k for k, v in API_TO_SILVER.items() if v in TRACKED_COLS]


@dataclass
class DayExtract:
    day: date
    records: list[dict]
    truth: dict[str, dict]  # opportunity Id -> tracked API fields at end of day
    stats: dict = field(default_factory=dict)


def _fmt_ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.000+0000")


def _project(rec: dict) -> dict:
    return {k: rec[k] for k in _TRACKED_API}


def simulate(
    start: date,
    days: int,
    seed: int = 42,
    new_per_day: tuple[int, int] = (2, 6),
    change_rate: float = 0.15,
    touch_rate: float = 0.03,
    dup_rate: float = 0.05,
    corrupt_per_day: tuple[int, int] = (0, 2),
):
    rng = random.Random(seed)
    used_ids: set[str] = set()

    def new_id(prefix: str) -> str:
        while True:
            i = prefix + "".join(rng.choices(_ALNUM, k=15))
            if i not in used_ids and not i.startswith(prefix + "ZZ"):
                used_ids.add(i)
                return i

    accounts = [(new_id("001"), f"Client {n:03d}") for n in range(40)]
    owners = [new_id("005") for _ in range(8)]
    state: dict[str, dict] = {}
    corrupt_seq = 0

    def set_stage(rec: dict, stage: str, day: date) -> None:
        _, _, prob, forecast, is_closed, is_won = _STAGE[stage]
        rec.update(StageName=stage, Probability=prob, ForecastCategoryName=forecast,
                   IsClosed=is_closed, IsWon=is_won)
        if is_closed:
            rec["CloseDate"] = day.isoformat()

    def rand_ts(day: date) -> datetime:
        return datetime.combine(day, time(7, 0)) + timedelta(seconds=rng.randint(0, 12 * 3600))

    for i in range(days):
        day = start + timedelta(days=i)
        prev_truth = {k: _project(v) for k, v in state.items()}
        touched: set[str] = set()

        # 1) updates on existing open opportunities
        for oid, rec in state.items():
            if rec["IsClosed"]:
                continue
            r = rng.random()
            if r < change_rate:
                for _ in range(rng.choice([1, 1, 2])):
                    if rec["IsClosed"]:
                        break
                    kind = rng.choices(
                        ["advance", "regress", "amount", "push", "owner", "lose"],
                        weights=[45, 5, 20, 15, 5, 7],
                    )[0]
                    pos = _OPEN_ORDERED.index(rec["StageName"])
                    if kind == "advance":
                        nxt = "Closed Won" if pos == len(_OPEN_ORDERED) - 1 else _OPEN_ORDERED[pos + 1]
                        set_stage(rec, nxt, day)
                    elif kind == "regress" and pos > 0:
                        set_stage(rec, _OPEN_ORDERED[pos - 1], day)
                    elif kind == "amount":
                        rec["Amount"] = round(rec["Amount"] * rng.uniform(0.7, 1.3), 2)
                    elif kind == "push":
                        cd = date.fromisoformat(rec["CloseDate"])
                        rec["CloseDate"] = (cd + timedelta(days=rng.choice([14, 30, 30, 60, 90]))).isoformat()
                    elif kind == "owner":
                        rec["OwnerId"] = rng.choice(owners)
                    elif kind == "lose":
                        set_stage(rec, "Closed Lost", day)
                rec["LastModifiedDate"] = _fmt_ts(rand_ts(day))
                touched.add(oid)
            elif r < change_rate + touch_rate:
                # e.g. a Description edit: modified, but no tracked field changes
                rec["LastModifiedDate"] = _fmt_ts(rand_ts(day))
                touched.add(oid)

        # 2) new opportunities
        for _ in range(rng.randint(*new_per_day)):
            oid = new_id("006")
            acc_id, acc_name = rng.choice(accounts)
            created = rand_ts(day)
            rec = {
                "Id": oid,
                "Name": f"{acc_name} - {rng.choice(_PRODUCTS)}",
                "AccountId": acc_id,
                "OwnerId": rng.choice(owners),
                "Amount": round(min(rng.lognormvariate(10.6, 0.7), 900_000), 2),
                "CurrencyIsoCode": rng.choice(["EUR"] * 6 + ["USD"] * 3 + ["GBP"]),
                "CloseDate": (day + timedelta(days=rng.randint(30, 180))).isoformat(),
                "Type": rng.choice(["New Business", "New Business", "Existing Business"]),
                "LeadSource": rng.choice(["Web", "Partner", "Event", "Outbound", None]),
                "CreatedDate": _fmt_ts(created),
                "LastModifiedDate": _fmt_ts(created),
            }
            set_stage(rec, "Prospecting", day)
            state[oid] = rec
            touched.add(oid)

        # 3) build the extract, with noise
        records = [dict(state[o]) for o in sorted(touched)]
        n_dup = int(len(records) * dup_rate)
        duplicates = [dict(r) for r in rng.sample(records, k=n_dup)] if n_dup else []
        corrupt = []
        for _ in range(rng.randint(*corrupt_per_day)):
            corrupt_seq += 1
            base = dict(rng.choice(records))
            base["Id"] = "006ZZ" + f"{corrupt_seq:013d}"
            defect = rng.choice(["null_id", "malformed_id", "unknown_stage", "negative_amount",
                                 "amount_not_numeric", "flags_inconsistent"])
            if defect == "null_id":
                base["Id"] = None
            elif defect == "malformed_id":
                base["Id"] = f"006-INVALID-{corrupt_seq}"
            elif defect == "unknown_stage":
                base["StageName"] = "Closed Maybe"
            elif defect == "negative_amount":
                base["Amount"] = -1500.0
            elif defect == "amount_not_numeric":
                base["Amount"] = "12k"
            elif defect == "flags_inconsistent":
                base.update(StageName="Closed Won", IsClosed=True, IsWon=False)
            corrupt.append(base)
        all_records = records + duplicates + corrupt
        rng.shuffle(all_records)

        truth = {k: _project(v) for k, v in state.items()}
        inserts = sum(1 for o in touched if o not in prev_truth)
        unchanged = sum(1 for o in touched if o in prev_truth and prev_truth[o] == truth[o])
        stats = {
            "rows": len(all_records),
            "unique_valid_ids": len(records),
            "duplicates": n_dup,
            "corrupt": len(corrupt),
            "expected_inserts": inserts,
            "expected_unchanged": unchanged,
            "expected_updates": len(touched) - inserts - unchanged,
        }
        yield DayExtract(day=day, records=all_records, truth=truth, stats=stats)


def write_landing(root: str, start: date, days: int, seed: int = 42, **kwargs) -> dict[str, DayExtract]:
    """Write one JSON-lines file per day under Files/landing/... (local paths only)."""
    out = {}
    for ext in simulate(start, days, seed=seed, **kwargs):
        folder = os.path.join(root, "Files", *LANDING_PARTS, f"extract_date={ext.day.isoformat()}")
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, "opportunity.json"), "w", encoding="utf-8") as fh:
            for rec in ext.records:
                fh.write(json.dumps(rec) + "\n")
        out[ext.day.isoformat()] = ext
    return out
