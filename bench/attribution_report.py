"""Verify interval accounting and summarize the one-worker instrumented and ordinary paths."""

import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from report import read, save


def main():
    p = argparse.ArgumentParser()
    for name in ("barriers", "resident", "original", "out"):
        p.add_argument(name, type=Path)
    a = p.parse_args()
    stages = defaultdict(list)
    for s in read(a.barriers / "stages.jsonl"):
        stages[s["query"], s["block"], s["phase"], s["arm"]].append(s)
    trials = read(a.barriers / "trials.jsonl")
    assert (
        len(trials)
        == len({(t["query"], t["block"], t["phase"], t["arm"]) for t in trials})
        == 528
    )
    rows = []
    for t in trials:
        q, b, ph, arm = t["query"], t["block"], t["phase"], t["arm"]
        if arm == "single":
            continue
        group = stages[q, b, ph, arm]
        sums = {
            k: sum(s[k] for s in group)
            for k in ("ready_idle", "handoff", "worker", "commit_ack")
        }
        interface = sum(
            t[k] for k in ("before_first", "after_last", "result_read", "planning")
        )
        assert abs(t["elapsed"] - sum(sums.values()) - interface) < 1e-6
        times = defaultdict(float)
        peak = 0
        for s in group:
            for e in s["samples"]:
                key = e["phase"]
                if key == "parquet_write":
                    key = "final_write" if s["final"] else "exchange_write"
                for name, v in (
                    ("wall", e["wall"]),
                    ("cpu", e["cpu"]),
                    ("read_sys", e["io"]["total_read_time"]),
                    ("write_sys", e["io"]["total_write_time"]),
                    ("read_bytes", e["io"]["total_bytes_read"]),
                    ("write_bytes", e["io"]["total_bytes_written"]),
                ):
                    times[f"{key}_{name}"] += v
                peak = max(peak, e["spill_peak"])
        row = dict(
            query=q,
            block=b,
            phase=ph,
            arm=arm,
            elapsed=t["elapsed"],
            planning=t["planning"],
            ready_idle=sums["ready_idle"],
            handoff=sums["handoff"],
            commit_ack=sums["commit_ack"],
            schedule=sums["ready_idle"] + sums["handoff"] + sums["commit_ack"],
            worker=sums["worker"],
            other_coord=t["before_first"] + t["after_last"],
            result_read=t["result_read"],
            peak_spill=peak,
        )
        for key in ("exchange_read", "compute", "exchange_write", "final_write"):
            for suffix in (
                "wall",
                "cpu",
                "read_sys",
                "write_sys",
                "read_bytes",
                "write_bytes",
            ):
                row[f"{key}_{suffix}"] = times[f"{key}_{suffix}"]
        row["probe_extra"] = (
            sums["worker"] - sum(v for k, v in times.items() if k.endswith("_wall"))
            if arm == "split"
            else 0
        )
        assert row["probe_extra"] >= -1e-6
        rows.append(row)
    save(a.out / "wall-accounting.csv", rows)
    mem = read(a.resident / "trials.jsonl")
    assert len(mem) == len(
        {(r["query"], r["block"], r["phase"]) for r in mem}
    ) == 176 and all(r["verified"] for r in mem)
    original = read(a.original / "trials.jsonl")
    by_query = []
    for query in sorted({t["query"] for t in trials}):

        def chosen(t):
            return t["query"] == query and t["phase"] == "warm"

        arms = {
            name: sorted(
                [t for t in trials if chosen(t) and t["arm"] == name],
                key=lambda t: t["block"],
            )
            for name in ("single", "ordinary", "split")
        }
        resident = [t for t in mem if chosen(t)]
        old = {
            name: sorted(
                [
                    t
                    for t in original
                    if chosen(t) and t["workers"] == 1 and t["arm"] == name
                ],
                key=lambda t: t["block"],
            )
            for name in ("single", "distributed")
        }
        base = arms["single"]
        normal = arms["ordinary"]
        split = arms["split"]
        row = dict(
            query=query,
            old_single=median(t["elapsed"] for t in old["single"]),
            old_distributed=median(t["elapsed"] for t in old["distributed"]),
            old_paired_gap=median(
                y["elapsed"] - x["elapsed"]
                for x, y in zip(old["single"], old["distributed"])
            ),
            single=median(t["elapsed"] for t in base),
            ordinary=median(t["elapsed"] for t in normal),
            paired_gap=median(
                y["elapsed"] - x["elapsed"] for x, y in zip(base, normal)
            ),
            split=median(t["elapsed"] for t in split),
            split_minus_ordinary=median(
                y["elapsed"] - x["elapsed"] for x, y in zip(normal, split)
            ),
            resident=median(t["elapsed"] for t in resident),
        )
        for k in ("ordinary", "split"):
            ss = [t for t in rows if chosen(t) and t["arm"] == k]
            for field in (
                "planning",
                "schedule",
                "ready_idle",
                "handoff",
                "commit_ack",
                "result_read",
                "other_coord",
                "worker",
                "exchange_read_wall",
                "exchange_write_wall",
                "final_write_wall",
                "compute_wall",
                "probe_extra",
                "exchange_read_cpu",
                "exchange_write_cpu",
                "exchange_read_read_sys",
                "exchange_write_write_sys",
            ):
                row[f"{k}_{field}"] = median(t[field] for t in ss)
        by_query.append(row)
    save(a.out / "attribution-query.csv", by_query)
    # Arithmetic block means give an additive budget over a complete 22-query suite.
    ss = {
        arm: [t for t in rows if t["arm"] == arm and t["phase"] == "warm"]
        for arm in ("ordinary", "split")
    }
    suite = {
        k: {
            field: sum(t[field] for t in ss[k]) / 4
            for field in ss[k][0]
            if field not in ("query", "phase", "arm", "block", "peak_spill")
        }
        for k in ss
    }
    suite["single"] = (
        sum(
            t["elapsed"]
            for t in trials
            if t["phase"] == "warm" and t["arm"] == "single"
        )
        / 4
    )
    suite["resident"] = sum(t["elapsed"] for t in mem if t["phase"] == "warm") / 4
    suite["peak_resident_scratch"] = max(
        s["spill_bytes"] for t in mem for s in t["samples"]
    )
    suite["peak_probe_scratch"] = max(r["peak_spill"] for r in rows)
    (a.out / "attribution-suite.json").write_text(json.dumps(suite, indent=2))
    print(
        "ordinary, split, resident, standalone, seconds across 22 queries",
        suite["ordinary"]["elapsed"],
        suite["split"]["elapsed"],
        suite["resident"],
        suite["single"],
    )


if __name__ == "__main__":
    main()
