"""Produce per-topology medians, paired ratios and an observed critical path from a timing run."""

import argparse
import csv
import json
import statistics
from pathlib import Path

from distduck.planner import INPUT

med = statistics.median


def read(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def save(path, rows):
    with path.open("w") as f:
        w = csv.DictWriter(f, fieldnames=rows[0])
        w.writeheader()
        w.writerows(rows)


def main():
    p = argparse.ArgumentParser()
    for s in ["pairs", "sensitivity", "out"]:
        p.add_argument(s, type=Path)
    a = p.parse_args()
    a.out.mkdir(exist_ok=True, parents=True)
    data = read(a.pairs / "trials.jsonl")
    trials = {
        (r["query"], r["workers"], r["phase"], r["block"], r["arm"]): r for r in data
    }
    assert len(data) == len(trials) == 22 * 3 * 2 * 4 * 2
    overhead = read(a.pairs / "overhead.jsonl")
    fixed = {(r["query"], r["workers"]): r["seconds"] for r in overhead}
    assert len(fixed) == 66
    timings = []
    for query in sorted({r["query"] for r in data}):
        for w in (1, 2, 4):
            for phase in ("first", "warm"):
                pair = []
                for arm in ("single", "distributed"):
                    pair.append([trials[query, w, phase, b, arm] for b in range(4)])
                base, dist = pair
                ratios = [y["elapsed"] / x["elapsed"] for x, y in zip(base, dist)]
                timings.append(
                    dict(
                        query=query,
                        workers=w,
                        phase=phase,
                        single_ms=med(x["elapsed"] for x in base) * 1000,
                        distributed_ms=med(x["elapsed"] for x in dist) * 1000,
                        paired_ratio=med(ratios),
                        ratio_min=min(ratios),
                        ratio_max=max(ratios),
                        difference_ms=1000
                        * med(y["elapsed"] - x["elapsed"] for x, y in zip(base, dist)),
                        zero_input_ms=1000 * fixed[query, w],
                        plan_ms=med(x["planning"] for x in dist) * 1000,
                        single_setup_ms=1000 * med(x["setup"] for x in base),
                        distributed_setup_ms=1000 * med(x["setup"] for x in dist),
                    )
                )
    save(a.out / "query-timing.csv", timings)
    summary = []
    for phase in ("first", "warm"):
        for w in (1, 2, 4):
            cell = [r for r in timings if r["workers"] == w and r["phase"] == phase]
            summary.append(
                dict(
                    phase=phase,
                    workers=w,
                    single_ms=med(r["single_ms"] for r in cell),
                    distributed_ms=med(r["distributed_ms"] for r in cell),
                    single_sum_ms=sum(r["single_ms"] for r in cell),
                    dist_sum_ms=sum(r["distributed_ms"] for r in cell),
                    zero_ms=med(r["zero_input_ms"] for r in cell),
                    zero_min_ms=min(r["zero_input_ms"] for r in cell),
                    zero_max_ms=max(r["zero_input_ms"] for r in cell),
                    setup_ms=med(r["distributed_setup_ms"] for r in cell),
                )
            )
    save(a.out / "summary.csv", summary)
    paths = []
    for folder in sorted(a.pairs.glob("*-b0/warm")):
        plan = json.loads((folder / "plan.json").read_text())
        trace = json.loads((folder / "trace.json").read_text())
        s = plan["stages"]
        refs = plan["refs"]
        first = min(e["dispatch"] for e in trace["trace"])
        ends = {}
        longest = {}
        for stage in s:
            sid = stage["id"]
            inputs = {
                refs[int(r)]["stage"]
                for r in INPUT.findall(stage["sql"])
                if "stage" in refs[int(r)]
            }
            parents = sorted(inputs, key=lambda i: ends[i], reverse=True)
            spans = [e for e in trace["trace"] if e["stage"] == sid]
            wins = [m for m in trace["tasks"] if m["stage"] == sid]
            ready = ends[parents[0]] if parents else first
            start = min(e["dispatch"] for e in spans)
            end = max(e["ack"] for e in spans)
            ends[sid] = end
            chain = longest[parents[0]][:] if parents else []
            objs = [f for m in wins for b in m["buckets"] for f in b]
            chain.append(
                dict(
                    s=sid,
                    op=stage["operation"],
                    wait_ms=max(0, start - ready) * 1000,
                    span_ms=(end - start) * 1000,
                    objects=len(objs),
                    bytes=sum(f["bytes"] for f in objs),
                )
            )
            longest[sid] = chain
        folder_name = folder.parent.name
        q, w, _ = folder_name.split("-")
        chain = longest[s[-1]["id"]]
        total = sum(
            f["bytes"]
            for m in trace["tasks"]
            if m["stage"] != s[-1]["id"]
            for b in m["buckets"]
            for f in b
        )
        paths.append(
            dict(
                query=q,
                workers=int(w[1:]),
                exchange_bytes=total,
                critical_ms=(ends[s[-1]["id"]] - first) * 1000,
                chain=" > ".join("S" + str(x["s"]) for x in chain),
                stages=json.dumps(chain),
            )
        )
    save(a.out / "critical-path.csv", paths)
    race = read(a.sensitivity / "race.jsonl")
    assert len(race) == 66 and all(r["verified"] for r in race)
    save(
        a.out / "race.csv",
        [
            {
                k: r[k]
                for k in (
                    "query",
                    "delay",
                    "winner",
                    "distributed_start",
                    "commit",
                    "reaped",
                    "elapsed",
                    "loser_bytes",
                )
            }
            for r in race
        ],
    )
    layout = read(a.sensitivity / "layout.jsonl")
    assert len(layout) == 352 and all(r["verified"] for r in layout)
    save(a.out / "layout.csv", layout)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
