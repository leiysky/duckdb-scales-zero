"""Build human-readable stage graphs and per-task object inventories from committed manifests."""

import argparse
import csv
import gzip
import json
import re
from pathlib import Path

import duckdb

from distduck.planner import INPUT


def summarize(folder, out, source_rows):
    plan = json.loads((folder / "plan.json").read_text())
    trace = json.loads((folder / "trace.json").read_text())
    stages, refs = plan["stages"], plan["refs"]
    wins = {(m["stage"], m["task"]): m for m in trace["tasks"]}
    tasks = []
    summary = []
    for s in stages:
        sid = s["id"]
        used = sorted(set(map(int, INPUT.findall(s["sql"]))))
        graph = ", ".join(
            f"S{refs[r]['stage']}"
            if "stage" in refs[r]
            else Path(refs[r]["files"][0]).parent.name
            for r in used
        )
        ops = []
        for label, regex in [
            ("sort", r"\bORDER BY\b"),
            ("LIMIT", r"\bLIMIT\b"),
            ("OFFSET", r"\bOFFSET\b"),
            ("group or aggregate", r'\bGROUP BY\b|\b(?:sum|count|avg|min|max|count_star)"?\('),
            ("join", r"\bJOIN\b"),
            ("filter", r"\bWHERE\b"),
        ]:
            if re.search(regex, s["sql"], re.I):
                ops.append(label)
        rows_in = rows_out = nobj = 0
        pids = set()
        for t in range(s["tasks"]):
            actual = wins[sid, t]
            inputs = []
            for r in used:
                ref = refs[r]
                if "files" in ref:
                    inputs.extend(
                        dict(path=p, rows=source_rows[p], source="table")
                        for p in ref["files"][t :: s["tasks"]]
                    )
                else:
                    up = ref["stage"]
                    for i in range(stages[up]["tasks"]):
                        m = wins[up, i]
                        inputs.extend(
                            dict(**f, producer=f"S{up}/T{i}", attempt=m["attempt"])
                            for f in m["buckets"][0 if ref.get("broadcast") else t]
                        )
            outputs = [
                dict(**f, bucket=b)
                for b, files in enumerate(actual["buckets"])
                for f in files
            ]
            input_rows = sum(f["rows"] for f in inputs)
            output_rows = sum(f["rows"] for f in outputs)
            rows_in += input_rows
            rows_out += output_rows
            nobj += len(outputs)
            pids.add(actual["pid"])
            tasks.append(
                dict(
                    stage=sid,
                    task=t,
                    pid=actual["pid"],
                    attempt=actual["attempt"],
                    inputs=inputs,
                    input_rows=input_rows,
                    outputs=outputs,
                    output_rows=output_rows,
                )
            )
        summary.append(
            dict(
                stage=sid,
                parents=graph,
                operation=s["operation"],
                tasks=s["tasks"],
                pids=sorted(pids),
                input_rows=rows_in,
                output_rows=rows_out,
                objects=nobj,
                manifests=s["tasks"],
                operators=", ".join(ops) or "project or gather",
            )
        )
    return summary, tasks, plan


def main():
    p = argparse.ArgumentParser()
    p.add_argument("root", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("--paired", action="store_true")
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    dirs = sorted(a.root.glob("Q*-w*-b0"))

    def source(d):
        return d / "warm" if a.paired else d

    src = {
        f
        for d in dirs
        for r in json.loads((source(d) / "plan.json").read_text())["refs"]
        for f in r.get("files", [])
    }
    db = duckdb.connect(config={"threads": 1})
    counts = dict(
        db.execute(
            "SELECT file_name,num_rows FROM parquet_file_metadata(?)", [sorted(src)]
        ).fetchall()
    )
    assert len(counts) == len(src)
    table = []
    heading = [
        "|Query|Workers|Stages|Worker PIDs|Data objects¹|Task manifests|Single-task stages and operators|",
        "|---|---:|---:|---:|---:|---:|---|",
    ]
    wide = [
        "# Executed stages by worker count",
        "",
        "Stages appear in dependency order. ¹ Data objects include final results. Each producer task commits one manifest.",
        "",
        *heading,
    ]
    detail = a.out / "detail"
    detail.mkdir(exist_ok=True)
    for d in dirs:
        q, w, _ = d.name.split("-")
        workers = int(w[1:])
        stages, tasks, plan = summarize(source(d), a.out, counts)
        name = f"{q}-{w}"
        pids = {t["pid"] for t in tasks}
        if workers > 1:
            assert len(pids) > 1 and any(s["tasks"] > 1 for s in stages), name
        central = ", ".join(
            f"S{s['stage']} {s['operators']}" for s in stages if s["tasks"] == 1
        )
        if workers == 1:
            central = "Single worker (see stage details)"
        archive = f"{name}.json.gz"
        with gzip.open(detail / archive, "wt") as f:
            json.dump(
                dict(query=q, workers=workers, stages=stages, tasks=tasks, plan=plan),
                f,
                ensure_ascii=False,
            )
        lines = [
            f"# {q} with {workers} {'worker' if workers == 1 else 'workers'}",
            "",
            f"[Task files, row counts, process IDs, bucket IDs and stage SQL (gzipped JSON)]({archive})",
            "",
            "|Stage|Input tables or stages|Output operation|Tasks|Worker PIDs|Input rows¹|Output rows|Objects written²|Committed manifests|Operators|",
            "|---|---|---|---:|---|---:|---:|---:|---:|---|",
        ]
        for s in stages:
            lines.append(
                f"|S{s['stage']}|{s['parents']}|{s['operation']}|{s['tasks']}|{', '.join(map(str, s['pids']))}|{s['input_rows']:,}|{s['output_rows']:,}|{s['objects']}|{s['manifests']}|{s['operators']}|"
            )
        lines += [
            "",
            "¹ Input rows count all rows in the files assigned to each task, before filtering. Disk I/O is measured separately.",
            "² The final stage writes the result. Earlier stages write exchange data. The task manifests list empty buckets.",
        ]
        (detail / f"{name}.md").write_text("\n".join(lines) + "\n")
        nums = sum(s["objects"] for s in stages)
        manifests = len(tasks)
        wide.append(
            f"|[{q}](detail/{name}.md)|{workers}|{len(stages)}|{len(pids)}|{nums}|{manifests}|{central}|"
        )
        table.append(
            dict(
                query=q,
                workers=workers,
                stages=len(stages),
                worker_pids=len(pids),
                data_objects=nums,
                exchange_objects=nums - stages[-1]["objects"],
                task_manifests=manifests,
                central=central,
            )
        )
    (a.out / "stages.md").write_text("\n".join(wide) + "\n")
    with (a.out / "stages.csv").open("w") as f:
        w = csv.DictWriter(f, fieldnames=list(table[0]))
        w.writeheader()
        w.writerows(table)
    print(len(table), "graphs;", sum(r["task_manifests"] for r in table), "commits")


if __name__ == "__main__":
    main()
