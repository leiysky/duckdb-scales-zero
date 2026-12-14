"""Human-readable ASCII and Mermaid visualizers for compiled distributed stage plans."""

from pathlib import Path

from .planner import INPUT


def _stage_inputs(stage, refs):
    ids = sorted({int(i) for i in INPUT.findall(stage["sql"])})
    items = []
    for rid in ids:
        ref = refs[rid]
        if "stage" in ref:
            edge = "broadcast" if ref.get("broadcast") else "exchange"
            items.append((f"S{ref['stage']}", edge, ref["stage"]))
        else:
            files = ref.get("files", [])
            label = Path(files[0]).parent.name if files else "source"
            if len(files) == 1 and ref.get("row_groups"):
                detail = f"{label} ({ref['row_groups']} row groups)"
            else:
                detail = f"{label} ({len(files)} file{'s' if len(files) != 1 else ''})"
            items.append((detail, "scan", None))
    return items


def _exchange_label(stage):
    keys = stage.get("keys") or []
    mode = stage.get("mode", "hash")
    if keys:
        short = ", ".join(keys[:3])
        if len(keys) > 3:
            short += f", +{len(keys) - 3}"
        return f"hash({short}) -> {stage['buckets']} buckets"
    if mode == "broadcast":
        return "broadcast -> all workers"
    if mode == "keep":
        return f"keep -> {stage['buckets']} lanes"
    if stage["operation"] == "return result":
        return "result -> 1 file"
    return f"gather -> {stage['buckets']} lane"


def format_plan_text(plan, *, show_sql=False) -> str:
    """Format a compiled distributed plan as an aligned ASCII stage summary."""
    stages = plan["stages"]
    refs = plan["refs"]
    lines = [f"Distributed Plan ({len(stages)} stages)"]
    lines.append("=" * len(lines[0]))
    for stage in stages:
        inputs = _stage_inputs(stage, refs)
        in_desc = ", ".join(
            f"{label}[{kind}]" if kind == "broadcast" else label
            for label, kind, _ in inputs
        )
        cols = ", ".join(f"{name}:{typ}" for name, typ in stage["schema"][:6])
        if len(stage["schema"]) > 6:
            cols += f", +{len(stage['schema']) - 6} cols"
        lines.append(
            f"Stage {stage['id']:>2} | {stage['operation']:<28} | "
            f"tasks={stage['tasks']} | {_exchange_label(stage)}"
        )
        if in_desc:
            lines.append(f"         inputs : {in_desc}")
        rf_cons = stage.get("rf_consumers") or []
        if rf_cons:
            rf_desc = ", ".join(
                f"S{c['build_stage']}({', '.join(c['probe_keys'])})" for c in rf_cons
            )
            lines.append(f"         rf     : <- {rf_desc}")
        lines.append(f"         output : ({cols})")
        if show_sql:
            lines.append(f"         sql    : {stage['sql']}")
    return "\n".join(lines)


def format_plan_mermaid(plan) -> str:
    """Format a compiled distributed plan as a Mermaid flowchart (bottom-to-top DAG)."""
    stages = plan["stages"]
    refs = plan["refs"]
    lines = ["flowchart BT"]
    source_nodes = {}
    for stage in stages:
        sid = f"S{stage['id']}"
        op = stage["operation"].replace('"', "'")
        ex = _exchange_label(stage).replace('"', "'")
        lines.append(f'    {sid}["Stage {stage["id"]}: {op} (tasks={stage["tasks"]})"]')
        for label, kind, upstream in _stage_inputs(stage, refs):
            if upstream is not None:
                edge = (
                    "broadcast"
                    if kind == "broadcast"
                    else _exchange_label(stages[upstream]).replace('"', "'")
                )
                lines.append(f'    S{upstream} -->|"{edge}"| {sid}')
            else:
                src_id = source_nodes.setdefault(label, f"T{len(source_nodes)}")
                safe = label.replace('"', "'")
                lines.append(f'    {src_id}[("{safe}")]')
                lines.append(f"    {src_id} --> {sid}")
        for c in stage.get("rf_consumers") or []:
            lines.append(f'    S{c["build_stage"]} -. "RF" .-> {sid}')
        if stage["id"] == stages[-1]["id"]:
            lines.append(f'    {sid} -->|"{ex}"| OUT(["Result"])')
    return "\n".join(lines)


def format_table(columns, rows, *, max_width=48) -> str:
    """Render query results as an aligned plain-text table."""

    def cell(v):
        text = "NULL" if v is None else str(v)
        if len(text) > max_width:
            return text[: max_width - 1] + "…"
        return text

    headers = [str(c) for c in columns]
    rendered = [[cell(v) for v in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in rendered:
        for i, val in enumerate(row):
            widths[i] = max(widths[i], len(val))

    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    fmt = lambda vals: (
        "| " + " | ".join(v.ljust(w) for v, w in zip(vals, widths)) + " |"
    )
    lines = [sep, fmt(headers), sep]
    lines.extend(fmt(row) for row in rendered)
    lines.append(sep)
    return "\n".join(lines)
