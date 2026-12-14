"""Compile DuckDB's exported optimized SQL into map, hash, broadcast and gather tasks."""

import re
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from .ast import Syntax, fingerprint, flat, ident, nodes
from .storage import files_sql, session_settings


@dataclass
class Flow:
    sql: str
    lanes: int
    keys: tuple = ()
    bytes_est: int | None = None

    def projected_keys(self, mapping):
        return (
            tuple(mapping[k] for k in self.keys)
            if all(k in mapping for k in self.keys)
            else ()
        )


INPUT = re.compile(r"\b__dd_input_(\d+)__\b")

PARTIAL_AGGREGATES = {
    "sum",
    "count",
    "count_star",
    "avg",
    "min",
    "max",
    "bool_and",
    "bool_or",
    "bit_and",
    "bit_or",
    "bit_xor",
    "any_value",
}


def token(i):
    return f"__dd_input_{i}__"


def const_nonneg_int(expr):
    """Extract a constant non-negative integer from a DuckDB LIMIT/OFFSET AST node."""
    if not isinstance(expr, dict):
        return None
    if expr.get("type") == "OPERATOR_CAST":
        return const_nonneg_int(expr.get("child"))
    if expr.get("type") == "VALUE_CONSTANT":
        lit = expr.get("literal")
        if isinstance(lit, dict) and lit.get("kind") == "INTEGER":
            try:
                v = int(lit["text"])
            except (KeyError, ValueError):
                return None
            return v if v >= 0 else None
        val = expr.get("value", {})
        if (
            isinstance(val, dict)
            and not val.get("is_null")
            and isinstance(val.get("value"), int)
        ):
            v = val["value"]
            if v >= 0 and not isinstance(v, bool):
                return v
    return None


class Planner:
    def __init__(self, db, tables, workers, buckets=None, broadcast_mb=8):
        self.db = db
        self.syntax = Syntax(db)
        self.tables = tables
        self.workers = workers
        self.buckets = buckets or workers
        self.broadcast_bytes = (
            int(broadcast_mb * 1024 * 1024) if broadcast_mb and broadcast_mb > 0 else 0
        )
        self.refs = []
        self.stages = []
        self.needed = defaultdict(set)
        self.aggregates = {
            r[0]
            for r in db.execute(
                "SELECT DISTINCT function_name FROM duckdb_functions() WHERE function_type='aggregate'"
            ).fetchall()
        }
        self.paths = {p: t for t, table in tables.items() for p in table["files"]}
        self.ctes = {}

    def schema(self, sql):
        bound = INPUT.sub(lambda m: files_sql([], self.refs[int(m[1])]["schema"]), sql)
        return [row[:2] for row in self.db.execute("DESCRIBE " + bound).fetchall()]

    def reference(self, record, lanes, keys=(), bytes_est=None):
        idx = len(self.refs)
        self.refs.append(record)
        return Flow("SELECT * FROM " + token(idx), lanes, tuple(keys), bytes_est)

    def seal(self, flow, operation, keys=(), mode="hash"):
        schema = self.schema(flow.sql)
        lanes = self.buckets if keys else (flow.lanes if mode == "keep" else 1)
        idx = len(self.stages)
        self.stages.append(
            {
                "id": idx,
                "operation": operation,
                "sql": flow.sql,
                "tasks": flow.lanes,
                "mode": mode,
                "buckets": lanes,
                "keys": list(keys),
                "schema": schema,
            }
        )
        return self.reference(
            {"stage": idx, "schema": schema},
            lanes,
            flow.keys if mode == "keep" else keys,
            bytes_est=flow.bytes_est,
        )

    def broadcast(self, flow, kind, lanes):
        output = self.seal(flow, f"{kind} broadcast", mode="broadcast")
        self.refs[-1]["broadcast"] = True
        return Flow(output.sql, lanes, (), flow.bytes_est)

    def compile(self, statement):
        self.exported = self.syntax.bound_sql(statement)
        root = self.syntax.parse(self.exported)
        for n in nodes(root):
            if n.get("class") == "COLUMN_REF" and len(n["column_names"]) == 2:
                a, c = n["column_names"]
                self.needed[a].add(c)
        result = self.select(root)
        if result.lanes > 1:
            result = self.seal(result, "collect result")
        self.seal(result, "return result")
        return {
            "refs": self.refs,
            "stages": self.stages,
            "settings": session_settings(self.db),
        }

    def alias(self, flow, ref):
        alias, columns = ref["alias"], ref["column_name_alias"]
        if not columns:
            columns = [n for n, _ in self.schema(flow.sql)]
        keep = [(n, flat((alias, n))) for n in columns if n in self.needed[alias]]
        selection = (
            ", ".join(f"{ident(n)} AS {ident(k)}" for n, k in keep)
            or "1 AS __row_present"
        )
        names = ", ".join(map(ident, columns))
        mapping = {ident(old): ident(new) for old, new in keep}
        return Flow(
            f"SELECT {selection} FROM ({flow.sql}) AS src({names})",
            flow.lanes,
            flow.projected_keys(mapping),
            flow.bytes_est,
        )

    def _source_bytes(self, table, paths):
        sizes = table.get("sizes")
        total = 0
        for p in paths:
            if sizes and p in sizes:
                total += sizes[p]
            else:
                path = Path(p)
                if path.exists():
                    total += path.stat().st_size
                else:
                    return None
        return total

    def relation(self, ref):
        kind = ref["type"]
        if kind == "JOIN":
            return self.join(ref)
        if kind == "TABLE_FUNCTION":
            fn = ref["function"]
            if fn["function_name"] != "read_parquet":
                raise ValueError(f"unsupported source {fn['function_name']}")
            paths = [
                n["literal"]["text"]
                for n in nodes(fn["arguments"][0]["expression"])
                if n.get("literal", {}).get("kind") == "STRING"
            ]
            if not paths or any(p not in self.paths for p in paths):
                raise ValueError(
                    "scan references files outside the frozen input snapshot"
                )
            tables = {self.paths[p] for p in paths}
            if len(tables) != 1:
                raise ValueError("source must belong to one frozen snapshot table")
            table = self.tables[tables.pop()]
            if sorted(paths) != sorted(table["files"]):
                raise ValueError("scan does not match the input snapshot")
            bytes_est = self._source_bytes(table, paths)
            flow = self.reference(
                {**table, "files": paths}, self.workers, bytes_est=bytes_est
            )
        elif kind == "SUBQUERY":
            flow = self.select(ref["subquery"]["node"])
        elif kind == "BASE_TABLE":
            flow = self.ctes[ref["table_name"]]
        else:
            raise ValueError(f"unsupported relation {kind}")
        return self.alias(flow, ref)

    def _can_broadcast_small(self, build, probe):
        if self.broadcast_bytes <= 0 or probe.lanes <= 1:
            return False
        if build.bytes_est is None or build.bytes_est > self.broadcast_bytes:
            return False
        return probe.bytes_est is None or probe.bytes_est > build.bytes_est * 4

    def join(self, ref):
        left, right = self.relation(ref["left"]), self.relation(ref["right"])
        condition = ref.get("condition")
        kind = ref["join_type"]
        keys = [[], []]
        schemas = [dict(self.schema(f.sql)) for f in (left, right)]

        def conjuncts(n):
            if n and n.get("type") == "CONJUNCTION_AND":
                for x in n["children"]:
                    yield from conjuncts(x)
            elif n:
                yield n

        for c in conjuncts(condition):
            if c["type"] not in ("COMPARE_EQUAL", "COMPARE_NOT_DISTINCT_FROM"):
                continue
            if kind == "MARK" and c["type"] != "COMPARE_NOT_DISTINCT_FROM":
                continue
            a, b = c["left"], c["right"]
            if any(
                x.get("class") != "COLUMN_REF" or len(x["column_names"]) != 2
                for x in (a, b)
            ):
                continue
            left_column, right_column = flat(a["column_names"]), flat(b["column_names"])
            if left_column not in schemas[0]:
                left_column, right_column = right_column, left_column
            if (
                left_column in schemas[0]
                and right_column in schemas[1]
                and schemas[0][left_column] == schemas[1][right_column]
            ):
                keys[0].append(ident(left_column))
                keys[1].append(ident(right_column))

        def exchange(flow, side, columns):
            if columns and tuple(columns) == flow.keys and flow.lanes == self.buckets:
                return flow
            return self.seal(flow, f"{kind} {side} exchange", columns)

        broadcast_side = None
        if keys[0]:
            if kind in ("INNER", "LEFT", "SEMI", "ANTI", "MARK") and (
                self._can_broadcast_small(right, left)
            ):
                right = self.broadcast(right, kind, left.lanes)
                broadcast_side = "right"
            elif kind in ("INNER", "RIGHT", "RIGHT_SEMI", "RIGHT_ANTI") and (
                self._can_broadcast_small(left, right)
            ):
                left = self.broadcast(left, kind, right.lanes)
                broadcast_side = "left"
            else:
                left = exchange(left, "left", keys[0])
                right = exchange(right, "right", keys[1])
        elif kind == "FULL":
            left = self.seal(left, "FULL left gather")
            right = self.seal(right, "FULL right gather")
        elif kind.startswith("RIGHT") or (
            kind == "INNER" and left.lanes == 1 and right.lanes > 1
        ):
            left = self.broadcast(left, kind, right.lanes)
            broadcast_side = "left"
        else:
            # Every probe sees the entire build, including NULL and the empty set.
            right = self.broadcast(right, kind, left.lanes)
            broadcast_side = "right"
        cols = {
            "SEMI": "l.*",
            "ANTI": "l.*",
            "RIGHT_SEMI": "r.*",
            "RIGHT_ANTI": "r.*",
            "MARK": "l.*, __mark_join_marker",
        }.get(kind, "l.*, r.*")
        on = " ON " + self.syntax.expression(condition) if condition else ""
        join = f"JOIN BY (TYPE {kind})" if condition else "CROSS JOIN"
        if kind == "FULL":
            output_keys = ()
        elif broadcast_side == "left" or kind.startswith("RIGHT"):
            output_keys = right.keys
        elif broadcast_side == "right" or keys[0]:
            output_keys = left.keys
        else:
            output_keys = left.keys or right.keys
        return Flow(
            f"SELECT {cols} FROM ({left.sql}) l {join} ({right.sql}) r{on}",
            left.lanes,
            output_keys,
            bytes_est=None,
        )

    def _compile_ctes(self, n):
        for entry in n.get("cte_map", {}).get("map", []):
            self.ctes[entry["key"]] = self.seal(
                self.select(entry["value"]["query_node"]),
                "materialize CTE",
                mode="keep",
            )

    def _apply_order_limit(self, flow, order_clauses, limit_mod, original_labels):
        if not order_clauses and not limit_mod:
            return flow
        suffix = []
        if order_clauses:
            suffix.append("ORDER BY " + ", ".join(order_clauses))
        limit_expr = limit_mod.get("limit") if limit_mod else None
        offset_expr = limit_mod.get("offset") if limit_mod else None
        if limit_expr:
            suffix.append("LIMIT " + self.syntax.expression(limit_expr))
        if offset_expr:
            suffix.append("OFFSET " + self.syntax.expression(offset_expr))

        if flow.lanes > 1:
            # Push partial ORDER BY ... LIMIT (limit + offset) down to every lane
            # before the single-lane gather to cut distributed Top-K shuffle traffic.
            is_row_count = (
                limit_mod is None
                or limit_mod.get("limit_type", "ROW_COUNT") == "ROW_COUNT"
            )
            limit_val = (
                const_nonneg_int(limit_expr) if (limit_expr and is_row_count) else None
            )
            offset_val = (
                const_nonneg_int(offset_expr) if (offset_expr and is_row_count) else 0
            )
            if limit_val is not None and offset_val is not None:
                local_limit = limit_val + offset_val
                local_suffix = []
                if order_clauses:
                    local_suffix.append("ORDER BY " + ", ".join(order_clauses))
                local_suffix.append(f"LIMIT {local_limit}")
                flow = Flow(
                    f"SELECT * FROM ({flow.sql}) topk " + " ".join(local_suffix),
                    flow.lanes,
                    flow.keys,
                )
            flow = self.seal(flow, "global ordering and limit")
        projection = ", ".join(map(ident, original_labels))
        return Flow(
            f"SELECT {projection} FROM ({flow.sql}) o " + " ".join(suffix),
            1,
        )

    def _set_operation(self, n):
        self._compile_ctes(n)
        kind = n.get("setop_type")
        if kind not in ("UNION", "INTERSECT", "EXCEPT"):
            raise ValueError(f"unsupported set operation {kind}")
        is_all = bool(n.get("setop_all"))
        op = f"{kind} ALL" if is_all else kind
        raw_children = n.get("children") or [n["left"], n["right"]]
        children = [self.select(child) for child in raw_children]
        schemas = [self.schema(c.sql) for c in children]
        out_cols = [ident(name) for name, _ in schemas[0]]

        if all(c.lanes == 1 for c in children):
            lanes = 1
            keys = ()
        elif kind == "UNION" and is_all and len({c.lanes for c in children}) == 1:
            lanes = children[0].lanes
            keys = ()
        else:
            aligned = []
            for child, schema in zip(children, schemas):
                cols = [ident(name) for name, _ in schema]
                if child.keys == tuple(cols) and child.lanes == self.buckets:
                    aligned.append(child)
                else:
                    aligned.append(self.seal(child, f"{op} exchange", cols))
            children = aligned
            lanes = self.buckets
            keys = tuple(out_cols)

        combined = f" {op} ".join(f"({c.sql})" for c in children)
        flow = Flow(combined, lanes, keys)

        order_clauses = []
        limit_mod = None
        distinct_mod = None
        for mod in n.get("modifiers", []):
            mtype = mod["type"]
            if mtype == "ORDER_MODIFIER":
                for order in mod["orders"]:
                    direction = {"ASCENDING": "ASC", "DESCENDING": "DESC"}[
                        order["type"]
                    ]
                    order_clauses.append(
                        f"{self.syntax.expression(order['expression'])} {direction} {order['null_order']}"
                    )
            elif mtype == "LIMIT_MODIFIER":
                limit_mod = mod
            elif mtype == "DISTINCT_MODIFIER":
                distinct_mod = mod
            else:
                raise ValueError(f"unsupported modifier {mtype}")

        if distinct_mod is not None:
            if flow.lanes > 1:
                flow = Flow(f"SELECT DISTINCT * FROM ({flow.sql}) d_pre", flow.lanes)
                flow = self.seal(flow, "distinct exchange", out_cols)
            flow = Flow(
                f"SELECT DISTINCT * FROM ({flow.sql}) d_fin",
                flow.lanes,
                tuple(out_cols) if flow.lanes > 1 else (),
            )
        if order_clauses or limit_mod:
            original_labels = [name for name, _ in schemas[0]]
            flow = self._apply_order_limit(
                flow, order_clauses, limit_mod, original_labels
            )
        return flow

    def _common_window_partitions(self, win_nodes, groups):
        if not win_nodes or not all(w.get("partitions") for w in win_nodes):
            return []
        fp_to_expr = {}
        common = []
        for p in win_nodes[0]["partitions"]:
            fp = fingerprint(p)
            if fp not in fp_to_expr:
                fp_to_expr[fp] = p
                common.append(fp)
        for w in win_nodes[1:]:
            fps = {fingerprint(p) for p in w["partitions"]}
            common = [fp for fp in common if fp in fps]
        if groups:
            group_fps = {fingerprint(g) for g in groups}
            common = [fp for fp in common if fp in group_fps]
        keys = []
        for fp in common:
            expr = fp_to_expr[fp]
            if any(
                c.get("class") == "FUNCTION" and c["function_name"] in self.aggregates
                for c in nodes(expr)
            ):
                continue
            keys.append(self.syntax.expression(expr))
        return keys

    def select(self, n):
        if n["type"] == "SET_OPERATION_NODE":
            return self._set_operation(n)
        if (
            n["type"] != "SELECT_NODE"
            or n.get("having")
            or n.get("qualify")
            or n.get("sample")
        ):
            raise ValueError("unsupported optimized SELECT shape")
        self._compile_ctes(n)
        if n["from_table"]["type"] in ("EXPRESSION_LIST", "EMPTY"):
            return Flow(self.syntax.sql(n), 1)
        src = self.relation(n["from_table"])
        if n["where_clause"]:
            where = self.syntax.expression(n["where_clause"])
            src = Flow(
                f"SELECT * FROM ({src.sql}) w WHERE {where}",
                src.lanes,
                src.keys,
                src.bytes_est,
            )
        exprs = list(n["select_list"])
        labels = [
            e.get("alias")
            or (e["column_names"][-1] if e.get("class") == "COLUMN_REF" else None)
            for e in exprs
        ]
        if not all(labels):
            raise ValueError("optimized projections must name their outputs")
        original_labels = list(labels)
        order_clauses = []
        limit_mod = None
        distinct_mod = None
        order_mod = None
        for mod in n["modifiers"]:
            if mod["type"] == "ORDER_MODIFIER":
                order_mod = mod
                for i, order in enumerate(mod["orders"]):
                    name = f"__dd_sort{i}"
                    labels.append(name)
                    exprs.append(order["expression"])
                    direction = {"ASCENDING": "ASC", "DESCENDING": "DESC"}[
                        order["type"]
                    ]
                    order_clauses.append(
                        f"{ident(name)} {direction} {order['null_order']}"
                    )
            elif mod["type"] == "LIMIT_MODIFIER":
                limit_mod = mod
            elif mod["type"] == "DISTINCT_MODIFIER":
                distinct_mod = mod
            else:
                raise ValueError(f"unsupported modifier {mod['type']}")
        groups = n["group_expressions"]
        if n["group_sets"] not in ([], [list(range(len(groups)))]):
            raise ValueError("unsupported grouping sets")
        aggs = {}
        for expr in exprs:
            for call in nodes(expr):
                if (
                    call.get("class") == "FUNCTION"
                    and call["function_name"] in self.aggregates
                ):
                    aggs[fingerprint(call)] = call
        replacements = {}
        group_by = ""
        win_nodes = [
            node for e in exprs for node in nodes(e) if node.get("class") == "WINDOW"
        ]
        has_window = bool(win_nodes)
        if has_window:
            part_keys = self._common_window_partitions(win_nodes, groups)
            if part_keys:
                if src.lanes > 1 and (
                    tuple(part_keys) != src.keys or src.lanes != self.buckets
                ):
                    src = self.seal(src, "window partition exchange", part_keys)
            elif src.lanes > 1:
                src = self.seal(src, "window input gather")
            if groups:
                group_by = " GROUP BY " + ", ".join(
                    self.syntax.expression(e) for e in groups
                )
        elif groups or aggs:
            src, replacements, group_by = self.aggregate(src, groups, aggs)

        distinct_prefix = ""
        post_distinct = False
        distinct_on_local_order = ""
        if distinct_mod is not None:
            raw_targets = distinct_mod.get("distinct_on_targets") or []
            if (
                order_mod is None
                and not has_window
                and not groups
                and not aggs
                and (
                    not raw_targets
                    or {fingerprint(t) for t in raw_targets}
                    == {fingerprint(e) for e in n["select_list"]}
                )
            ):
                # Pure SELECT DISTINCT: pre-deduplicate locally, hash-exchange, then final distinct.
                distinct_prefix = "DISTINCT "
                post_distinct = True
            else:
                targets = [self.syntax.expression(t, replacements) for t in raw_targets]
                if (
                    targets
                    and src.lanes > 1
                    and not has_window
                    and not groups
                    and not aggs
                ):
                    if tuple(targets) != src.keys or src.lanes != self.buckets:
                        src = self.seal(src, "distinct-on exchange", targets)
                elif src.lanes > 1:
                    src = self.seal(src, "distinct gather")
                if targets:
                    distinct_prefix = f"DISTINCT ON ({', '.join(targets)}) "
                    if order_mod is not None:
                        local_orders = []
                        for order in order_mod["orders"]:
                            direction = {"ASCENDING": "ASC", "DESCENDING": "DESC"}[
                                order["type"]
                            ]
                            local_orders.append(
                                f"{self.syntax.expression(order['expression'], replacements)} {direction} {order['null_order']}"
                            )
                        distinct_on_local_order = " ORDER BY " + ", ".join(local_orders)
                else:
                    distinct_prefix = "DISTINCT "

        select = ", ".join(
            f"{self.syntax.expression(e, replacements)} AS {ident(name)}"
            for e, name in zip(exprs, labels)
        )
        mapping = {}
        for e, label in zip(exprs, labels):
            resolved = replacements.get(fingerprint(e), e)
            if resolved.get("class") == "COLUMN_REF":
                col = resolved["column_names"]
                mapping[ident(flat(col) if len(col) == 2 else col[0])] = ident(label)
        flow = Flow(
            f"SELECT {distinct_prefix}{select} FROM ({src.sql}) p{group_by}{distinct_on_local_order}",
            src.lanes,
            src.projected_keys(mapping),
            None if (groups or aggs or has_window) else src.bytes_est,
        )
        if post_distinct and flow.lanes > 1:
            out_cols = [ident(name) for name in labels]
            if flow.keys != tuple(out_cols) or flow.lanes != self.buckets:
                flow = self.seal(flow, "distinct exchange", out_cols)
            flow = Flow(
                f"SELECT DISTINCT * FROM ({flow.sql}) d",
                flow.lanes,
                tuple(out_cols),
            )
        if order_clauses or limit_mod:
            flow = self._apply_order_limit(
                flow, order_clauses, limit_mod, original_labels
            )
        return flow

    def aggregate(self, src, groups, aggs):
        render = self.syntax.expression
        grouping = [render(e) for e in groups]
        group_by = " GROUP BY " + ", ".join(grouping) if groups else ""
        if any(
            c["function_name"] not in PARTIAL_AGGREGATES
            or c["distinct"]
            or c["order_bys"]["orders"]
            for c in aggs.values()
        ):
            return self.seal(src, "raw grouped exchange", grouping), {}, group_by
        keys = [f"__dd_g{i}" for i in range(len(groups))]
        parts = [f"{sql} AS {k}" for sql, k in zip(grouping, keys)]
        replacements = {
            fingerprint(e): self.syntax.expr(k) for e, k in zip(groups, keys)
        }
        for i, (key, call) in enumerate(aggs.items()):
            name = call["function_name"]
            state = f"__dd_a{i}"
            if name == "avg":
                arg = render(call["arguments"][0]["expression"])
                filt = (
                    f" FILTER (WHERE {render(call['filter'])})"
                    if call["filter"]
                    else ""
                )
                parts.extend(
                    [f"sum({arg}){filt} AS {state}", f"count({arg}){filt} AS {state}_n"]
                )
                final = f"CAST(sum({state}) AS DOUBLE) / NULLIF(sum({state}_n),0)"
            else:
                parts.append(f"{render(call)} AS {state}")
                if name.startswith("count"):
                    final = f"CAST(coalesce(sum({state}),0) AS BIGINT)"
                else:
                    final = f"{name}({state})"
            replacements[key] = self.syntax.expr(final)
        partial = Flow(
            f"SELECT {', '.join(parts)} FROM ({src.sql}) a{group_by}", src.lanes
        )
        merged = self.seal(
            partial, "partial aggregate exchange", [ident(k) for k in keys]
        )
        group_by = " GROUP BY " + ", ".join(keys) if keys else ""
        return merged, replacements, group_by
