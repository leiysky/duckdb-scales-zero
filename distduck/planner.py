"""Compile DuckDB's exported optimized SQL into map, hash and gather tasks."""

import re
from collections import defaultdict
from dataclasses import dataclass

from .ast import Syntax, fingerprint, flat, ident, nodes
from .storage import files_sql, session_settings


@dataclass
class Flow:
    sql: str
    lanes: int
    keys: tuple = ()

    def projected_keys(self, mapping):
        return (
            tuple(mapping[k] for k in self.keys)
            if all(k in mapping for k in self.keys)
            else ()
        )


INPUT = re.compile(r"\b__dd_input_(\d+)__\b")


def token(i):
    return f"__dd_input_{i}__"


class Planner:
    def __init__(self, db, tables, workers, buckets=None):
        self.db = db
        self.syntax = Syntax(db)
        self.tables = tables
        self.workers = workers
        self.buckets = buckets or workers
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

    def reference(self, record, lanes, keys=()):
        idx = len(self.refs)
        self.refs.append(record)
        return Flow("SELECT * FROM " + token(idx), lanes, tuple(keys))

    def seal(self, flow, operation, keys=(), mode="hash"):
        schema = self.schema(flow.sql)
        lanes = self.buckets if keys else (flow.lanes if mode == "keep" else 1)
        idx = len(self.stages)
        self.stages.append(
            dict(
                id=idx,
                operation=operation,
                sql=flow.sql,
                tasks=flow.lanes,
                mode=mode,
                buckets=lanes,
                keys=list(keys),
                schema=schema,
            )
        )
        return self.reference(
            dict(stage=idx, schema=schema), lanes, flow.keys if mode == "keep" else keys
        )

    def broadcast(self, flow, kind, lanes):
        output = self.seal(flow, f"{kind} broadcast", mode="broadcast")
        self.refs[-1]["broadcast"] = True
        return Flow(output.sql, lanes)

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
        return dict(
            refs=self.refs, stages=self.stages, settings=session_settings(self.db)
        )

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
        )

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
            flow = self.reference({**table, "files": paths}, self.workers)
        elif kind == "SUBQUERY":
            flow = self.select(ref["subquery"]["node"])
        elif kind == "BASE_TABLE":
            flow = self.ctes[ref["table_name"]]
        else:
            raise ValueError(f"unsupported relation {kind}")
        return self.alias(flow, ref)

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

        if keys[0]:
            left = exchange(left, "left", keys[0])
            right = exchange(right, "right", keys[1])
        elif kind == "FULL":
            left = self.seal(left, "FULL left gather")
            right = self.seal(right, "FULL right gather")
        elif kind.startswith("RIGHT") or (
            kind == "INNER" and left.lanes == 1 and right.lanes > 1
        ):
            left = self.broadcast(left, kind, right.lanes)
        else:
            # Every probe sees the entire build, including NULL and the empty set.
            right = self.broadcast(right, kind, left.lanes)
        cols = {
            "SEMI": "l.*",
            "ANTI": "l.*",
            "RIGHT_SEMI": "r.*",
            "RIGHT_ANTI": "r.*",
            "MARK": "l.*, __mark_join_marker",
        }.get(kind, "l.*, r.*")
        on = " ON " + self.syntax.expression(condition) if condition else ""
        join = f"JOIN BY (TYPE {kind})" if condition else "CROSS JOIN"
        output_keys = (
            right.keys
            if kind.startswith("RIGHT") or (not keys[0] and not left.keys)
            else left.keys
        )
        return Flow(
            f"SELECT {cols} FROM ({left.sql}) l {join} ({right.sql}) r{on}",
            left.lanes,
            () if kind == "FULL" else output_keys,
        )

    def select(self, n):
        if (
            n["type"] != "SELECT_NODE"
            or n.get("having")
            or n.get("qualify")
            or n.get("sample")
        ):
            raise ValueError("unsupported optimized SELECT shape")
        for entry in n["cte_map"]["map"]:
            self.ctes[entry["key"]] = self.seal(
                self.select(entry["value"]["query_node"]),
                "materialize CTE",
                mode="keep",
            )
        if n["from_table"]["type"] in ("EXPRESSION_LIST", "EMPTY"):
            return Flow(self.syntax.sql(n), 1)
        src = self.relation(n["from_table"])
        if n["where_clause"]:
            where = self.syntax.expression(n["where_clause"])
            src = Flow(
                f"SELECT * FROM ({src.sql}) w WHERE {where}", src.lanes, src.keys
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
        suffix = []
        for mod in n["modifiers"]:
            if mod["type"] == "ORDER_MODIFIER":
                orders = []
                for i, order in enumerate(mod["orders"]):
                    name = f"__dd_sort{i}"
                    labels.append(name)
                    exprs.append(order["expression"])
                    direction = {"ASCENDING": "ASC", "DESCENDING": "DESC"}[
                        order["type"]
                    ]
                    orders.append(f"{ident(name)} {direction} {order['null_order']}")
                suffix.append("ORDER BY " + ", ".join(orders))
            elif mod["type"] == "LIMIT_MODIFIER":
                for name in ("limit", "offset"):
                    if mod[name]:
                        suffix.append(
                            name.upper() + " " + self.syntax.expression(mod[name])
                        )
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
        has_window = any(
            node.get("class") == "WINDOW" for e in exprs for node in nodes(e)
        )
        if has_window:
            # A window may span every input lane, including rows produced by GROUP BY.
            if src.lanes > 1:
                src = self.seal(src, "window input gather")
            if groups:
                group_by = " GROUP BY " + ", ".join(
                    self.syntax.expression(e) for e in groups
                )
        elif groups or aggs:
            src, replacements, group_by = self.aggregate(src, groups, aggs)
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
            f"SELECT {select} FROM ({src.sql}) p{group_by}",
            src.lanes,
            src.projected_keys(mapping),
        )
        if suffix:
            if flow.lanes > 1:
                flow = self.seal(flow, "global ordering and limit")
            projection = ", ".join(map(ident, original_labels))
            flow = Flow(
                f"SELECT {projection} FROM ({flow.sql}) o " + " ".join(suffix), 1
            )
        return flow

    def aggregate(self, src, groups, aggs):
        render = self.syntax.expression
        grouping = [render(e) for e in groups]
        group_by = " GROUP BY " + ", ".join(grouping) if groups else ""
        supported = {"sum", "count", "count_star", "avg", "min", "max"}
        if any(
            c["function_name"] not in supported
            or c["distinct"]
            or c["filter"]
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
                parts.extend([f"sum({arg}) AS {state}", f"count({arg}) AS {state}_n"])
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
