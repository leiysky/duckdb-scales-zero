"""Use DuckDB's bound-plan SQL exporter and its own SQL parser/printer."""

import json


def validate_query(db, sql):
    statements = db.extract_statements(sql)
    if len(statements) != 1 or statements[0].type.name != "SELECT":
        raise ValueError("expected one SELECT statement")


def ident(s):
    return '"' + s.replace('"', '""') + '"'


def literal(s):
    return "'" + str(s).replace("'", "''") + "'"


def nodes(tree):
    if isinstance(tree, dict):
        yield tree
        for item in tree.values():
            yield from nodes(item)
    elif isinstance(tree, list):
        for item in tree:
            yield from nodes(item)


def rewrite(tree, fn):
    if isinstance(tree, list):
        return [rewrite(x, fn) for x in tree]
    if isinstance(tree, dict):
        replacement = fn(tree)
        if replacement is not None:
            return replacement
        return {k: rewrite(v, fn) for k, v in tree.items()}
    return tree


def flat(names):
    # Length framing also distinguishes aliases containing underscores.
    return f"d{len(names[0])}_{names[0]}_{names[1]}"


def fingerprint(tree):
    return json.dumps(rewrite_clean(tree), sort_keys=True, separators=(",", ":"))


def rewrite_clean(x):
    if isinstance(x, list):
        return [rewrite_clean(v) for v in x]
    if isinstance(x, dict):
        return {
            k: rewrite_clean(v)
            for k, v in x.items()
            if k not in ("query_location", "query_location_length", "alias")
        }
    return x


class Syntax:
    def __init__(self, db):
        self.db = db
        self.template = self.parse("SELECT 0")
        self.cache = {}

    def parse(self, sql):
        data = json.loads(
            self.db.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0]
        )
        if data["error"] or len(data["statements"]) != 1:
            raise ValueError(data.get("error_message", "expected a single SELECT"))
        return data["statements"][0]["node"]

    def sql(self, node):
        doc = {"error": False, "statements": [{"node": node, "named_params": []}]}
        return self.db.execute(
            "SELECT json_deserialize_sql(?)", [json.dumps(doc)]
        ).fetchone()[0]

    def expression(self, expr, substitutions=None):
        def rename(n):
            if substitutions and n.get("class"):
                key = fingerprint(n)
                if key in substitutions:
                    return substitutions[key]
            if n.get("class") == "COLUMN_REF" and len(n["column_names"]) == 2:
                return {**n, "column_names": [flat(n["column_names"])]}

        tree = rewrite(expr, rename)
        tree["alias"] = ""
        key = fingerprint(tree)
        if key not in self.cache:
            sql = self.sql({**self.template, "select_list": [tree]})
            assert sql.startswith("SELECT ")
            self.cache[key] = sql[7:]
        return self.cache[key]

    def expr(self, sql):
        return self.parse("SELECT " + sql)["select_list"][0]

    def bound_sql(self, sql):
        validate_query(self.db, sql)
        return self.db.execute("EXPLAIN (SQL) " + sql).fetchone()[1]
