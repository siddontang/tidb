"""Verify persistent statement summaries on a disposable two-tenant server.

Set the connection variables from multi-tenant-workloads.py. Enable
tidb_stmt_summary_enable_persistent under [instance] and configure a new
private tidb_stmt_summary_filename. Run --disposable before PATH with a new
state file, gracefully restart just the SQL server using the same logs and
data, then run --disposable after PATH. Discard the fixture after testing.
"""
from contextlib import ExitStack, closing
import importlib.util
import json
import os
from pathlib import Path
import re
import sys
import uuid

spec = importlib.util.spec_from_file_location("workloads", Path(__file__).with_name("multi-tenant-workloads.py"))
w = importlib.util.module_from_spec(spec)
spec.loader.exec_module(w)


def read_counts(conn, db, table, history):
    source = "STATEMENTS_SUMMARY_HISTORY" if history else "STATEMENTS_SUMMARY"
    rows = w.query(conn, "SELECT digest,digest_text,exec_count FROM information_schema." + source +
                   " WHERE schema_name=%s", (db,))
    return sorted((digest, int(count)) for digest, sql, count in rows
                  if sql and sql.lower().startswith("select") and table in sql.lower())


def run(phase, path):
    tenants = (os.getenv("TIDB_TEST_TENANT_A", "keyspace1"), os.getenv("TIDB_TEST_TENANT_B", "keyspace2"))
    if tenants[0].casefold() == tenants[1].casefold():
        raise ValueError("use distinct tenants")
    if phase == "before":
        db = "summary_" + uuid.uuid4().hex
        if path.exists():
            raise ValueError("use a fresh state file")
    else:
        db, digest = json.loads(path.read_text())
        if not re.fullmatch("summary_[a-f0-9]{32}", db) or not re.fullmatch("[a-f0-9]{64}", digest):
            raise ValueError("invalid summary state")
    table = "sample_" + db[8:]
    before, after = (3, 7), (2, 5)
    with ExitStack() as stack:
        clients = [stack.enter_context(closing(w.connect(t))) for t in tenants]
        for i, conn in enumerate(clients):
            if phase == "before":
                w.query(conn, "CREATE DATABASE " + db)
            w.query(conn, "USE " + db)
            if phase == "before":
                w.query(conn, f"CREATE TABLE {table} (v INT PRIMARY KEY)")
                w.query(conn, f"INSERT INTO {table} VALUES (%s)", (i,))
            else:
                if read_counts(conn, db, table, False):
                    raise AssertionError("old records in the current window")
                if read_counts(conn, db, table, True) != [(digest, before[i])]:
                    raise AssertionError("unexpected previous window")
        if phase == "after":
            print("SUMMARY historical counts isolated", flush=True)

        def execute(i):
            count = (before if phase == "before" else after)[i]
            for _ in range(count):
                if w.query(clients[i], f"SELECT v FROM {table}") != ((i,),):
                    raise AssertionError("wrong table marker")

        w.pair(lambda: execute(0), lambda: execute(1))
        current = [read_counts(c, db, table, False) for c in clients]
        if phase == "before":
            if not current[0] or not re.fullmatch("[a-f0-9]{64}", current[0][0][0]):
                raise AssertionError("missing statement digest")
            digest = current[0][0][0]
        for i, conn in enumerate(clients):
            expected = [(digest, (before if phase == "before" else after)[i])]
            if current[i] != expected:
                raise AssertionError("unexpected current count or digest")
            if phase == "after":
                expected = sorted(expected + [(digest, before[i])])
            if read_counts(conn, db, table, True) != expected:
                raise AssertionError("unexpected history count or digest")
        if phase == "before":
            with path.open("x") as f:
                json.dump([db, digest], f)
        else:
            for conn in clients:
                w.query(conn, "DROP DATABASE " + db)
        print("SUMMARY", phase, "counts isolated", flush=True)


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] != "--disposable" or sys.argv[2] not in ("before", "after"):
        sys.exit("Use --disposable before|after PATH on a private fixture.")
    import pymysql
    w.pymysql = pymysql
    run(sys.argv[2], Path(sys.argv[3]))
