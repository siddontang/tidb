"""Check AUTO_ID_CACHE=1 across a shared SQL server restart on a fresh cluster.

Use the tenant connection variables from multi-tenant-workloads.py. Start
with matching schema histories so table IDs line up. Run with --disposable
before PATH, restart the shared SQL process with the same cluster and data,
then run with --disposable after PATH. PATH must be a new private test file.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import importlib.util
import json
import os
from pathlib import Path
import re
import sys
import threading
import uuid

spec = importlib.util.spec_from_file_location("workloads", Path(__file__).with_name("multi-tenant-workloads.py"))
w = importlib.util.module_from_spec(spec)
spec.loader.exec_module(w)
SESSIONS = 3
INSERTS = 40
COUNT = SESSIONS * INSERTS
TENANTS = [os.getenv("TIDB_TEST_TENANT_A", "keyspace1"), os.getenv("TIDB_TEST_TENANT_B", "keyspace2")]


def create(tenant, db):
    with closing(w.connect(tenant)) as c:
        w.query(c, "CREATE DATABASE " + db)
        w.query(c, f"CREATE TABLE {db}.ids (id BIGINT PRIMARY KEY AUTO_INCREMENT, "
                "marker INT, batch INT, writer INT, seq INT) AUTO_ID_CACHE=1")
        ddl = w.query(c, f"SHOW CREATE TABLE {db}.ids")[0][1]
        assert "AUTO_ID_CACHE=1" in ddl.upper().replace(" ", "")


def table_id(tenant, db):
    with closing(w.connect(tenant)) as c:
        rows = w.query(c, "SELECT tidb_table_id FROM information_schema.tables "
                       "WHERE table_schema=%s AND table_name='ids'", (db,))
        assert len(rows) == 1 and int(rows[0][0]) > 0
        return int(rows[0][0])


def write_batch(db, batch):
    barrier = threading.Barrier(2 * SESSIONS, timeout=60)

    def writer(slot):
        i, writer_id = divmod(slot, SESSIONS)
        with closing(w.connect(TENANTS[i])) as c:
            barrier.wait()
            for seq in range(INSERTS):
                w.query(c, f"INSERT INTO {db}.ids(marker,batch,writer,seq) VALUES (%s,%s,%s,%s)",
                        (i, batch, writer_id, seq))

    with ThreadPoolExecutor(max_workers=2 * SESSIONS) as pool:
        list(pool.map(writer, range(2 * SESSIONS)))


def verify(db, batches):
    for i, tenant in enumerate(TENANTS):
        # Both services reserve 4,000 IDs in storage per allocation.
        # A restart discards the unused part of each tenant's reservation.
        restart = (5000 if i == 0 else 1) + 4000
        starts = (1, 5000 if i == 0 else COUNT + 1, restart,
                  restart + COUNT if i == 0 else 20000)
        with closing(w.connect(tenant)) as c:
            rows = w.query(c, f"SELECT id,marker,batch,writer,seq FROM {db}.ids ORDER BY id")
        assert len(rows) == COUNT * batches
        for b, start in enumerate(starts[:batches]):
            chunk = rows[b * COUNT:(b + 1) * COUNT]
            assert [r[0] for r in chunk] == list(range(start, start + COUNT)), (i, b, "ID sequence", start, chunk[0][0], chunk[-1][0])
            assert {r[1:] for r in chunk} == {
                (i, b, writer, seq) for writer in range(SESSIONS) for seq in range(INSERTS)
            }, (i, b, "row markers")


def run(phase, path):
    assert TENANTS[0].casefold() != TENANTS[1].casefold()
    if phase == "before":
        db = "auto_" + uuid.uuid4().hex
        with path.open("x") as out:
            w.pair(lambda: create(TENANTS[0], db), lambda: create(TENANTS[1], db))
            ids = [table_id(t, db) for t in TENANTS]
            assert ids[0] == ids[1], "test needs equal numeric table IDs"
            json.dump([db, ids[0], TENANTS], out)
        print("AUTOID same table ID", flush=True)
        write_batch(db, 0)
        verify(db, 1)
        with closing(w.connect(TENANTS[0])) as c:
            w.query(c, f"ALTER TABLE {db}.ids AUTO_INCREMENT=5000")
        write_batch(db, 1)
        verify(db, 2)
        print("AUTOID A rebased B continuous", flush=True)
    else:
        db, original, tenants = json.loads(path.read_text())
        assert re.fullmatch(r"auto_[a-f0-9]{32}", db) and tenants == TENANTS
        assert [table_id(t, db) for t in TENANTS] == [original] * 2
        verify(db, 2)
        write_batch(db, 2)
        verify(db, 3)
        print("AUTOID restart at reservation boundary", flush=True)
        with closing(w.connect(TENANTS[1])) as c:
            w.query(c, f"ALTER TABLE {db}.ids AUTO_INCREMENT=20000")
        write_batch(db, 3)
        verify(db, 4)
        print("AUTOID B rebased A continuous", flush=True)
        for t in TENANTS:
            with closing(w.connect(t)) as c:
                w.query(c, "DROP DATABASE " + db)


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 4 or sys.argv[1] != "--disposable" or sys.argv[2] not in ("before", "after"):
        sys.exit("Use --disposable before PATH or --disposable after PATH with assertions enabled.")
    import pymysql
    w.pymysql = pymysql
    run(sys.argv[2], Path(sys.argv[3]))
