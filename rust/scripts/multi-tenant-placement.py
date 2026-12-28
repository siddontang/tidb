"""Live checks on a fresh, local, disposable multi-keyspace server.

Use multi-tenant-workloads.py connection settings. Run --disposable on the
SQL host with matching schema histories. The optional --tiflash flag also
requires an active TiFlash store. Use --no-tiflash on a cluster without
TiFlash to check that an impossible replica count leaves no rules behind.
Both options require the local PD HTTP port in TIDB_TEST_PD_PORT.
"""
from contextlib import closing
from http.client import HTTPConnection
import importlib.util
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from urllib.parse import quote

spec = importlib.util.spec_from_file_location("workloads", Path(__file__).with_name("multi-tenant-workloads.py"))
w = importlib.util.module_from_spec(spec)
spec.loader.exec_module(w)


class Placement(w.Workloads):
    def table_id(self, i, table):
        rows = w.query(self.clients[i], "SELECT tidb_table_id FROM information_schema.tables "
                       "WHERE table_schema=%s AND table_name=%s", (self.db, table))
        self.assertEqual(len(rows), 1)
        return int(rows[0][0])

    def test_outfile_refused(self):
        with TemporaryDirectory() as folder:
            def refused(i):
                path = Path(folder) / f"tenant{i}.csv"
                with self.assertRaises(w.SqlError) as error:
                    w.query(self.clients[i], "SELECT 1 INTO OUTFILE %s", (str(path),))
                self.assertEqual(error.exception.args, (1235, True))
                self.assertFalse(path.exists())
                self.verify(i, self.seed(i))

            w.pair(lambda: refused(0), lambda: refused(1))
            self.assertEqual(list(Path(folder).iterdir()), [])

    def test_affinity_partitions(self):
        def create(i):
            c = self.clients[i]
            w.query(c, "CREATE TABLE aff (id INT PRIMARY KEY) AFFINITY='table'")
            w.query(c, "CREATE TABLE parts (id INT PRIMARY KEY) AFFINITY='partition' "
                    "PARTITION BY HASH(id) PARTITIONS 2")

        def check(i, expected):
            with closing(w.connect(self.tenants[i])) as conn:
                items = [r[1] for r in w.query(conn, "SHOW AFFINITY") if r[0] == self.db]
                self.assertEqual(sorted(items), expected)

        w.pair(lambda: create(0), lambda: create(1))
        for table in ("aff", "parts"):
            self.assertEqual(self.table_id(0, table), self.table_id(1, table))
        both = ["aff", "parts", "parts"]
        check(0, both)
        check(1, both)
        old = self.table_id(1, "aff")
        w.query(self.clients[0], "TRUNCATE TABLE aff")
        w.query(self.clients[0], "ALTER TABLE parts AFFINITY=''")
        self.assertNotEqual(self.table_id(0, "aff"), old)
        self.assertEqual(self.table_id(1, "aff"), old)
        check(0, ["aff"])
        check(1, both)
        w.query(self.clients[1], "ALTER TABLE aff AFFINITY=''")
        check(0, ["aff"])
        check(1, ["parts", "parts"])

    def pd(self, path):
        with closing(HTTPConnection("127.0.0.1", int(os.environ["TIDB_TEST_PD_PORT"]), timeout=20)) as http:
            http.request("GET", "/pd/api/" + path)
            response = http.getresponse()
            self.assertEqual(response.status, 200)
            return json.loads(response.read())

    def rules(self):
        return {row["id"]: row for row in (self.pd("v1/config/rules/group/tiflash") or [])}

    def rule_names(self):
        table = self.table_id(0, "t")
        self.assertEqual(table, self.table_id(1, "t"))
        ids = [int(self.pd("v2/keyspaces/" + quote(t, safe=""))["id"]) for t in self.tenants]
        self.assertNotEqual(*ids)
        return [f"keyspace-{k}-table-{table}-r" for k in ids]

    def test_zero_tiflash_stores(self):
        def refused(i):
            with self.clients[i].cursor() as cursor:
                try:
                    cursor.execute("ALTER TABLE t SET TIFLASH REPLICA 1")
                except w.pymysql.MySQLError as error:
                    self.assertEqual(error.args[0], 1105)
                    self.assertTrue("total tiflash server count: 0" in str(error).lower())
                else:
                    self.fail("TiFlash DDL should reject one replica with zero stores")
            self.verify(i, self.seed(i))

        names = self.rule_names()
        self.assertTrue(set(names).isdisjoint(self.rules()))
        w.pair(lambda: refused(0), lambda: refused(1))
        self.assertTrue(set(names).isdisjoint(self.rules()))

    def test_tiflash(self):
        def progress(i):
            return w.query(self.clients[i], "SELECT replica_count,available,progress "
                           "FROM information_schema.tiflash_replica WHERE table_schema=%s AND table_name='t'",
                           (self.db,))

        def available(i):
            rows = progress(i)
            return len(rows) == 1 and tuple(map(float, rows[0])) == (1, 1, 1)

        a, b = self.rule_names()
        w.pair(*(lambda c=c: w.query(c, "ALTER TABLE t SET TIFLASH REPLICA 1") for c in self.clients))
        deadline = time.monotonic() + 180
        while not all(available(i) for i in range(2)):
            self.assertLess(time.monotonic(), deadline, "TiFlash replicas unavailable")
            time.sleep(1)
        before = self.rules()
        self.assertTrue(a in before and b in before)
        self.assertNotEqual(before[a]["start_key"], before[b]["start_key"])
        w.query(self.clients[0], "ALTER TABLE t SET TIFLASH REPLICA 0")
        after = self.rules()
        self.assertFalse(a in after)
        self.assertTrue(b in after and after[b] == before[b])
        self.assertFalse(progress(0))
        self.assertTrue(available(1))
        for i in range(2):
            self.verify(i, self.seed(i))


if __name__ == "__main__":
    if sys.argv[1:] not in (["--disposable"], ["--disposable", "--tiflash"], ["--disposable", "--no-tiflash"]):
        sys.exit("Use --disposable [--tiflash|--no-tiflash] on the dedicated SQL host.")
    if os.getenv("TIDB_TEST_HOST", "127.0.0.1") not in ("127.0.0.1", "::1"):
        sys.exit("Run locally on the SQL host.")
    import pymysql
    w.pymysql = pymysql
    tests = ["Placement.test_outfile_refused"]
    if "--tiflash" in sys.argv:
        tests.append("Placement.test_tiflash")
    if "--no-tiflash" in sys.argv:
        tests.append("Placement.test_zero_tiflash_stores")
    # Only tenant A truncates a table here. Run this last so both replica
    # checks start from matching table ID sequences on fresh keyspaces.
    tests.append("Placement.test_affinity_partitions")
    unittest.main(argv=[sys.argv[0]] + tests, verbosity=2)
