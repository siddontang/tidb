"""Additional live checks for the shared NextGen SQL listener.

Use the disposable cluster and environment from multi-tenant-workloads.py.
These checks require tenant-aware AutoID allocation and PLAN REPLAYER.
Run with --disposable and optional Maintenance.test_* names. Plan dumps
require configured external storage. Set TIDB_TEST_STATUS_PORT for the
local status listener. Run the replay test only against your own disposable
loopback server. It enables LOCAL INFILE on a dedicated load connection.
Discard the fixture after the run.
"""
from contextlib import closing
from http.client import HTTPConnection
from io import BytesIO
import importlib.util
import os
import re
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit
from zipfile import ZipFile
from pathlib import Path
import sys
import unittest
import uuid

spec = importlib.util.spec_from_file_location("workloads", Path(__file__).with_name("multi-tenant-workloads.py"))
w = importlib.util.module_from_spec(spec)
spec.loader.exec_module(w)


class Maintenance(w.Workloads):
    def create_ids(self, i):
        conn = self.clients[i]
        create = "CREATE TABLE ids(id BIGINT PRIMARY KEY AUTO_INCREMENT, marker INT)"
        w.query(conn, create + " AUTO_ID_CACHE=1")
        self.assertIn("AUTO_ID_CACHE=1", w.query(conn, "SHOW CREATE TABLE ids")[0][1].upper().replace(" ", ""))
        w.query(conn, "INSERT INTO ids VALUES (%s,%s)", ((i+1)*10000, i))

    def allocate(self, i):
        with closing(w.connect(self.tenants[i])) as conn:
            w.query(conn, "USE " + self.db)
            w.query(conn, "INSERT INTO ids(marker) VALUES (%s),(%s)", (i, i))
            self.assertEqual(w.query(conn, "SELECT LAST_INSERT_ID()"), (((i+1)*10000+1,),))
            start = (i+1)*10000
            self.assertEqual(w.query(conn, "SELECT id,marker FROM ids ORDER BY id"),
                             tuple((start+n, i) for n in range(3)))

    def test_auto_id_cache_distinct_rebases(self):
        w.pair(lambda: self.create_ids(0), lambda: self.create_ids(1))
        w.pair(lambda: self.allocate(0), lambda: self.allocate(1))
        for i in range(2):
            self.verify(i, self.seed(i))

    def test_alter_allocator_rejected_with_peer_insert(self):
        w.query(self.clients[0], "CREATE TABLE ids(id BIGINT PRIMARY KEY AUTO_INCREMENT, marker INT)")
        self.create_ids(1)

        def rejected():
            # Go rejects a change between cached and single-point allocation.
            with self.assertRaises(w.SqlError) as error:
                w.query(self.clients[0], "ALTER TABLE ids AUTO_ID_CACHE=1")
            self.assertEqual(error.exception.args[0], 1105)

        w.pair(rejected, lambda: self.allocate(1))
        self.assertNotIn("AUTO_ID_CACHE=1", w.query(self.clients[0], "SHOW CREATE TABLE ids")[0][1])
        for i in range(2):
            self.verify(i, self.seed(i))

    def test_capture_same_digest_then_remove_one(self):
        sql_digest = uuid.uuid4().hex
        plan_digest = uuid.uuid4().hex
        args = (sql_digest, plan_digest)

        def remove(i):
            w.query(self.clients[i], "PLAN REPLAYER CAPTURE REMOVE %s %s", args)

        def register(i):
            w.query(self.clients[i], "PLAN REPLAYER CAPTURE %s %s", args)

        def check(i, expected):
            with closing(w.connect(self.tenants[i])) as conn:
                rows = w.query(conn, "SELECT sql_digest,plan_digest FROM mysql.plan_replayer_task "
                               "WHERE sql_digest=%s AND plan_digest=%s", args)
                self.assertEqual(rows, (args,) if expected else ())

        try:
            w.pair(lambda: register(0), lambda: register(1))
            for i in range(2):
                check(i, True)
            remove(0)
            check(0, False)
            check(1, True)
        finally:
            for i in range(2):
                if w.query(self.clients[i], "SELECT 1 FROM mysql.plan_replayer_task "
                           "WHERE sql_digest=%s AND plan_digest=%s", args):
                    remove(i)
        for i in range(2):
            check(i, False)

    def test_simultaneous_plan_dumps(self):
        host = os.getenv("TIDB_TEST_HOST", "127.0.0.1")
        self.assertIn(host, ("127.0.0.1", "::1"))
        port = int(os.environ["TIDB_TEST_STATUS_PORT"])
        tables = ("plan_a", "plan_b")
        for i, conn in enumerate(self.clients):
            previous = w.query(conn, "SELECT @@global.tidb_enable_auto_analyze")[0][0]
            self.addCleanup(self.restore, self.tenants[i], "tidb_enable_auto_analyze", previous)
            w.query(conn, f"CREATE TABLE {tables[i]} (marker_{i} INT PRIMARY KEY)")
            w.query(conn, f"INSERT INTO {tables[i]} VALUES ({i})")

        def dump(i):
            conn = self.clients[i]
            result = w.query(conn, f"PLAN REPLAYER DUMP EXPLAIN SELECT * FROM {tables[i]}")
            self.assertEqual(len(result), 1)
            self.assertEqual(result[0][0], "File token")
            token = result[0][1]
            self.assertTrue(w.query(conn, "SELECT @@tidb_last_plan_replayer_token") == ((token,),))
            # A presigned result can include a query string. Use only its
            # file name, as recorded in mysql.plan_replayer_status.
            name = unquote(urlsplit(token).path.rsplit("/", 1)[-1])
            self.assertTrue(re.fullmatch(r"replayer_[A-Za-z0-9_=-]+_[0-9]+[.]zip", name))
            return name

        names = tuple(w.pair(lambda: dump(0), lambda: dump(1)))
        self.assertTrue(names[0] != names[1])

        def download(i):
            with closing(w.connect(self.tenants[i])) as conn:
                status = w.query(conn, "SELECT token,fail_reason FROM mysql.plan_replayer_status "
                                 "WHERE token IN %s", (names,))
                self.assertTrue(status == ((names[i], None),), "unexpected dump history")
            with closing(HTTPConnection(host, port, timeout=30)) as http:
                http.request("GET", "/plan_replayer/dump/" + names[i])
                response = http.getresponse()
                self.assertEqual(response.status, 200)
                archive = response.read(16 * 1024 * 1024 + 1)
            self.assertLessEqual(len(archive), 16 * 1024 * 1024)
            with ZipFile(BytesIO(archive)) as bundle:
                schemas = [n for n in bundle.namelist() if n.startswith("schema/") and n.endswith(".schema.txt")]
                self.assertTrue(schemas == [f"schema/{self.db}.{tables[i]}.schema.txt"], "unexpected schema")
                self.assertTrue(f"marker_{i}".encode() in bundle.read(schemas[0]))
                self.assertTrue(bundle.namelist().count("config.toml") == 1)
                config = bundle.read("config.toml")
                self.assertTrue(config.startswith(b"# Withheld") and len(config.splitlines()) == 1,
                                "expected the configuration placeholder")
            return archive

        archives = w.pair(lambda: download(0), lambda: download(1))

        def reload(i):
            w.query(self.clients[i], "DROP TABLE " + tables[i])
            with TemporaryDirectory() as folder:
                path = Path(folder) / "plan.zip"
                path.write_bytes(archives[i])
                with closing(w.connect(self.tenants[i], local_infile=True)) as loader:
                    w.query(loader, "PLAN REPLAYER LOAD %s", (str(path),))
            with closing(w.connect(self.tenants[i])) as conn:
                w.query(conn, "USE " + self.db)
                self.assertEqual(w.query(conn, "SHOW TABLES LIKE 'plan_%'"), ((tables[i],),))
                self.assertEqual(w.query(conn, f"SELECT marker_{i} FROM {tables[i]}"), ())
                self.assertEqual(w.query(conn, "SELECT @@global.tidb_enable_auto_analyze"), ((0,),))
            self.verify(i, self.seed(i))

        w.pair(lambda: reload(0), lambda: reload(1))

    def mixed_ids(self, i, op):
        self.create_ids(i)
        if op == "backfill":
            self.enable_dxf()
            before = w.tasks(self.system, self.tenants)
        _, rows = w.pair(lambda: self.allocate(i), lambda: self.run_side(1-i, op))
        if op == "backfill":
            self.verify_tasks(before, {self.backfill_key(1-i)})
        self.verify(i, self.seed(i))
        self.verify(1-i, rows)


for side in range(2):
    for operation in w.OPS:
        setattr(Maintenance, f"test_ids_{side}_with_{operation}",
                lambda self, i=side, op=operation: self.mixed_ids(i, op))


if __name__ == "__main__":
    if sys.argv[1:2] != ["--disposable"]:
        sys.exit("Specify --disposable for a private test cluster.")
    import pymysql
    w.pymysql = pymysql
    names = ["Maintenance." + name for name in Maintenance.__dict__ if name.startswith("test_")]
    unittest.main(argv=[sys.argv[0]] + (sys.argv[2:] or names), verbosity=2)
