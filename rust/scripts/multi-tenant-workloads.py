#!/usr/bin/env python3
"""Run against two disposable NextGen keyspaces on one Rust SQL listener.

Use PyMySQL and the same TIDB_TEST_HOST, TIDB_TEST_PORT, TIDB_TEST_TENANT_A,
TIDB_TEST_TENANT_B and TIDB_MULTI_KEYSPACE_DEV_ROOT_PASSWORD as
multi-tenant-sql-client.py. Set TIDB_TEST_SYSTEM_PORT (and optionally
TIDB_TEST_SYSTEM_HOST, TIDB_TEST_SYSTEM_USER, TIDB_TEST_SYSTEM_PASSWORD)
for read access to SYSTEM task and subtask tables. Configure global sort
on both tenants and SYSTEM first. NextGen keeps DXF on and refuses writes
to its switch. Set TIDB_TEST_KERNEL=classic only for a classic cluster. The suite temporarily changes global
variables in both tenants. Do not run against shared development data.

Run with --self-test for offline checks. Live runs require --disposable.
Set TIDB_TEST_IMPORT_ENABLED=0 for builds predating tenant imports.
Set TIDB_TEST_BR_ENABLED=1 for builds supporting tenant backup and restore.
Supply unittest test names after --disposable to reproduce a single pair.
"""
import itertools
import os
import sys
import threading
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing


def query(conn, sql, args=None):
    with conn.cursor() as cursor:
        try:
            cursor.execute(sql, args)
            return tuple(cursor.fetchall())
        except pymysql.MySQLError as exc:
            # Never put a server error containing a storage URI in the report.
            code = exc.args[0] if exc.args and isinstance(exc.args[0], int) else -1
            raise SqlError(code, "multi-keyspace node" in str(exc)) from None


class SqlError(Exception):
    pass


def pair(left, right):
    start = threading.Barrier(2, timeout=15)

    def run(fn):
        start.wait()
        return fn()

    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(run, fn) for fn in (left, right)]
        return [job.result() for job in jobs]


def tasks(system, tenants):
    select = ("SELECT id,task_key,keyspace,state,type FROM mysql.tidb_global_task{} "
              "WHERE keyspace IN (%s,%s)")
    return query(system, select.format("") + " UNION ALL " + select.format("_history"), tenants * 2)


def check_tasks(previous, current, successful, expected):
    """Match the exact job keys, even when the two local job IDs collide."""
    seen = {row[0] for row in previous}
    fresh = [row for row in current if row[0] not in seen and row[4] in ("backfill", "ImportInto")]
    if len({r[0] for r in fresh}) != len(fresh) or len({r[1] for r in fresh}) != len(fresh):
        raise AssertionError("duplicate DXF task identity")
    found = set()
    for task_id, key, owner, state, kind in fresh:
        if state != "succeed" or task_id not in successful:
            raise AssertionError("missing completed DXF task or subtask")
        merge = kind == "backfill" and key.endswith("/merge")
        if merge:
            key = key[:-6]
        if (owner, key, kind) not in expected:
            raise AssertionError("unrelated or misrouted DXF task")
        prefix = owner + ("/ddl/backfill/" if kind == "backfill" else "/ImportInto/")
        if not key.startswith(prefix) or not key[len(prefix):].isdigit():
            raise AssertionError("wrong task key prefix")
        if merge:
            continue  # A merge alone cannot stand in for the original backfill.
        found.add((owner, key, kind))
    if found != expected:
        raise AssertionError("expected DXF job was not executed")


def successful_subtasks(system, ids):
    if not ids:
        return set()
    select = ("SELECT DISTINCT task_key FROM mysql.tidb_background_subtask{} "
              "WHERE state='succeed' AND exec_id<>'' AND task_key IN %s")
    args = (tuple(str(n) for n in ids),) * 2
    return {int(row[0]) for row in query(system, select.format("") + " UNION " + select.format("_history"), args)}


def connect(tenant=None, *, local_infile=False):
    host = os.getenv("TIDB_TEST_HOST", "127.0.0.1")
    if tenant is None:
        host = os.getenv("TIDB_TEST_SYSTEM_HOST", host)
        port = int(os.environ["TIDB_TEST_SYSTEM_PORT"])
        user = os.getenv("TIDB_TEST_SYSTEM_USER", "root")
        password = os.getenv("TIDB_TEST_SYSTEM_PASSWORD", "")
    else:
        port = int(os.getenv("TIDB_TEST_PORT", "4000"))
        user = tenant + ".root"
        password = os.environ["TIDB_MULTI_KEYSPACE_DEV_ROOT_PASSWORD"]
    return pymysql.connect(host=host, port=port, user=user, password=password, autocommit=True,
                           connect_timeout=10, read_timeout=180, write_timeout=30, local_infile=local_infile)


class Workloads(unittest.TestCase):
    def setUp(self):
        self.tenants = (os.getenv("TIDB_TEST_TENANT_A", "keyspace1"),
                        os.getenv("TIDB_TEST_TENANT_B", "keyspace2"))
        self.assertNotEqual(*(name.casefold() for name in self.tenants))
        self.kernel = os.getenv("TIDB_TEST_KERNEL", "nextgen")
        self.assertIn(self.kernel, ("nextgen", "classic"))
        self.db = "work_" + uuid.uuid4().hex
        self.clients = []
        self.system = connect()
        self.addCleanup(self.system.close)
        for i, tenant in enumerate(self.tenants):
            conn = connect(tenant)
            self.addCleanup(conn.close)
            self.clients.append(conn)
            query(conn, "CREATE DATABASE " + self.db)
            self.addCleanup(self.cleanup_db, tenant)
            query(conn, "USE " + self.db)
            query(conn, "CREATE TABLE t(id INT PRIMARY KEY, v INT NOT NULL, label VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin)")
            with conn.cursor() as cursor:
                cursor.executemany("INSERT INTO t VALUES (%s,%s,%s)", self.seed(i))

    def cleanup_db(self, tenant):
        with closing(connect(tenant)) as conn:
            query(conn, "DROP DATABASE " + self.db)

    @staticmethod
    def seed(i):
        return [(k, (i + 1) * 10000 + k, "tenant" + str(i)) for k in range(1, 129 + i)]

    def set_global(self, i, key, value):
        conn = self.clients[i]
        old = query(conn, "SELECT @@GLOBAL." + key)[0][0]
        query(conn, "SET GLOBAL " + key + "=%s", (value,))
        self.addCleanup(self.restore, self.tenants[i], key, old)

    @staticmethod
    def restore(tenant, key, value):
        with closing(connect(tenant)) as conn:
            query(conn, "SET GLOBAL " + key + "=%s", (value,))

    def enable_dxf(self):
        for i, conn in enumerate(self.clients):
            if self.kernel == "classic":
                self.set_global(i, "tidb_enable_dist_task", 1)
            self.assertEqual(query(conn, "SELECT @@GLOBAL.tidb_enable_dist_task=1, "
                                   "LENGTH(@@GLOBAL.tidb_cloud_storage_uri)>0"), ((1, 1),))

    def test_switch_is_per_tenant(self):
        self.enable_dxf()
        for i in (1, 0):
            if self.kernel == "nextgen":
                with self.assertRaises(SqlError) as err:
                    self.set_global(i, "tidb_enable_dist_task", 0)
                self.assertEqual(err.exception.args[0], 1235)
                for tenant in self.tenants:
                    with closing(connect(tenant)) as conn:
                        self.assertEqual(query(conn, "SELECT @@global.tidb_enable_dist_task"), ((1,),))
                continue
            self.set_global(i, "tidb_enable_dist_task", 0)
            with closing(connect(self.tenants[i])) as mine, closing(connect(self.tenants[1-i])) as peer:
                self.assertEqual(query(mine, "SELECT @@global.tidb_enable_dist_task"), ((0,),))
                self.assertEqual(query(peer, "SELECT @@global.tidb_enable_dist_task"), ((1,),))
            query(self.clients[i], "SET GLOBAL tidb_enable_dist_task=1")

    def test_analyze_general_ci_with_peer_commit(self):
        # Keep default-collation coverage independent of the mixed workload matrix.
        query(self.clients[0], "CREATE TABLE names(id INT PRIMARY KEY, name VARCHAR(32) "
              "CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci)")
        query(self.clients[0], "INSERT INTO names VALUES (1,'one'),(2,'ONE')")
        _, changed = pair(lambda: query(self.clients[0], "ANALYZE TABLE names ALL COLUMNS"),
                          lambda: self.run_side(1, "commit"))
        self.assertEqual(query(self.clients[0], "SELECT COUNT(*) FROM names WHERE name='One'"), ((2,),))
        self.verify(0, self.seed(0))
        self.verify(1, changed)

    def test_dual_backfill(self):
        self.enable_dxf()
        before = tasks(self.system, self.tenants)
        a, b = self.clients
        pair(lambda: query(a, "ALTER TABLE t ADD INDEX ix(v)"),
             lambda: query(b, "ALTER TABLE t ADD UNIQUE INDEX ix(v)"))
        expected = set()
        for i, conn in enumerate(self.clients):
            expected.add(self.backfill_key(i))
            flags = query(conn, "SELECT non_unique FROM information_schema.statistics "
                          "WHERE table_schema=DATABASE() AND table_name='t' AND index_name='ix'")
            # The information schema can expose NON_UNIQUE as text.
            self.assertEqual([str(row[0]) for row in flags], [str(1-i)])
            query(conn, "ADMIN CHECK TABLE t")
            self.verify(i, self.seed(i), " FORCE INDEX(ix)")
        self.verify_tasks(before, expected)

    def backfill_key(self, i):
        jobs = query(self.clients[i], "ADMIN SHOW DDL JOBS 32")
        ids = {int(row[0]) for row in jobs if row[1:3] == (self.db, "t") and "index" in row[3].lower()}
        self.assertEqual(len(ids), 1)
        tenant = self.tenants[i]
        return (tenant, f"{tenant}/ddl/backfill/{ids.pop()}", "backfill")

    def verify_tasks(self, before, expected):
        after = tasks(self.system, self.tenants)
        old = {row[0] for row in before}
        successful = successful_subtasks(self.system, {r[0] for r in after} - old)
        check_tasks(before, after, successful, expected)

    def verify(self, i, rows, hint=""):
        with closing(connect(self.tenants[i])) as conn:
            query(conn, "USE " + self.db)
            self.assertEqual(query(conn, "SELECT id,v,label FROM t" + hint + " ORDER BY id"), tuple(rows))

    def run_side(self, i, op):
        conn = self.clients[i]
        rows = self.seed(i)

        def run(sql, args=None):
            return query(conn, sql, args)

        if op == "backfill":
            run("ALTER TABLE t ADD INDEX ix(v)")
            run("ADMIN CHECK TABLE t")
            self.verify(i, rows, " FORCE INDEX(ix)")
        elif op == "analyze":
            run("ANALYZE TABLE t")
            stats = run("SHOW STATS_META WHERE db_name=%s AND table_name='t'", (self.db,))
            self.assertEqual(len(stats), 1)
            self.assertEqual(int(stats[0][5]), len(rows))
            self.assertIsNotNone(stats[0][6])
        elif op == "ddl":
            run(f"ALTER TABLE t ADD COLUMN extra INT DEFAULT {i+9}")
            self.assertEqual(run("SELECT DISTINCT extra FROM t"), ((i+9,),))
            run("ALTER TABLE t RENAME COLUMN extra TO final_value")
            self.assertEqual(run("SELECT DISTINCT final_value FROM t"), ((i+9,),))
        elif op == "commit":
            run("BEGIN PESSIMISTIC")
            run("UPDATE t SET v=v+42 WHERE id<=32")
            run("DELETE FROM t WHERE id>96")
            run("COMMIT")
            rows = [(k, v + (42 if k <= 32 else 0), label) for k, v, label in rows if k <= 96]
        elif op == "rollback":
            run("BEGIN")
            run("SELECT * FROM t WHERE id=1 FOR UPDATE")
            run("DELETE FROM t")
            self.assertEqual(run("SELECT COUNT(*) FROM t"), ((0,),))
            run("ROLLBACK")
        elif op == "aggregate":
            result = run("WITH x AS (SELECT id,v FROM t WHERE id<=16) "
                         "SELECT COUNT(*),SUM(x.v),MIN(t.label) FROM x JOIN t USING(id)")
            self.assertEqual(result, ((16, sum(r[1] for r in rows[:16]), rows[0][2]),))
            self.assertEqual(run("SELECT v,ROW_NUMBER() OVER (ORDER BY id) FROM t ORDER BY id LIMIT 3"),
                             tuple((v, k) for k, v, _ in rows[:3]))
        elif op == "upsert":
            run("INSERT INTO t VALUES (1,0,'upsert') ON DUPLICATE KEY UPDATE v=v+7")
            run("REPLACE INTO t VALUES (2,%s,'replace')", (100+i,))
            rows[0] = (1, rows[0][1]+7, rows[0][2])
            rows[1] = (2, 100+i, "replace")
        elif op == "prepared":
            run("SET @key_id=17")
            run("PREPARE get_v FROM 'SELECT v FROM t WHERE id=?'")
            self.assertEqual(run("EXECUTE get_v USING @key_id"), ((rows[16][1],),))
            run("DEALLOCATE PREPARE get_v")
        elif op == "failed":
            with self.assertRaises(SqlError) as duplicate:
                run("INSERT INTO t VALUES (130,0,'partial'),(1,0,'duplicate')")
            self.assertEqual(duplicate.exception.args[0], 1062)
            with self.assertRaises(SqlError) as column:
                run("ALTER TABLE t ADD COLUMN v INT")
            self.assertEqual(column.exception.args[0], 1060)
        elif op == "truncate":
            run("TRUNCATE TABLE t")
            rows = []
        elif op == "partition":
            run("CREATE TABLE p(id INT PRIMARY KEY, v INT) PARTITION BY RANGE(id) "
                "(PARTITION lo VALUES LESS THAN (33), PARTITION hi VALUES LESS THAN MAXVALUE)")
            run("INSERT INTO p SELECT id,v FROM t")
            run("ALTER TABLE p TRUNCATE PARTITION lo")
            self.assertEqual(run("SELECT * FROM p ORDER BY id"), tuple(row[:2] for row in rows[32:]))
        elif op == "copy":
            run("CREATE TABLE cp LIKE t")
            run("INSERT INTO cp SELECT * FROM t")
            run("RENAME TABLE cp TO saved")
            self.assertEqual(run("SELECT * FROM saved ORDER BY id"), tuple(rows))
            run("DROP TABLE saved")
        else:
            self.fail("unknown operation")
        return rows

    def mixed(self, left, right):
        sides = (left, right)
        if "backfill" in sides:
            self.enable_dxf()
            before = tasks(self.system, self.tenants)
        results = pair(lambda: self.run_side(0, left), lambda: self.run_side(1, right))
        if "backfill" in sides:
            expected = set()
            for i, op in enumerate(sides):
                if op == "backfill":
                    expected.add(self.backfill_key(i))
            self.verify_tasks(before, expected)
        for i, rows in enumerate(results):
            self.verify(i, rows)
            columns = query(self.clients[i], "SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema=DATABASE() AND table_name='t' ORDER BY ordinal_position")
            self.assertEqual([v[0] for v in columns], ["id", "v", "label"] +
                             (["final_value"] if (left, right)[i] == "ddl" else []))

    def test_guarded_import_and_backup(self):
        self.enable_dxf()
        before = tasks(self.system, self.tenants)

        def guarded(i):
            conn = self.clients[i]
            uri = "s3://unused-" + self.db[5:] + "/data"
            if os.getenv("TIDB_TEST_IMPORT_ENABLED", "1") == "1":
                imports = ("IMPORT INTO t FROM '/tmp/unused.csv'", f"IMPORT INTO t FROM '{uri}.csv'")
            else:
                imports = ("IMPORT INTO t FROM SELECT * FROM t", f"IMPORT INTO t FROM '{uri}.csv'",
                        "SHOW IMPORT JOBS", "SHOW IMPORT JOB 9223372036854775806", "CANCEL IMPORT JOB 9223372036854775806")
            storage = (f"BACKUP DATABASE {self.db} TO '{uri}'",
                       f"RESTORE DATABASE {self.db} FROM '{uri}'")
            if os.getenv("TIDB_TEST_BR_ENABLED") != "1":
                storage += ("SHOW BACKUPS", "SHOW RESTORES", "SHOW BR JOB 9223372036854775806", "SHOW BR JOB QUERY 9223372036854775806",
                        "CANCEL BR JOB 9223372036854775806")
            for sql in imports + storage:
                with self.assertRaises(SqlError) as error:
                    query(conn, sql)
                self.assertEqual(error.exception.args, (1235, True))

        pair(lambda: guarded(0), lambda: guarded(1))
        check_tasks(before, tasks(self.system, self.tenants), set(), set())
        for i in range(2):
            self.verify(i, self.seed(i))


OPS = ("backfill", "ddl", "analyze", "commit", "rollback", "aggregate", "upsert", "prepared",
       "failed", "truncate", "partition", "copy")
for left, right in itertools.combinations_with_replacement(OPS, 2):
    setattr(Workloads, f"test_{left}_with_{right}", lambda self, a=left, b=right: self.mixed(a, b))


class Offline(unittest.TestCase):
    def test_evidence(self):
        rows = [(1, "a/ddl/backfill/7", "a", "succeed", "backfill"),
                (2, "b/ddl/backfill/7", "b", "succeed", "backfill")]
        expected = {(r[2], r[1], r[4]) for r in rows}
        check_tasks([], rows, {1, 2}, expected)
        for old, new, ids in [([], rows[:1], {1}), (rows, rows, {1, 2}), ([], rows, {1}),
                              ([], [rows[0], rows[0]], {1}), ([], rows[::-1], set())]:
            with self.assertRaises(AssertionError):
                check_tasks(old, new, ids, expected)
        for key, owner, state in [("a/ddl/backfill/7", "b", "succeed"), ("b/ddl/backfill/7", "b", "failed"),
                                  ("b/ddl/backfill/7/merge", "b", "succeed"), ("b/ddl/backfill/70", "b", "succeed")]:
            with self.assertRaises(AssertionError):
                check_tasks([], [rows[0], (2, key, owner, state, "backfill")], {1, 2}, expected)

    def test_import_and_backfill_need_distinct_successful_subtasks(self):
        rows = [(1, "a/ImportInto/7", "a", "succeed", "ImportInto"),
                (2, "b/ddl/backfill/7", "b", "succeed", "backfill"),
                (3, "b/ddl/backfill/7/merge", "b", "succeed", "backfill")]
        expected = {(r[2], r[1], r[4]) for r in rows[:2]}
        check_tasks([], rows, {1, 2, 3}, expected)
        for missing in (1, 2, 3):
            with self.assertRaises(AssertionError):
                check_tasks([], rows, {1, 2, 3} - {missing}, expected)
        with self.assertRaises(AssertionError):
            check_tasks([], rows + [rows[0]], {1, 2, 3}, expected)

    def test_pair_propagates_either_error(self):
        def fail():
            raise ValueError()
        for jobs in ((fail, int), (int, fail)):
            with self.assertRaises(ValueError):
                pair(*jobs)


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        unittest.main(argv=[sys.argv[0], "Offline"], verbosity=2)
    elif sys.argv[1:2] == ["--disposable"]:
        import pymysql
        unittest.main(argv=[sys.argv[0]] + (sys.argv[2:] or ["Workloads"]), verbosity=2)
    else:
        sys.exit("Choose --self-test or --disposable on a dedicated test cluster.")
