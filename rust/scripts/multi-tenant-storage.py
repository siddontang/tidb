"""Requires disposable RustFS with distinct, preloaded per-tenant objects.
Use the variables in multi-tenant-workloads.py and a clean S3 prefix in
TIDB_TEST_RUSTFS. Set TIDB_TEST_S3_ACCESS_KEY_A, TIDB_TEST_S3_SECRET_KEY_A
and the corresponding _B variables for the test tenants. Use only disposable
credentials. Keep the endpoint and bucket in the prefix, without credentials.
The prefix must contain tenant0.csv and tenant1.csv, no header, with the exact rows returned
by Workloads.seed(0) and Workloads.seed(1). Storage tests write backups below
unique database names. Run with --disposable on a private cluster only.
For partial implementations specify test names after --disposable.
Example: Storage.test_two_imports Storage.test_import_0_with_backfill
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import importlib.util
import os
from pathlib import Path
import sys
import time
import unittest
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode, quote

spec = importlib.util.spec_from_file_location("workloads", Path(__file__).with_name("multi-tenant-workloads.py"))
w = importlib.util.module_from_spec(spec)
spec.loader.exec_module(w)


def credentials(i):
    suffix = ("A", "B")[i]
    values = (os.environ["TIDB_TEST_S3_ACCESS_KEY_" + suffix],
              os.environ["TIDB_TEST_S3_SECRET_KEY_" + suffix])
    if not all(values):
        raise ValueError("empty storage credentials")
    return values


def check_redaction(value):
    text = str(value)
    for i in range(2):
        for item in credentials(i):
            if item in text or quote(item, safe="") in text:
                raise AssertionError("storage credential in SQL result or error")


def query(conn, sql, args=None):
    with conn.cursor() as cursor:
        try:
            cursor.execute(sql, args)
            rows = tuple(cursor.fetchall())
        except w.pymysql.MySQLError as exc:
            check_redaction(exc)
            code = exc.args[0] if exc.args and isinstance(exc.args[0], int) else -1
            raise w.SqlError(code, "multi-keyspace node" in str(exc)) from None
    check_redaction(rows)
    return rows


def uri(name, i=None):
    parts = urlsplit(os.environ["TIDB_TEST_RUSTFS"])
    params = parse_qsl(parts.query, keep_blank_values=True)
    allowed = {"region", "endpoint", "force-path-style"}
    if (parts.scheme != "s3" or not parts.hostname or parts.username or parts.password or parts.fragment or
            any(k not in allowed for k, _ in params)):
        raise ValueError("provide an S3 prefix without credentials")
    for key, value in params:
        if key == "endpoint":
            endpoint = urlsplit(value)
            if (endpoint.scheme not in ("http", "https") or not endpoint.hostname or
                    endpoint.username or endpoint.password or endpoint.query or endpoint.fragment):
                raise ValueError("expected a plain storage endpoint")
    if i is not None:
        access, secret = credentials(i)
        params.extend([("access-key", access), ("secret-access-key", secret)])
    return urlunsplit(parts._replace(path=parts.path.rstrip("/") + "/" + name,
                                     query=urlencode(params, quote_via=quote)))


class Storage(w.Workloads):
    def setUp(self):
        super().setUp()
        self.enable_dxf()
        for conn in self.clients:
            query(conn, "CREATE TABLE dst LIKE t")
        self.before = w.tasks(self.system, self.tenants)

    def import_csv(self, i, detached=False):
        name = f"tenant{i}.csv"
        result = query(self.clients[i], "IMPORT INTO dst FROM %s FORMAT 'csv'" +
                       (" WITH DETACHED" if detached else ""), (uri(name, i),))
        self.assertEqual(len(result), 1)
        return int(result[0][0])

    def history(self, i, job):
        rows = query(self.clients[i], "SHOW IMPORT JOB %s", (job,))
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row[0], job)
        self.assertTrue(f"tenant{i}.csv" in row[2], "wrong import source")
        self.assertTrue(self.db in row[3] and "dst" in row[3], "wrong destination")
        return row[6]

    def completed(self, i, job):
        self.assertEqual(self.history(i, job), "finished")
        self.assertEqual(query(self.clients[i], "SELECT * FROM dst ORDER BY id"), tuple(self.seed(i)))
        owner = self.tenants[i]
        return owner, f"{owner}/ImportInto/{job}", "ImportInto"

    def refuse(self, i, sql, target):
        with self.assertRaises(w.SqlError) as err:
            query(self.clients[i], sql, (target,))
        self.assertEqual(err.exception.args[0], 1235)

    def test_operator_storage_refused(self):
        def run(i):
            self.refuse(i, "IMPORT INTO dst FROM %s", uri(f"tenant{i}.csv"))
            self.refuse(i, "IMPORT INTO dst FROM %s", f"/tmp/{self.db}.csv")
            self.refuse(i, "BACKUP DATABASE " + self.db + " TO %s", uri(self.db + "/blocked"))
            self.refuse(i, "RESTORE DATABASE " + self.db + " FROM %s", uri(self.db + "/blocked"))
            self.assertEqual(query(self.clients[i], "SELECT COUNT(*) FROM dst"), ((0,),))

        w.pair(lambda: run(0), lambda: run(1))
        self.verify_tasks(self.before, set())
        for i in range(2):
            self.verify(i, self.seed(i))

    def test_disabled_dxf_with_peer_import(self):
        if self.kernel == "nextgen":
            with self.assertRaises(w.SqlError) as err:
                self.set_global(0, "tidb_enable_dist_task", 0)
            self.assertEqual(err.exception.args[0], 1235)
            self.enable_dxf()
            # Even with the switch immutable, exercise both sides after the refusal.
            self.test_two_imports()
            return
        self.set_global(0, "tidb_enable_dist_task", 0)
        self.assertEqual(query(self.clients[0], "SELECT @@GLOBAL.tidb_enable_dist_task"), ((0,),))
        self.assertEqual(query(self.clients[1], "SELECT @@GLOBAL.tidb_enable_dist_task"), ((1,),))
        _, peer = w.pair(lambda: self.refuse(0, "IMPORT INTO dst FROM %s", uri("tenant0.csv", 0)),
                         lambda: self.import_csv(1))
        self.verify_tasks(self.before, {self.completed(1, peer)})
        self.assertEqual(query(self.clients[0], "SELECT COUNT(*) FROM dst"), ((0,),))
        self.assertFalse(any(self.db in row[3] for row in query(self.clients[0], "SHOW IMPORT JOBS")))

    def test_two_imports(self):
        jobs = w.pair(lambda: self.import_csv(0), lambda: self.import_csv(1))
        expected = {self.completed(i, job) for i, job in enumerate(jobs)}
        self.verify_tasks(self.before, expected)
        for i, conn in enumerate(self.clients):
            ours = [row[0] for row in query(conn, "SHOW IMPORT JOBS") if self.db in row[3]]
            self.assertEqual(ours, [jobs[i]])

    def test_cancel_with_peer_import(self):
        def cancel():
            job = self.import_csv(0, detached=True)
            query(self.clients[0], "CANCEL IMPORT JOB %s", (job,))
            deadline = time.monotonic() + 30
            while self.history(0, job) != "cancelled":
                if time.monotonic() > deadline:
                    self.fail("cancelled import never reached its terminal state")
                time.sleep(0.25)
            return job

        cancelled, peer_job = w.pair(cancel, lambda: self.import_csv(1))
        peer = self.completed(1, peer_job)
        self.verify(0, self.seed(0))
        self.verify(1, self.seed(1))
        owner = self.tenants[0]
        key = f"{owner}/ImportInto/{cancelled}"
        after = w.tasks(self.system, self.tenants)
        cancelled_tasks = [row for row in after if row[1] == key and row[2] == owner]
        self.assertEqual(len(cancelled_tasks), 1)
        self.assertIn(cancelled_tasks[0][3], ("reverted", "canceled", "cancelled"))
        ids = {r[0] for r in after} - {r[0] for r in self.before}
        w.check_tasks(self.before, [r for r in after if r[1] != key],
                      w.successful_subtasks(self.system, ids), {peer})

    def backup(self, i):
        path = f"{self.db}/tenant{i}"
        result = query(self.clients[i], "BACKUP DATABASE " + self.db + " TO %s", (uri(path, i),))
        self.assertEqual(len(result), 1)
        self.assertTrue(path in result[0][0])
        self.assertGreater(int(result[0][1]), 0)
        self.assertGreater(int(result[0][2]), 0)

    def check_listing(self, i, kind, expected):
        rows = query(self.clients[i], "SHOW " + kind)
        self.assertEqual(any(f"{self.db}/tenant{i}" in str(r) for r in rows), expected)
        self.assertFalse(any(f"{self.db}/tenant{1-i}" in str(r) for r in rows))

    def test_backup_both(self):
        w.pair(lambda: self.backup(0), lambda: self.backup(1))
        for i in range(2):
            self.check_listing(i, "BACKUPS", True)
            self.verify(i, self.seed(i))

    def test_backup_with_import(self):
        _, job = w.pair(lambda: self.backup(0), lambda: self.import_csv(1))
        self.verify_tasks(self.before, {self.completed(1, job)})
        for i in range(2):
            self.check_listing(i, "BACKUPS", i == 0)
            self.verify(i, self.seed(i))

    def restore_database(self, i):
        # Drop only this test's randomly named database, after its backup.
        query(self.clients[i], "DROP DATABASE " + self.db)
        result = query(self.clients[i], "RESTORE DATABASE " + self.db + " FROM %s",
                       (uri(f"{self.db}/tenant{i}", i),))
        self.assertEqual(len(result), 1)
        self.assertGreater(int(result[0][2]), 0)
        self.assertGreater(int(result[0][3]), 0)
        query(self.clients[i], "USE " + self.db)
        self.verify(i, self.seed(i))

    def test_round_trip_both(self):
        self.test_backup_both()
        w.pair(lambda: self.restore_database(0), lambda: self.restore_database(1))
        for i in range(2):
            self.check_listing(i, "RESTORES", True)
            self.verify(i, self.seed(i))

    def backup_job(self, conn, i):
        rows = query(conn, "SHOW BACKUPS")
        self.assertFalse(any(f"{self.db}/tenant{1-i}" in str(r) for r in rows))
        ours = [r for r in rows if f"{self.db}/tenant{i}" in r[1]]
        self.assertLessEqual(len(ours), 1)
        return int(ours[0][0]) if ours else None

    def test_backup_job_query(self):
        self.test_backup_both()
        for i, conn in enumerate(self.clients):
            job = self.backup_job(conn, i)
            self.assertIsNotNone(job)
            rows = query(conn, "SHOW BR JOB QUERY %s", (job,))
            self.assertEqual(len(rows), 1)
            self.assertTrue(f"{self.db}/tenant{i}" in rows[0][0])
            self.assertFalse(f"{self.db}/tenant{1-i}" in rows[0][0])

    def test_lookup_after_one_backup(self):
        # The peer may have an older job with the same number.
        self.backup(0)
        job = self.backup_job(self.clients[0], 0)
        self.assertIsNotNone(job)
        self.check_listing(1, "BACKUPS", False)
        for i, conn in enumerate(self.clients):
            rows = query(conn, "SHOW BR JOB QUERY %s", (job,))
            self.assertLessEqual(len(rows), 1)
            self.assertEqual(any(self.db in row[0] for row in rows), i == 0)

    def test_cancel_backup_with_peer_backup(self):
        # A cancellation race must fail the test if either job finished first.
        with closing(w.connect(self.tenants[0])) as a, closing(w.connect(self.tenants[1])) as b:
            with ThreadPoolExecutor(max_workers=2) as pool:
                first, peer = [pool.submit(self.backup, i) for i in range(2)]
                deadline = time.monotonic() + 30
                while True:
                    own, other = self.backup_job(a, 0), self.backup_job(b, 1)
                    if own is not None and other is not None:
                        break
                    if first.done() or peer.done() or time.monotonic() >= deadline:
                        self.fail("did not observe two active backups")
                    time.sleep(0.02)
                self.assertFalse(first.done() or peer.done())
                query(a, "CANCEL BR JOB %s", (own,))
                self.assertFalse(query(a, "SHOW WARNINGS"))
                with self.assertRaises(w.SqlError) as err:
                    first.result()
                self.assertNotIn(err.exception.args[0], (-1, 1064, 1235, 2006, 2013))
                peer.result()
                self.assertEqual(self.backup_job(b, 1), other)
                rows = query(a, "SHOW BACKUPS")
                self.assertTrue(any(int(row[0]) == own and "cancel" in str(row).lower() for row in rows))
        self.restore_database(1)
        self.verify(0, self.seed(0))
        self.verify(1, self.seed(1))

    def mixed_restore(self, i, op):
        self.backup(i)
        _, rows = w.pair(lambda: self.restore_database(i), lambda: self.run_side(1-i, op))
        self.check_listing(i, "RESTORES", True)
        self.check_listing(1-i, "RESTORES", False)
        if op == "backfill":
            self.verify_tasks(self.before, {self.backfill_key(1-i)})
        self.verify(i, self.seed(i))
        self.verify(1-i, rows)

    def test_failed_import_with_peer_commit(self):
        def missing():
            with self.assertRaises(w.SqlError) as err:
                query(self.clients[0], "IMPORT INTO dst FROM %s FORMAT 'csv'",
                      (uri(self.db + "/absent.csv", 0),))
            self.assertNotIn(err.exception.args[0], (-1, 1064, 1235, 2006, 2013))
            self.assertEqual(query(self.clients[0], "SELECT COUNT(*) FROM dst"), ((0,),))

        _, peer_rows = w.pair(missing, lambda: self.run_side(1, "commit"))
        self.verify(0, self.seed(0))
        self.verify(1, peer_rows)
        self.assertFalse(any(self.db in row[3] for row in query(self.clients[1], "SHOW IMPORT JOBS")))
        job = self.import_csv(0)
        self.completed(0, job)

    def mixed_backup(self, i, op):
        _, rows = w.pair(lambda: self.backup(i), lambda: self.run_side(1-i, op))
        self.check_listing(i, "BACKUPS", True)
        self.check_listing(1-i, "BACKUPS", False)
        if op == "backfill":
            self.verify_tasks(self.before, {self.backfill_key(1-i)})
        self.verify(i, self.seed(i))
        self.verify(1-i, rows)


def mixed(self, i, op):
    job, rows = w.pair(lambda: self.import_csv(i), lambda: self.run_side(1-i, op))
    expected = {self.completed(i, job)}
    if op == "backfill":
        expected.add(self.backfill_key(1-i))
    self.verify_tasks(self.before, expected)
    self.verify(i, self.seed(i))
    self.verify(1-i, rows)


for side in range(2):
    for operation in w.OPS:
        setattr(Storage, f"test_restore_{side}_with_{operation}",
                lambda self, i=side, op=operation: self.mixed_restore(i, op))
        setattr(Storage, f"test_backup_{side}_with_{operation}",
                lambda self, i=side, op=operation: self.mixed_backup(i, op))
        setattr(Storage, f"test_import_{side}_with_{operation}",
                lambda self, i=side, op=operation: mixed(self, i, op))


if __name__ == "__main__":
    if sys.argv[1:2] != ["--disposable"]:
        sys.exit("Specify --disposable for a private test cluster.")
    import pymysql
    w.pymysql = pymysql
    names = ["Storage." + name for name in Storage.__dict__ if name.startswith("test_")]
    unittest.main(argv=[sys.argv[0]] + (sys.argv[2:] or names), verbosity=2)
