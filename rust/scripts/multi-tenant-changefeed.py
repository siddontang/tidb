"""Run on disposable keyspaces with the multi-tenant-storage.py fixtures.

Create a single running changefeed named pair0 for tenant A, with a dedicated
downstream. Leave tenant B without a changefeed. On A create and populate
a separate table with a primary key. Wait for that row to reach downstream.
To hold the checkpoint behind the backup, lock this row with SELECT FOR
UPDATE in a downstream pessimistic transaction, then commit an update to the
same row on A. Run --disposable while the downstream lock is held. Roll back
the downstream transaction in a finally block, verify the replicated update
and remove the changefeed. The test never changes a feed or the downstream.

Run --self-test without a cluster to check the expected error messages.
"""
from contextlib import closing
import importlib.util
from pathlib import Path
import re
import sys
import unittest

spec = importlib.util.spec_from_file_location("storage", Path(__file__).with_name("multi-tenant-storage.py"))
storage = importlib.util.module_from_spec(spec)
spec.loader.exec_module(storage)
w = storage.w


def refused_for_feed(message, operation):
    if "pair1" in message:
        return False
    if operation == "import":
        return "found CDC changefeed(s):" in message and "changefeed(s): [pair0]" in message
    match = re.search(r"/pair0: effective checkpointTS=(\d+) < restoreTS=(\d+)", message)
    return operation == "restore" and bool(match and 0 < int(match[1]) < int(match[2]))


class Messages(unittest.TestCase):
    def test_import(self):
        msg = "found CDC changefeed(s): cluster/namespace: default/keyspace1 changefeed(s): [pair0]"
        self.assertTrue(refused_for_feed(msg, "import"))
        self.assertFalse(refused_for_feed(msg.replace("pair0", "pair01"), "import"))
        self.assertFalse(refused_for_feed(msg + " changefeed(s): [pair1]", "import"))
        self.assertFalse(refused_for_feed(msg, "restore"))

    def test_restore(self):
        msg = "default/keyspace1/pair0: effective checkpointTS=42 < restoreTS=43"
        self.assertTrue(refused_for_feed(msg, "restore"))
        for wrong in ("0", "43", "44"):
            self.assertFalse(refused_for_feed(msg.replace("42", wrong), "restore"))
        self.assertFalse(refused_for_feed(msg.replace("pair0", "pair1"), "restore"))
        self.assertFalse(refused_for_feed(msg, "import"))


class Feed(storage.Storage):
    def blocked(self, operation):
        if operation == "import":
            sql = "IMPORT INTO dst FROM %s FORMAT 'csv'"
            source = storage.uri("tenant0.csv", 0)
        else:
            sql = "RESTORE DATABASE " + self.db + " FROM %s"
            source = storage.uri(self.db + "/tenant0", 0)
        with self.clients[0].cursor() as cursor:
            try:
                cursor.execute(sql, (source,))
            except w.pymysql.MySQLError as error:
                storage.check_redaction(error)
                self.assertTrue(refused_for_feed(str(error), operation))
                return
        self.fail("expected the changefeed check to block " + operation)

    def test_import_during_replication(self):
        _, job = w.pair(lambda: self.blocked("import"), lambda: self.import_csv(1))
        self.verify_tasks(self.before, {self.completed(1, job)})
        self.assertEqual(storage.query(self.clients[0], "SELECT COUNT(*) FROM dst"), ((0,),))
        for i in range(2):
            self.verify(i, self.seed(i))

    def test_restore_during_replication(self):
        self.test_backup_both()
        storage.query(self.clients[0], "DROP DATABASE " + self.db)
        w.pair(lambda: self.blocked("restore"), lambda: self.restore_database(1))
        self.assertFalse(storage.query(self.clients[0], "SHOW DATABASES LIKE %s", (self.db,)))
        self.verify(1, self.seed(1))
        self.check_listing(1, "RESTORES", True)

    def cleanup_db(self, tenant):
        with closing(w.connect(tenant)) as conn:
            w.query(conn, "DROP DATABASE IF EXISTS " + self.db)


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        unittest.main(argv=[sys.argv[0], "Messages"], verbosity=2)
    if sys.argv[1:] != ["--disposable"]:
        sys.exit("Use --self-test or --disposable with a running changefeed on A only.")
    import pymysql
    w.pymysql = pymysql
    unittest.main(argv=[sys.argv[0], "Feed.test_import_during_replication",
                        "Feed.test_restore_during_replication"], verbosity=2)
