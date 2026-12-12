# Test WordPress and WooCommerce on TiDB

The `wordpress` branch combines experimental fixes on TiDB master
[`a2188e086a`](https://github.com/pingcap/tidb/commit/a2188e086a).
Use a disposable site with test data. Keep production credentials and data off this server.

> [!WARNING]
> Keep `foreign_key_checks=1` during [collation changes](https://github.com/pingcap/tidb/pull/74412).
> TiDB rejects a conversion if a self-referencing foreign key could stop matching its parent,
> even when MySQL accepts it. Disabling checks can leave rows without a parent.
>
> Converting multiple columns in a unique index such as `UNIQUE(a, b)` can report a
> false duplicate and roll back. On a disposable copy, stop writes and check that the
> pairs are unique under the target collation before dropping the index, converting
> the table and recreating the index. Verify the index before resuming writes.

## Start a local database

Use Go 1.27.3 or later, Git, Make and a C compiler. The example binds a single TiDB
process to localhost and gives it a new UniStore data directory. It needs no PD or TiKV.

```sh
git clone --depth 1 --branch wordpress https://github.com/siddontang/tidb.git tidb-wordpress
cd tidb-wordpress
make server TIDB_RELEASE_VERSION="v9.0.0-beta.2.pre-wordpress-$(git rev-parse --short HEAD)"
data_dir=$(mktemp -d)
./bin/tidb-server --store=unistore --path="$data_dir" --host=127.0.0.1 -P=4400 \
  --status-host=127.0.0.1 --status=14080 --socket="$data_dir/tidb.sock"
```

Keep the version argument for a shallow clone. With only a commit hash, TiDB can
choose an older DDL job format that rejects multi-column FULLTEXT indexes.

In a second terminal, connect with a MySQL client after the server starts.

```sh
mysql -h 127.0.0.1 -P 4400 -u root
```

Check the build and try a schema change on a temporary test database.

```sql
SELECT VERSION(), @@tidb_enable_shared_lock_promotion;
CREATE DATABASE wp_test CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_520_ci;
USE wp_test;
CREATE TABLE wp_probe (id BIGINT PRIMARY KEY, title TEXT, body TEXT);
INSERT INTO wp_probe VALUES (1, 'Orchard', 'Field guide');
ALTER TABLE wp_probe ADD COLUMN sku INT DEFAULT 7, ADD INDEX sku_idx (sku);
ALTER TABLE wp_probe ADD FULLTEXT INDEX words (title, body);
SELECT id, sku FROM wp_probe WHERE MATCH(title, body) AGAINST('+orchard' IN BOOLEAN MODE);
DROP TABLE wp_probe;
```

Expect an 8.0.17 compatibility prefix and a row with `id = 1` and `sku = 7`.
To install WordPress on the same host, create a local user with access only to this
database. Replace the example password with a unique test password.

```sql
CREATE USER 'wp_local'@'127.0.0.1' IDENTIFIED BY 'replace-with-a-test-password';
GRANT ALL ON wp_test.* TO 'wp_local'@'127.0.0.1';
```

Enter `127.0.0.1:4400` for the database host, `wp_test` for the database name and
`wp_local` for the user. Use the password you set. Stop TiDB with Ctrl-C.
Reuse the same data directory to keep your site. For a bug report, include
`git rev-parse HEAD`, the WordPress and plugin versions, and the failing SQL with private data removed.

## Scope and known limits

- The [520 collation alias](https://github.com/pingcap/tidb/pull/74406) uses
  `utf8mb4_0900_ai_ci`. Trailing spaces and equality can differ from MySQL's 520 collation.
- The [shared-lock default](https://github.com/pingcap/tidb/pull/74410) promotes shared
  locks to exclusive locks. Test contention under your workload.
- [Primary key replacement](https://github.com/pingcap/tidb/pull/74536) needs a nonclustered
  primary key. Check the original table definition before testing WooCommerce upgrades.
- The [self-hosted FULLTEXT patch](https://github.com/siddontang/tidb/commit/b1a0be54f3)
  evaluates matches row by row. Test Boolean mode. Natural-language search can miss rows.
  This branch does not include the separate TiDB X search stack.

The branch also includes [transaction handling](https://github.com/pingcap/tidb/pull/74405),
[version reporting](https://github.com/pingcap/tidb/pull/74411),
[collation changes](https://github.com/pingcap/tidb/pull/74412),
[correlated joins](https://github.com/pingcap/tidb/pull/74413),
[index lookup costing](https://github.com/pingcap/tidb/pull/74414),
[adding a column and index together](https://github.com/pingcap/tidb/pull/74538),
[startup during an upgrade](https://github.com/pingcap/tidb/pull/74539) and
[standalone SIGNAL](https://github.com/pingcap/tidb/pull/74541).
