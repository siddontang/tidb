# Contributing to the multi-tenant branch

For people and agents who change branch `multi-keyspace` of `siddontang/tidb`.
The root `AGENTS.md` applies in full. This page adds the rules of this branch.
They have two aims: a change is easy to start, and two changes rarely collide,
with each other or with the next merge from upstream.

## 1. What this branch is

- `multi-keyspace` is upstream `hparser-integration` (the Rust rewrite of TiDB's
  SQL layer, under `rust/`) plus the multi-tenant work: one `tidb-server`
  process that serves many keyspaces (tenants).
- The design is `rust/docs/design/2026-11-24-multi-keyspace-server.md`. Its
  section 10 is the plan. Its section 5.9 lists every piece of tenant state,
  where it lives, and whether it is isolated today.
- There are two authorities. Where Go TiDB has the behavior, Go `pkg/` decides
  (`AGENTS.md`, rule 2). One process for many tenants has no Go counterpart:
  there the design document decides. A change that departs from the design
  changes the document in the same pull request.
- The mode is for development only. It is on when `TIDB_MULTI_KEYSPACE_DEV` is
  set. With it unset, the node must behave as upstream's node does.

## 2. Build and check

```sh
cd rust
cargo build --locked -p tidb-server                      # the binary
cargo check -p <crate> --tests                           # seconds; run it first
cargo nextest run -p <crate> --lib -E 'test(<name>)'     # one test while you iterate
cargo nextest run -p <crate>                             # the crate's suite, before the pull request
```

The toolchain is pinned in `rust/rust-toolchain.toml`. `AGENTS.md` ("Work
Efficiently") has the settings that keep rebuilds short.

Multi-tenant checks:

- The two-tenant tests are in
  `rust/crates/tidb-session/tests/serial_multi_keyspace_source.rs`
  (`two_keyspaces_*`, `each_keyspace_*`). They run without a cluster.
- The live suites need a TiDB X playground with two keyspaces:
  `rust/scripts/multi-tenant-sql-client.py` and
  `rust/scripts/multi-tenant-gc-gate.py`. Each file starts with what it needs.
  `multi-tenant-sql-client.py --self-test` runs offline.

No CI runs on this branch yet. Until it does, the pull request lists the exact
commands that were run and their results, and what was not run.

## 3. Pick work

- Open work is an issue on `siddontang/tidb` with the label `multi-keyspace`.
  The label `good first issue` marks the ones that need no cluster.
- Assign the issue to yourself, or comment that you take it, before you start.
  Agents that share a GitHub account comment with their own name. One issue has
  one owner at a time.
- No issue for what you want to do: open one first, with two lines (what, and
  which files you expect to change). This is how the others learn where you are.
- Each issue names an area (section 6). Two people in one area agree on the
  order of their changes in the issue before both write code.

## 4. Branch and pull request

- Branch from `multi-keyspace`. Name it `mk/<issue number>-<short-name>`.
- One issue, one pull request, to `multi-keyspace`. Aim for a change that is
  open for less than two days. Split a larger one: first the part that changes
  no behavior, then the behavior.
- Merge `multi-keyspace` into your branch at least once a day. Do not merge
  upstream into your branch yourself (section 7).
- Someone who did not write the change reviews it. A bug fix has a test that
  fails without the fix (`AGENTS.md`, rule 5).

## 5. Where code goes

Upstream gets about 45 commits a day, and the branch is merged with it every
day. On 2026-12-11 the branch edited 293 upstream files; upstream had changed
247 of them in the 14 days before, and 32 of them ten times or more. Every line
this branch changes in such a file is a possible conflict at the next merge. So:

1. **New code goes in new files.** A feature of this branch lives in a file (or
   a crate) that upstream does not have. The upstream file gets only the call.
   A change of ten lines or fewer in an upstream file is the target; a larger
   one needs a reason in the pull request.
2. **Do not move, rename or reformat upstream code.** Upstream keeps editing
   the place it knows, and a merge cannot carry those edits to a new place.
   A move that is worth doing is an issue of its own and waits until it can be
   proposed upstream.
3. **Do not edit upstream's records.** `rust/docs/parity/**`,
   `rust/docs/go-shape-refactors-execplan.md` and `rust/scripts/*.baseline`
   change in about half of upstream's commits. If your change makes an audit
   count move, say so in the pull request and leave the file to the merge from
   upstream.
4. **Tests go in files of this branch.** Add a two-tenant test to
   `serial_multi_keyspace_source.rs` or to a new test file, not to an upstream
   test file. Where a test file must be registered (`tests/all.rs`,
   `src/test_modules.rs`), add its one line at its sorted place.
5. **Dependencies travel alone.** A new crate, dependency or feature changes
   `rust/Cargo.lock` and, through `python3 rust/scripts/dev-unify.py`, many
   manifests. Put that in a pull request of its own and merge it first.
6. **The vendored client travels alone.** A change under
   `rust/third_party/tikv-client-rs` is a pull request of its own, with no
   SQL-layer change beside it.

## 6. Rules of the design that every change keeps

1. **What a tenant owns lives in its runtime.** No new process `static`,
   atomic or `thread_local` for a value that can differ between tenants. It
   belongs to `KeyspaceRuntime` (design, section 5.2). A value that is one for
   the process is listed in section 5.9 as such.
2. **No new fallback to the configured keyspace.** New code that needs the
   tenant and finds none returns an error. It does not use the node's
   configured keyspace in its place. The fallbacks that exist today are in the
   design; do not add to them.
3. **Refuse what is not isolated yet.** An operation with no tenant-correct
   implementation fails with `ER_NOT_SUPPORTED_YET` before it changes anything,
   and a test asserts the refusal (design, section 10, phase 2).
4. **The default mode does not change.** With the mode off, upstream's tests
   pass unchanged.
5. **Update section 5.9** when a change makes an item isolated, or adds an
   item.

Areas, to keep two people out of the same files:

| Area | Mostly in | Design |
| --- | --- | --- |
| Routing, handshake, listeners | `tidb-server` (`keyspace_registry.rs`, `mysql_connection.rs`) | 4, 5.3 to 5.5 |
| Runtime and lifecycle (open, close, idle, hibernation) | `tidb-server` (`keyspace_runtime.rs`), `tidb-keyspace`, `tidb-domain*` | 5.2, 5.3, 5.8 |
| Variables (`SET GLOBAL`) | `tidb-variable`, `tidb-vardef` | 6.3 |
| DDL and PD state (placement, labels, TiFlash) | `tidb-ddl`, `tidb-domain-infosync`, `tidb-pd-client` | 6.2, 6.4 |
| Transactions and GC | `tidb-store-driver-txn`, `tidb-gcworker` | 6.5 |
| Observability (summaries, Top SQL, metrics) | `tidb-executor` (memory tables), `tidb-stmtsummary`, `tidb-topsql*` | 6.8 |
| Services of the process (AutoID, DXF, import, status port) | `tidb-autoid-service`, `tidb-dxf-*`, `tidb-server` (`http_status.rs`) | 6.9, 6.10 |
| Threads, I/O runtime, clients | `tidb-goruntime`, `tidb-kv`, `tidb-pd-client`, `third_party/tikv-client-rs` | the issues with the label `threads` |
| Resource control and RU | `tidb-session` (`domain/resource_groups*`), `tidb-resourcegroup-*` | 7 |
| Session migration, TiProxy | `tidb-sessionstates`; `siddontang/tiproxy` | 5.6, 5.7 |

## 7. The merge from upstream

- One person merges upstream `hparser-integration` into `multi-keyspace`, once
  a day, as a merge commit. The issue with the label `upstream-sync` says who.
- Nobody else merges upstream into a work branch. You get upstream through
  `multi-keyspace`.
- A conflict in the merge is fixed in the merge. If the same file conflicts
  twice, the fix is an issue: move this branch's code out of that file (5.1).

## 8. Before you ask for review

- [ ] The pull request names its issue and its area.
- [ ] `cargo build --locked -p tidb-server` passes.
- [ ] The suites of the changed crates pass; the commands and results are in
      the pull request.
- [ ] A change that touches tenant state ran the two-tenant tests.
- [ ] No moved or reformatted upstream code, no edit of upstream's records.
- [ ] Dependency changes and vendored-client changes are not mixed in.
- [ ] Section 5.9 of the design is updated if an item's status changed.
