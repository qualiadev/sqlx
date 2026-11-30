# Qualia patches on sqlx

`q/main` is upstream `v0.8.6` (`bab1b022`) plus the branches below. Consumers pin
`q/main`'s SHA, never the branch name. Maintainer: the qds team (q-core `api/qds`).

## q/fix/pg-unnamed-statements
Status: not proposed upstream yet
Three commits. `PgConnectOptions::unnamed_statements(bool)` prepares every statement
as the unnamed statement and caches none. With it on, a query with arguments sends
Parse, Bind, Describe (portal), Execute and Sync in one write, the parameter types
taken from the arguments: one implicit transaction, which a pooler in transaction
mode (PgBouncer, Supavisor) keeps on one server connection, and one round trip.
An argument with no type keeps Parse + Describe + Flush, then Bind + Execute + Sync.
Off by default; off behaves as v0.8.6.

## q/fix/pool-quiescent-release
Status: not proposed upstream yet
One commit. `PoolOptions::ping_quiescent_on_release(false)` takes a connection back
without the release ping when Postgres reports it quiescent: nothing queued, nothing
unanswered, no transaction open. Anything outstanding (a dropped transaction's ROLLBACK,
a dropped query's rows, a failed statement) is still pinged. Off by default; off behaves
as v0.8.6.

## q/fix/pool-release-one-sync
Status: not proposed upstream yet
Two commits. Behind a transaction pooler a ping must not put a second ReadyForQuery behind
work already outstanding: Supavisor before 2.10 checks the backend in at the first idle
ReadyForQuery of a write and drops the rest, so a dropped transaction's ROLLBACK plus the
release ping's Sync, or a cancelled call's answer plus that Sync, left the ping waiting
forever and the connection counted in the pool's size for good. With
`PgConnectOptions::unnamed_statements` on, `ping` writes its Sync only when nothing is
outstanding; otherwise reading what is outstanding is the round trip.
`PoolOptions::release_ping_timeout` bounds the release ping: past it the connection is
closed and its slot freed. The same deadline bounds the close after a failed ping: over
TLS `close_hard` flushes first, and a rustls flush with nothing to write waits for the
peer to send something, so a silent pooler could hold the slot in teardown. At the
deadline the connection is dropped without a graceful shutdown. Both off by default; off
behaves as v0.8.6.
