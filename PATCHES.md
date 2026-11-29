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
