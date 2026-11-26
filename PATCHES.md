# Qualia patches on sqlx

`q/main` is upstream `v0.8.6` (`bab1b022`) plus the branches below. Consumers pin
`q/main`'s SHA, never the branch name. Maintainer: the qds team (q-core `api/qds`).

## q/fix/pg-unnamed-statements
Status: not proposed upstream yet
Two commits. `PgConnectOptions::unnamed_statements(bool)` prepares every statement
as the unnamed statement and caches none. With it on, Parse (+ Describe) ends in
Flush instead of Sync, so Parse, Bind, Execute and Sync share one implicit
transaction and a pooler in transaction mode (PgBouncer, Supavisor) cannot run the
Bind on another server connection. Off by default; off behaves as v0.8.6.
