# Postgres connection pool defaults

`ledger serve`, `ledger worker` and `ledger buckets upgrade` open their
Postgres pool from the `--postgres-*` flags registered by go-libs. The ledger
overrides one default:

| Flag | Environment variable | Default |
| --- | --- | --- |
| `--postgres-max-idle-conns` | `POSTGRES_MAX_IDLE_CONNS` | `5` (go-libs default: `0`) |
| `--postgres-conn-max-idle-time` | `POSTGRES_CONN_MAX_IDLE_TIME` | `1m` |
| `--postgres-max-open-conns` | `POSTGRES_MAX_OPEN_CONNS` | `20` |
| `--postgres-conn-max-lifetime` | `POSTGRES_CONN_MAX_LIFETIME` | `0` (no limit) |

## Why idle connections are kept

With 0 idle connections, `database/sql` closes every connection as soon as a
query returns, so each request opens a new one. With TLS
(`sslmode=verify-full`) and AWS IAM authentication
(`--postgres-aws-enable-iam`), that adds a handshake and a token signature to
every write: around 100 ms per write in #2558, against a median of about
27 ms with a few idle connections kept.

## Overriding the default

An explicit value always wins over the default, from the command line or the
environment. Set `--postgres-max-idle-conns=0` (or `POSTGRES_MAX_IDLE_CONNS=0`)
to keep the previous behavior of no idle connections. Idle connections are
still closed after `--postgres-conn-max-idle-time`.

## Connection budget

Each `serve` and `worker` process can now hold up to 5 idle connections when
traffic is low, in addition to the connections it uses while busy (bounded by
`--postgres-max-open-conns`). Count them against the database's
`max_connections`, and against any proxy (for example RDS Proxy or PgBouncer)
limits, when sizing the number of replicas.

Connections that held the session-level ledger lock go back to the pool only
after `pg_advisory_unlock` succeeds; if the unlock fails, the connection is
discarded so PostgreSQL drops the lock with the session
(`internal/storage/ledger/store.go`, `LockLedger`).
