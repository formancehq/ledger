# etcd WAL

This package is based on `server/storage/wal` from etcd `v3.7.1`. It retains
upstream's Apache-2.0 license, copyright notices, and package tests. It uses
the upstream `walpb` record and snapshot types directly.

After updating the upstream base, compare the WAL package changes and run both
this package's tests and Ledger's WAL tests. The changes to individual files
are marked in their source.

Upstream source: https://github.com/etcd-io/etcd/tree/v3.7.1/server/storage/wal
