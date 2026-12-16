# etcd WAL

This package is based on `server/storage/wal` from etcd `server/v3.7.1`
(`5e7fd0de9a57db03ecc11794dc40403a734c07bb`). It retains
upstream's Apache-2.0 license, copyright notices, and package tests. It uses
the upstream `walpb` record and snapshot types directly. `TestNew.wal.hex`
encodes the original upstream golden fixture byte for byte.

After updating the upstream base, compare the WAL package changes and run both
this package's tests and Ledger's WAL tests. The changes to individual files
are marked in their source.

Upstream source: https://github.com/etcd-io/etcd/tree/5e7fd0de9a57db03ecc11794dc40403a734c07bb/server/storage/wal
