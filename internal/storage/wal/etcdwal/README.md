# etcd WAL

This package is based on `server/storage/wal` from etcd `server/v3.7.5`
(`fa584c3d18508839a18415675572391aeacd0646`). It retains
upstream's Apache-2.0 license, copyright notices, and package tests. It uses
the upstream `walpb` record framing. `TestNew.wal.hex`
encodes the original upstream golden fixture byte for byte. The upstream WAL
version scanner imports a local copy of etcd’s `server/internal/legacyv2`
helper. Ledger does not call that scanner during WAL replay. A Ledger patch
preserves parent-directory `fsync` errors during WAL creation. Ledger also
uses a local record type to publish and sync the HardState and committed
membership together, using the upstream WAL framing and checksum. A forced
removal writes the membership record without HardState. New segment headers
carry forward the record until a snapshot covers it. The `SnapshotType`
payload keeps the upstream snapshot fields at their original numbers and
adds typed routes at field 4. Recovery reconstructs the Raft snapshot
directly from the WAL record and encodes the routes into its payload.

After updating the upstream base, compare the WAL package changes and run both
this package's tests and Ledger's WAL tests. The changes to individual files
are marked in their source.

Upstream source: https://github.com/etcd-io/etcd/tree/fa584c3d18508839a18415675572391aeacd0646/server/storage/wal
