# Ledger v3.0.0-rc.7 changelog

## Account incarnations and storage schema 4

- RC.7 requires a fresh cluster. Previous RC data directories and backups
  cannot initialize or restore RC.7. Existing client requests to the fresh
  cluster see only data written there after cutover. See the [operator cutover
  procedure and rollback boundary](upgrades.md#rc6-to-rc7-account-incarnation-storage-break).
- Account responses expose insertion and update dates from the current account
  incarnation. This change adds response fields. Existing gRPC clients can
  still call the account RPCs and decode their responses.
- The service gRPC protocol revision stays at 40 for this change.
