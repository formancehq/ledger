# Account current-state lifetime

Accounts retain their volume cells, metadata and dates when balances reach zero.
Account types define address patterns and segment constraints; they do not
select persistence behavior.

An account incarnation records insertion, update and first-usage dates. A write
creates the row when absent and updates the existing account dates. Admission
declares incarnation coverage alongside affected volume and metadata keys.
Account-type-only proposals do not enumerate or rewrite existing accounts.

Cache keys, primary keys, coverage IDs and Bloom hashes use canonical
address-based attribute identity. Apply reads only declared coverage and performs
no Pebble reads to discover account state. The checker derives account dates
independently from verified audit history. Complete checkpoints preserve the
same current state; secondary projections rebuild from retained history.
