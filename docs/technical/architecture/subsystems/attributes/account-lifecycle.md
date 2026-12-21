# Account current-state lifetime

An account incarnation records the current state of a persisted ledger address:
its persistence, insertion, update and first-usage dates.

NORMAL accounts retain their volume cells, metadata and dates when balances reach
zero. TRANSIENT accounts never persist newly created volume cells and must end
the proposal with zero balance. A previously persisted cell whose account type
becomes TRANSIENT remains until drained. Native TRANSIENT metadata does not
create an account-date row; an existing dated account retains its dates.

An account-type-only proposal does not enumerate or reclassify existing accounts.
Later account writes use the final chart of their successful proposal. Admission
coverage and proposal size remain independent of matching stored-account count.
Apply reads only declared coverage and performs no Pebble reads to discover cells.

Admission loads dependent attributes and their incarnation from one snapshot.
Cache keys, primary keys, coverage IDs and Bloom hashes use canonical
address-based attribute identity.

The primary-store checker derives incarnation persistence and dates independently from
verified audit history. Complete checkpoints preserve those primary projections;
secondary usage and read indexes are rebuilt from retained source history.
