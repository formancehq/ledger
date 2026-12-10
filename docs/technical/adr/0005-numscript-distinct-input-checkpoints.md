# 0005 — Bind Numscript dependencies with distinct-input XXH3 checkpoints

**Status:** Accepted for the v3.0 RC line (2026-12-09), with the mandatory RC.6-to-RC.7 stopped-upgrade boundary and the collision risk below.

## Context and requirement

Numscript dependency resolution can read metadata to select an account, then
read that account's balance. If the metadata changes between admission and
Raft apply, the declared preload coverage may name the old account. The
historical aggregate resolution hash is checked after re-resolution, so apply
can encounter an undeclared balance first and report a fatal coverage miss.
The order must instead return retryable stale inputs before following the
changed value. A genuinely undeclared read after matching evidence must remain
a fatal coverage failure, and apply must use only the declared, preloaded cache
keys.

The initial solution in this change stores an observation for each distinct
input. Each observation contains the typed account, asset, color, or metadata
key in clear, plus a value digest. These are additional copies of account
identifiers in the persisted Raft order. We want to avoid that extra clear
input identity while keeping deterministic stale-input classification and a
small proposal. This decision does not make the entire proposal confidential:
script text, coverage, and other order fields can still identify accounts.
An unkeyed digest can also reveal a low-entropy value by guessing candidates.

## Decision

Admission records each distinct typed input key and value in a local map.
After a query batch introduces at least one new key, it sorts only those new
keys by type and key, hashes the previous checkpoint followed by a count and
length-delimited key/value fields, and stores the first eight bytes of XXH3-128 in
`OrderTechnical.input_checkpoints`. A repeated read compares the value
against the local map and stores no additional digest. Apply repeats the
resolution through the coverage-gated cache, compares each checkpoint before
the next dependent query, and rejects a mismatch as
`STALE_INPUTS_RESOLUTION`. Historical orders keep their existing aggregate-hash path. New orders do not
carry the old aggregate hash. The checkpoint field is technical state, excluded
from audit and idempotency business-intent hashes.

## Alternatives considered

| Design | Evidence stored for a new order | Benefit | Cost or limitation |
| --- | --- | --- | --- |
| Per-input observations (original PR) | One clear typed key and 32-byte BLAKE3 value hash per distinct input, plus the old aggregate hash | Direct pre-check before re-resolution; repeats add no entries | Duplicates clear account and key information and reads each key once more at apply |
| XXH3 after every query batch | One cumulative 8-byte digest per batch, plus the old aggregate hash | No extra clear input keys; early comparison | Repeated calls add bytes; binds batch order; retains old aggregate work |
| Distinct-input BLAKE3 | One cumulative 32-byte digest per batch that adds a new key | No extra clear input keys or repeat-call growth; cryptographic collision resistance | Larger proposal than the chosen 8-byte digest; re-sorts and re-hashes the set |
| **Distinct-input XXH3 (chosen)** | One chained 8-byte digest per batch that adds a new key | No extra clear input keys or repeat-call growth; hashes each distinct input once | Binds batch boundaries and ordering; no protection against intentional collisions |

The chosen option hashes only each batch's new inputs, chained to the previous
digest. It is not a confidentiality mechanism or a cryptographic integrity check.

## Collision and rollout risk

For an ideal uniform 64-bit digest, two fixed, independently chosen distinct
inputs match with probability `2^-64`. That estimate describes accidental
matches only. If someone can choose both candidate inputs, the ideal 64-bit
birthday bound gives a substantial chance of some collision after roughly
`2^32` trials; matching one fixed target is a different problem. Neither
estimate proves that XXH3 resists a crafted collision. The
[xxHash project](https://github.com/Cyan4973/xxHash) explicitly
classifies XXH3 as non-cryptographic and unsuitable where resistance to attacks
is required. Truncating its 128-bit result to eight bytes further reduces the
stored comparison space. The maintainer accepts the 64-bit XXH3 checkpoint for
this release, including the lack of resistance to deliberately chosen
Numscript or metadata inputs. A collision could cause apply to miss a
changed dependency and classify a later undeclared read as a fatal coverage
failure. The claim that a crafted collision is practically impossible is not
established by these tests.

The new Raft technical field does not change the published gRPC service wire
contract. It does change apply behavior: old and new voters can classify the
same shifted order differently. The existing mandatory stopped-upgrade
boundary for this change must therefore remain in place. Old persisted orders
continue to decode and use their historical apply path; the new checkpoint
format is admitted only after the boundary.

## Cost and validation

Let `U` be the number of distinct input keys and `N` the number of query
batches that add a new key. The proposal carries `N` eight-byte digests plus
protobuf framing, with `N <= U`; repeated reads add no bytes. Each new-key
batch sorts only its new keys and hashes them once, giving at most
`O(U log U)` cumulative sorting and `O(U)` input hashing. Static scripts add no
checkpoint. This cost follows the number of values resolution reads, not all
preloaded balances. A script with many distinct dynamic inputs needs a
separate end-to-end admission and WAL measurement before a production limit
can be selected.

The minimal protobuf proposal fixture measured 16 bytes for one distinct
input and 1,009 bytes for 100 separate new-input batches. The corresponding
original-PR fixture measured 106 and 6,643 bytes; distinct-input BLAKE3
measured 40 and 3,409 bytes. A five-run, single-CPU microbenchmark of a
two-input resolution measured a median of 2,683 ns/op and 53 allocations for
the chosen design, versus 3,290 ns/op and 58 allocations for the original-PR
binding path in the same branch. These are local admission binding and encoded
fixture measurements, not end-to-end transaction throughput or actual WAL
growth. Cross-branch timing has host variability.

A cardinality benchmark runs dependency resolution with 1, 8, and 32 distinct
or repeated balance reads and measures the encoded technical order size. On an
Apple M5 Pro, a 100-iteration local run for 32 distinct reads measured 36,978
ns/op and 562 allocations for chained checkpoints versus 28,460 ns/op and 495
allocations for the legacy aggregate hash. The encoded technical order was 323
versus 36 bytes. At 32 repeated reads of one key, chained checkpoints measured
16,903 ns/op, 450 allocations, and 12 technical bytes versus 18,276 ns/op,
480 allocations, and 36 bytes for the aggregate hash. These figures describe a microbenchmark, not transaction
throughput or measured WAL growth; the encoded order is only the proposal's
technical portion. Representative end-to-end workloads remain necessary before
selecting a production limit.

Regression coverage must show metadata redirect returning stale before an
undeclared balance read, matching checkpoints followed by genuine
under-declaration remaining fatal, absent metadata being bound, repeated
reads adding no checkpoint, and historical orders retaining their path. The
affected Numscript, processing, and admission tests and focused race tests
passed in the experimental branch. The independent RC.7 signing schema-4
change selects a full stop and fresh-storage cutover instead of a restart on
RC.6 volumes. Its release gate proves that the ordinary image upgrade is
rejected and that the fresh cluster starts and writes after all RC.6 voters
stop. Focused aggregate-hash replay tests remain relevant to the code, but
the cutover does not migrate or replay RC.6 orders.
