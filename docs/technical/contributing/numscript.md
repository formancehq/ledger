# Numscript Support

Numscript is a domain-specific language (DSL) for expressing financial transactions. It provides a safe, declarative way to describe complex money movements with built-in support for multi-source/multi-destination transfers, overdrafts, and fee calculations.

## Overview

Ledger uses the official Numscript library to parse, compile, and run scripts.
Admission simulates the compiled script to predict coverage and effects. Each
FSM replica compiles the committed script text and executes it with the VM
against current covered values. See the [scripting subsystem](../architecture/subsystems/scripting/numscript-library.md).

### Key Capabilities

- **Safe money movements**: Prevents accidental money creation (except from `@world`)
- **Multi-source/destination**: Split payments or collect from multiple accounts
- **Overdraft support**: Bounded or unbounded overdrafts per account
- **Percentage-based splits**: Distribute amounts using percentages
- **Variable substitution**: Parameterize scripts with runtime variables
- **Metadata operations**: Set transaction and account metadata within scripts

## Enabled Features

Account interpolation, asset colors, `get_amount()`, `get_asset()`, and
mid-script calls are available without a pragma. The `oneof` selector and
`overdraft()` still require an opt-in.

| Feature flag | Description |
|--------------|-------------|
| `experimental-oneof` | `oneof` source or destination selector |
| `experimental-overdraft-function` | `overdraft()` for dynamic overdraft calculation |

Ledger rejects asset scaling and `scoped()` in branches the compiler lowers.
A pragma cannot enable these features. See
[the library compiler policy](../architecture/subsystems/scripting/numscript-library.md#syntax-validation).

## Basic Syntax

### Simple Transfer

```numscript
send [USD/2 1000] (
  source = @users:alice
  destination = @users:bob
)
```

### With Variables

```numscript
vars {
  account $source
  account $destination
  monetary $amount
}

send $amount (
  source = $source
  destination = $destination
)
```

### Multiple Postings

```numscript
send [USD/2 500] (
  source = @users:alice
  destination = @merchant
)

send [USD/2 50] (
  source = @users:alice
  destination = @platform:fees
)
```

### Setting Transaction Metadata

Use `set_tx_meta` to attach metadata to the transaction being created:

```numscript
set_tx_meta("type", "payment")
set_tx_meta("category", "purchase")
set_tx_meta("order_id", "order-12345")

send [USD/2 1000] (
  source = @users:alice
  destination = @merchant
)
```

The metadata will be stored on the created transaction and can be retrieved via the API.

### Setting Account Metadata

Use `set_account_meta` to attach metadata to accounts involved in the transaction:

```numscript
vars {
  account $destination
  monetary $amount
}

set_account_meta($destination, "account_type", "savings")
set_account_meta($destination, "created_by", "numscript")

send $amount (
  source = @world
  destination = $destination
)
```

This is useful for:
- Setting default account properties when first funding an account
- Tracking account categories or types
- Storing audit information about account creation

## Feature Examples

### 1. Account Interpolation (Dynamic Addresses)

Create dynamic account addresses using variable interpolation:

```numscript
vars {
  account $buyer
  string $order_id
  monetary $amount
}

send $amount (
  source = $buyer
  destination = @escrow:$order_id
)
```

**Usage:**
```bash
ledgerctl numscripts execute --ledger demo \
  --file escrow.num \
  --var "buyer=users:alice" \
  --var "order_id=order-12345" \
  --var "amount=USD/2 500"
```

This creates a transaction sending funds to `escrow:order-12345`.

### 2. Asset Colors

Track the origin of funds using asset coloring:

```numscript
#![feature("experimental-asset-colors")]

// Send specifically colored funds: the color qualifies the source bucket.
// Colors are uppercase (validated against ^[A-Z]*$).
send [USD/2 100] (
  source = @marketing:budget \ "PROMO"
  destination = @users:alice
)
```

Asset colors allow tracking where funds originated, useful for:
- Promotional credits
- Restricted fund usage
- Compliance tracking

### 3. Get Amount Function

Extract the amount from a monetary value:

```numscript
vars {
  monetary $payment
}

// Get just the numeric amount
amount = get_amount($payment)

send $payment (
  source = @treasury
  destination = @users:alice
)
```

### 4. Get Asset Function

Extract the asset from a monetary value:

```numscript
vars {
  monetary $payment
}

// Get just the asset (e.g., "USD/2")
asset = get_asset($payment)

send $payment (
  source = @treasury
  destination = @users:alice
)
```

### 5. Mid-Script Function Calls

Query balances during script execution:

```numscript
vars {
  account $user
}

// Query balance mid-script
current_balance = balance($user, USD/2)

send [USD/2 100] (
  source = $user
  destination = @treasury
)
```

### 6. OneOf Selector

Conditional routing based on fund availability:

```numscript
vars {
  monetary $amount
}

send $amount (
  source = oneof {
    @users:alice:primary
    @users:alice:secondary
    @users:alice:backup
  }
  destination = @merchant
)
```

The `oneof` selector tries each source in order until one has sufficient funds.

### 7. Overdraft Function

Calculate available overdraft dynamically:

```numscript
vars {
  account $user
}

// Calculate how much overdraft is available
available = overdraft($user, USD/2)

send [USD/2 1000] (
  source = $user allowing overdraft up to [USD/2 500]
  destination = @merchant
)
```

## Overdraft Patterns

### Bounded Overdraft

Allow overdraft up to a specific limit:

```numscript
vars {
  account $source
  account $destination
  monetary $amount
  monetary $max_overdraft
}

send $amount (
  source = $source allowing overdraft up to $max_overdraft
  destination = $destination
)
```

### Unbounded Overdraft

Allow unlimited overdraft (use with caution):

```numscript
vars {
  account $source
  account $destination
  monetary $amount
}

send $amount (
  source = $source allowing unbounded overdraft
  destination = $destination
)
```

## Multi-Source and Multi-Destination

### Multiple Sources (Fallback Pattern)

Draw from multiple accounts in order:

```numscript
vars {
  monetary $amount
}

send $amount (
  source = {
    @users:alice:checking
    @users:alice:savings
    @users:alice:credit allowing overdraft up to [USD/2 1000]
  }
  destination = @merchant
)
```

### Multiple Destinations (Split Payment)

Split a payment across multiple recipients:

```numscript
vars {
  monetary $total
}

send $total (
  source = @users:alice
  destination = {
    90% to @merchant
    10% to @platform:fees
  }
)
```

### Remaining Amount

Send whatever is left after specific amounts:

```numscript
send [USD/2 1000] (
  source = @treasury
  destination = {
    [USD/2 100] to @platform:fees
    remaining to @merchant
  }
)
```

## World Account

The special `@world` account represents an unlimited source of funds (money creation):

```numscript
// Fund an account from world (money creation)
send [USD/2 10000] (
  source = @world
  destination = @treasury
)
```

**Note:** Only `@world` can create money. All other accounts must have sufficient balance (or overdraft allowance).

## Variable Types

| Type | Declaration | Example Value |
|------|-------------|---------------|
| `account` | `account $name` | `users:alice` |
| `monetary` | `monetary $name` | `USD/2 100` |
| `string` | `string $name` | `order-123` |
| `number` | `number $name` | `42` |
| `portion` | `portion $name` | `1/4` or `25%` |

## CLI Usage

### Create Transaction with Numscript

```bash
ledgerctl numscripts execute --ledger demo \
  --file path/to/script.num \
  --var "source=users:alice" \
  --var "destination=users:bob" \
  --var "amount=USD/2 1000"
```

### Using Example Scripts

```bash
# Fund from world
ledgerctl numscripts execute --ledger demo \
  --file misc/numscript/examples/world_funding.num \
  --var "destination=treasury" \
  --var "amount=USD/2 100000"

# Simple transfer
ledgerctl numscripts execute --ledger demo \
  --file misc/numscript/examples/simple_transfer.num \
  --var "source=treasury" \
  --var "destination=users:alice" \
  --var "amount=USD/2 1000"

# Payment with fees
ledgerctl numscripts execute --ledger demo \
  --file misc/numscript/examples/payment_with_fees.num \
  --var "buyer=users:alice" \
  --var "seller=merchants:shop" \
  --var "platform=platform:fees" \
  --var "amount=USD/2 1000"
```

## HTTP API Usage

### Create Transaction with Script

```bash
curl -X POST "http://localhost:9000/demo/transactions" \
  -H "Content-Type: application/json" \
  -d '{
    "script": {
      "plain": "vars { account $src account $dst monetary $amt } send $amt ( source = $src destination = $dst )",
      "vars": {
        "src": "users:alice",
        "dst": "users:bob",
        "amt": "USD/2 1000"
      }
    }
  }'
```

## Error Handling

### Insufficient Funds

If a source account doesn't have enough balance (and no overdraft is allowed):

```json
{
  "errorCode": "INSUFFICIENT_FUND",
  "errorMessage": "account users:alice has insufficient funds for asset USD/2"
}
```

### Parse Errors

If the Numscript syntax is invalid:

```json
{
  "errorCode": "NUMSCRIPT_PARSE_ERROR",
  "errorMessage": "numscript parse error: unexpected token at line 3"
}
```

### VM Capacity Limits

The Numscript VM's bytecode encoding bounds how large a compiled script can
be. A script over a limit is rejected at admission with
`NUMSCRIPT_COMPILE_ERROR`. The message is the Numscript library's description
of the exceeded bound; the error has no structured facts:

```json
{
  "errorCode": "NUMSCRIPT_COMPILE_ERROR",
  "errorMessage": "numscript compile error: register bank overflow: more than 255 registers live at once in the string bank"
}
```

| Bound | Limit | What counts |
|---|---|---|
| String register bank | 255 live values | Account, asset and string values held at the same time, including every `account`, `asset` and `string` variable and the asset of every `monetary` variable |
| Int register bank | 255 live values | Numbers and amounts held at the same time, including every `number` variable and the amount of every `monetary` variable |
| Portion register bank | 255 live values | Portions held at the same time, including every `portion` variable |
| Bool register bank | 255 live values | Booleans the compiled program holds at the same time |
| Jump offset | 65,535 instructions | Instructions one forward jump can skip. A jump stays within one statement, so only a very large statement reaches it, such as about 3,450 `max` clauses in one in-order destination |
| String constant pool | 65,536 constants | Distinct string literals: account names, assets, metadata keys and string values |
| Int constant pool | 65,536 constants | Distinct number literals |

A value is live from the instruction that loads it until its last use.
Every `vars {}` variable is loaded when the program starts, so it occupies a
register until the statement that uses it last. A script with about 250
account variables can therefore exhaust the string bank even when each
variable is used once. A literal address is loaded where it is used, so it
does not hold a register across the script.

The limits depend only on the script text, never on its variable values or
on ledger state. The message wording belongs to the Numscript library and can
change between releases; match on `NUMSCRIPT_COMPILE_ERROR`, not on the text.

## Volume Preloading (Dependency Resolution)

Admission compiles the script and runs a single VM simulation. The wrapped
value source records the ordered balance and metadata reads. The VM's
postings and account metadata identify the keys needed for its effects.
Admission preloads the union of those keys and folds the predicted effects
into the batch overlay. The FSM executes the authoritative script with
current covered values. See [ordered preparation reads](../architecture/subsystems/fsm/preload.md#ordered-preparation-reads).

The simulated path determines coverage. If a changed input makes apply
take another path and need a new uncovered key, the request must be
re-admitted. A journaled key must always be covered.

#### Scope-qualified accesses

Ledger partitions volumes by color. The compiler rejects `scoped()`
during library save and inline compilation, including in fallback branches
that can run. Feature declarations in the script cannot enable it. The
[static check](../architecture/subsystems/scripting/numscript-library.md#syntax-validation)
covers the branches the compiler lowers. The VM's Ledger store still checks
the scope on each access.

#### Intra-batch effect accumulation

When several orders arrive in one atomic batch, the FSM applies them **sequentially** against a single mutated `WriteSet`, so a later order sees the balances and metadata written by earlier orders in the same batch. Admission mirrors this during discovery: each order is resolved against the pre-batch Pebble snapshot **with the accumulated effects of every preceding order layered on top** (`internal/application/admission/numscript_source.go`, `batchEffects`). Concretely, the balance/metadata effect of every preceding **mutating** order is folded — not just `CreateTransaction`:

- **`CreateTransaction`** — script/postings net `(input − output)` **balance deltas** per `(ledger, account, asset, color)`, plus `set_account_meta` writes; the caller-supplied `AccountMetadata` is folded **after** the script's writes because the FSM merges it with precedence over `set_account_meta` for the same key;
- **`RevertTransaction`** — the reversed-posting balance deltas (original destination → source, original source → destination), the inverse of the original postings, matching `processRevertTransaction`;
- **`AddMetadata`** (account target) — the metadata value it writes;
- **`DeleteMetadata`** (account target) — a **tombstone** for the key, so a later `meta()` resolves *absent* even if the pre-batch snapshot still holds a value.

Effects are predictions, not committed outcomes. A predecessor predicted to
skip contributes no effects. If admission's trial VM execution fails with a
business runtime error, discovery still proposes the order with its resolved
coverage and contributes no predicted script effects; FSM execution determines
the definitive result. An internal library panic is surfaced instead of being
treated as that best-effort case.

The next order's `admissionValueSource` then reads a balance as `snapshot value + accumulated delta`, and a metadata key as the batch's last write if any — a set returns its value as present, a tombstone returns absent (last-writer-wins) — so it resolves against exactly the state the FSM will present it.

Without this, a batch where order N spends funds order N−1 credits (or reads metadata order N−1 wrote or deleted) would resolve N against a stale (pre-batch) state and mis-predict its outcome — a permanent `STALE_INPUTS_RESOLUTION` on every retry. Layering the effects keeps admission's resolution — and therefore the preload key set and the preparation journal — consistent with sequential FSM apply.

### Stale-inputs Detection

When resolution's outcome depends on a current value (a `meta()`-resolved account, a `balance()`-derived amount), the preloaded key set is correct only for the *admission-time* state. If that value changes before the FSM applies the transaction, the preload set may be wrong.

Admission records the simulated VM's accesses in the
[ordered preparation journal](../architecture/subsystems/fsm/preload.md#ordered-preparation-reads).
At apply, the VM uses current values from the covered scope. A changed
balance can change the posting amount in the same attempt. If a changed
input leads to a new access outside coverage, apply returns
`STALE_INPUTS_RESOLUTION` before lookup. A journaled key still requires
coverage. Library selectors and deferred planning verify observations
strictly. A storage read failure during simulation leaves a preparation
gap. A static inline script can
carry an empty journal. Audit and idempotency hashes use the business
intent and exclude the technical journal.

### Preload-unavailable forwarding (idempotent-replay safety)

Stale-inputs detection handles the case where discovery *succeeds* but the values later drift. A harder case is when discovery **fails outright** at admission — e.g. a retry of an already-succeeded idempotent batch whose `meta(@cfg,"dest")` account was deleted after the original success, so the script no longer resolves. Failing fast there would return `DEPENDENCY_DISCOVERY_FAILED` to the client instead of replaying the frozen success — because admission runs *before* the FSM's idempotency dedup, and admission's view is pre-consensus and non-sequenced (it can even see a key as absent while the first request is still inflight). Admission is therefore **not authoritative** for the idempotency decision; only the FSM, applying in Raft log order, is.

So discovery failure is treated as a **preparation gap, not a verdict**:

- **Admission** — if the batch carries an idempotency key, admission does *not* fail fast. It marks the order with a `PRELOAD_UNAVAILABLE` journal and forwards it (no script dependency coverage and no journaled reads). Without a key there is no replay to preserve, so it keeps the cheap fail-fast (`DEPENDENCY_DISCOVERY_FAILED`).
- **FSM** — the per-proposal idempotency dedup runs *before* `ProcessOrders`, so a **replay short-circuits to the frozen outcome**. Without a replay, `ProcessOrders` executes the batch in sequence and fails the forwarded order **at its own position** with `ErrPreloadUnavailable` (`ERROR_REASON_PRELOAD_UNAVAILABLE`, `Kind=Unavailable`). An earlier order that fails definitively (`INSUFFICIENT_FUNDS`, `VOLUME_OVERFLOW`, …) therefore produces that audited, frozen verdict: admission's overlay folds earlier orders' effects without checking funds, so a script reading a balance the earlier order would overdraw is forwarded, and the FSM must not let that preparation gap mask the real rejection. `PRELOAD_UNAVAILABLE` surfaces only when every order before the forwarded one would have applied; the batch is atomic, so those effects are discarded with it. A forwarded order that whitelists `TRANSACTION_REFERENCE_CONFLICT` and carries a `reference` first goes through the ledger checks and the reference check, which read only keys the request declares: an existing reference skips the order, and a free one fails it with `ErrPreloadUnavailable` before anything admission did not plan is read. No other `skippable_reasons` entry turns a forwarded order into a skip.

That reason is **retryable and deliberately neither auditable nor freezable**: a preparation gap is not an executed business outcome. A non-replay preload-unavailable writes no audit entry or idempotency result; the client retries and eventually re-admits successfully or replays an outcome frozen by another proposal. The journal rides in `OrderTechnical`, so it is excluded from the idempotency hash — a forwarded retry hashes identically to the original, which lets the FSM dedup match and replay.

### Planning failures the FSM decides

A `CreateTransaction` or `ExecuteNumscript` that carries a `reference` and whitelists `TRANSACTION_REFERENCE_CONFLICT` is skipped by the FSM when the reference exists, before the script is looked at. Admission's `predictOrderSkip` only mirrors that decision to keep a skipped order's effects out of the batch overlay; it does not decide whether the script is planned. Every such order is planned. A planning failure is not refused at admission when the skip is predicted or the order is keyed, because the refusal would run before the FSM's idempotency dedup and could deny the replay of a batch that committed through the skip. An unkeyed order not predicted to skip keeps the fail-fast refusal: no outcome is retained for it.

A keyed order that resolves a library reference is treated the same way, whether or not the FSM can skip it. The script's content is stored state: the version can be missing on one attempt, which freezes `NUMSCRIPT_NOT_FOUND` under the key, and saved before the next. Refusing the planning failure of the saved script at admission would return it in place of the frozen outcome. Only an inline script's failure is a function of the request alone.

- **Admission** — on a planning failure it declares the keys `PrepareNumscriptDependencies` read before failing and carries the completed reads in a `REPLAN` journal. A predicted skip forwards planning failures except an unkeyed inline parse, compile, or argument-binding failure. Under an idempotency key it applies to the failures admission would otherwise refuse, for an order the FSM can skip and for a library reference, exact or `latest`. A host-context error or a recovered Numscript panic is always refused at admission. State-dependent failures of an order not predicted to skip keep the `PRELOAD_UNAVAILABLE` path above.
- **FSM** — `processCreateTransaction` runs its prologue first, so an existing reference skips the order. Otherwise `replanFailedScript` repeats compilation and, if it succeeds, runs the VM through the covered scope without staging effects. After consuming the journal, a reproduced definitive failure is audited and frozen. An uncommitted failure, such as an unclassified compile error, leaves the key free. Changed observations, a different read sequence, or successful re-planning return retryable `STALE_INPUTS_RESOLUTION`. A read that matches the journal and lacks coverage returns `COVERAGE_MISS`.

See the replay contracts for [a skipped scripted transaction](../architecture/subsystems/admission/idempotency.md#replay-after-a-skipped-scripted-transaction) and [a removed or late-saved reference](../architecture/subsystems/admission/idempotency.md#replay-after-a-referenced-script-is-removed).

These rules apply the [admission terminal-verdict criterion](../architecture/subsystems/admission/admission-terminal-verdicts.md): admission refuses only a failure that is a function of the request bytes, such as a compile error in an inline script, evaluated on every attempt on a path no FSM branch can bypass. `Admission.classifyResolutionFailure` separates the failures a state read caused; the decision flow is in [Numscript dependency-resolution failures](../architecture/subsystems/admission/idempotency.md#numscript-dependency-resolution-failures).

### Notes

- **Shared parsing cache**: admission simulation and FSM execution use the NumscriptCache's parsed entry, so a script is parsed once per cache instance (admission and the FSM apply path each own one). Execution never walks the parsed AST: the FSM compiles the committed script text locally and runs it with bound variables, caching one verified warm VM instance per local compilation on the cache's compiled side.
- **`force` mode**: with the transaction's `force` flag, the `VMStore` returns unlimited balances, so bounded sources still resolve but no real balance is consulted.
- **Resolution errors**: if resolution fails at admission (e.g. a `meta()` chain that cannot resolve), admission rejects the transaction as a business validation error before proposing — proposing without complete preloads would produce a doomed Raft apply. Three cases forward the order instead: an order the FSM can skip on its reference, a keyed library reference (see [planning failures the FSM decides](#planning-failures-the-fsm-decides)) and a keyed state-dependent failure ([preload-unavailable forwarding](#preload-unavailable-forwarding-idempotent-replay-safety)). The [terminal-verdict criterion](../architecture/subsystems/admission/admission-terminal-verdicts.md) states when a refusal may stay at admission.

## Performance Considerations

### Script Caching

Parsed Numscript programs are cached using an XXH3-128 hash of the script content. This avoids re-parsing the same script multiple times, significantly improving performance for repeated transactions with the same script.

Cache metrics are exposed via OpenTelemetry:
- `numscript.cache.size` - Number of scripts in cache

### Best Practices

1. **Reuse scripts**: Use variables to parameterize scripts rather than generating unique scripts
2. **Keep scripts simple**: Complex scripts with many sources/destinations take longer to execute
3. **Minimize balance queries**: Dependency resolution reads admission state; FSM execution reads the declared, preloaded cache. More distinct inputs increase resolution work, coverage, and proposal size.

## Related Documentation

- [CLI Reference](../../ops/cli.md) - CLI usage and examples
- [Numscript Examples](../../../misc/numscript/examples/README.md) - Ready-to-use example scripts
- [API Comparison](./api-comparison.md) - Feature parity with original ledger
