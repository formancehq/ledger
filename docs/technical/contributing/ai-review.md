# AI review contract

AI review is a correctness and risk-reduction pass, not a second implementation pass. The reviewer should minimize human attention by reporting only actionable findings that are supported by the repository, the diff, or a concrete execution path.

Use this contract for reviews performed by Codex, Claude, NumaryBot, or another AI reviewer.

## Automated Protobuf review

The advisory **Protobuf Review** workflow runs for ready, same-repository pull
requests targeting `main` that change a `misc/proto/**/*.proto` file. It runs on
opening, reopening, marking ready for review, pushing new commits, and
retargeting a pull request to `main`. Git checks the full diff before starting
OCR. The job summary records the reviewed commits, Protobuf and overall
coverage when reported, and findings. If OCR reports budget failures, the
summary counts the affected files, including how many are Protobuf files.
The workflow is separate from the required service protocol compatibility check.

The workflow checks out the PR base commit and reads the candidate from Git.
Open Code Review applies [the repository rule](../../../.opencodereview/rule.json)
from that base to Protobuf files and uses its default rules for other eligible
files in the diff. The rule asks the reviewer to follow changed fields into
their consumers, tests and documentation. A run has a token budget, so check the
reported coverage before interpreting an empty report.

To enable the workflow, configure an approved OpenAI Chat Completions-compatible
endpoint for Ledger source code. The endpoint must be reachable from
GitHub-hosted runners and the model must support tool calls. Set repository
variables `OCR_LLM_URL` (the API base URL) and `OCR_LLM_MODEL` (the model
identifier), and the repository secret `OCR_LLM_TOKEN`. Open the
**Protobuf Review** run in the repository's Actions tab to read the report.

## Review objectives

A review should answer four questions:

1. Does the change satisfy the stated task without changing unrelated behavior?
2. Does it preserve repository invariants and subsystem contracts?
3. Are the tests and validation strong enough to catch the regression class being changed?
4. Is there any concrete risk that should block merge or be surfaced to a human?

For significant technical decisions, also consume `docs/technical/contributing/product-technical-traceability.md` as the canonical intent chain. Use the documented product/operational need and observable requirement to judge implementation correctness. Never invent missing motivation or rewrite the requirement to match the code; missing or conflicting intent is a human-decision question, not a rationale to manufacture.

Do not use review bandwidth for personal style preferences, speculative refactors, or restating what the diff already says.

## Review context

The diff is the scope. Load, in this order, and stop when the changed behavior
is covered:

1. the diff, the PR description, and the changed files;
2. the [invariants](../../../AGENTS.md#invariants) the diff can affect;
3. every file and section named in the matching rows of the
   [routing table](../agent-context.md#routing-by-code-area); for a directory
   entry, its `README.md`, then only the files it links for the contracts the
   diff changes;
4. callers, callees, or tests needed to confirm a concrete execution path.

Read [`product-technical-traceability.md`](product-technical-traceability.md)
only when the PR makes a significant technical decision as that document
defines it. Run the
[audit contract maintenance](../agent-context.md#audit-contract-maintenance)
check only when the diff makes a manifest a candidate as that section
defines. Mechanical checks already run
by `agent-check-pr` and CI (formatting, generated files, lint, the protocol
gate) are evidence to read, not work to repeat.

### Follow-up rounds

Each round is a fresh invocation against the exact candidate. Record the
reviewed base and head. By default, review the commits since the last reviewed
head and the unresolved findings. Re-review the whole diff when the new commits
change its scope or touch a contract outside the earlier review, when history
was rewritten so the earlier head is no longer an ancestor, or when the
current base SHA differs from the recorded one, whether through a retarget, a
rebase, or the target branch advancing.

Report any newly substantiated defect the PR diff introduces, including one in
a commit an earlier round reviewed. Do not re-raise a resolved finding, or a
point an earlier round already weighed, without new evidence.

## Severity and blocking status

Severity describes impact. Blocking status describes whether the PR should merge before the finding is addressed. Keep them separate.

| Severity | Meaning | Typical examples |
|---|---|---|
| **P0** | Catastrophic or immediately unsafe | data corruption, security boundary bypass, deterministic-replica divergence, unrecoverable persisted-state damage |
| **P1** | High-impact correctness failure | wrong business result, lost/duplicated committed work, broken compatibility contract, deadlock in a production path |
| **P2** | Bounded correctness/reliability gap | incomplete validation, weakened regression test, race window, misleading authoritative docs, failure in a narrower path |
| **P3** | Non-critical improvement | readability, small cleanup, optional refactor, documentation polish with no correctness impact |

A finding is **blocking** when merging with it would knowingly accept incorrect behavior, violate an invariant or documented contract, leave a material regression untested, or make authoritative guidance materially false.

P0/P1 findings are normally blocking. P2 findings may be blocking or non-blocking depending on the demonstrated impact. P3 findings are normally non-blocking.

## Documentation review

Use [the documentation maintenance rules](../../../AGENTS.md#documentation-maintenance)
to decide whether the diff changes a contract and which canonical source needs
an update. Do not require a documentation edit merely because code changed, or
duplicate a contract in a README or neighboring page. Check
[audit-contract maintenance](ai-audit.md#maintaining-audit-contracts) separately;
its triggers still require synchronized manifest and companion updates.

Missing operationally relevant information, materially false guidance, or
contradictory guarantees are blocking documentation findings. Identify the
affected contract and the concrete impact on a client, operator, or maintainer.
A missing README edit is not a finding when its navigation and content remain
accurate. Wording preferences without a correctness impact are optional,
non-blocking suggestions.

## Evidence requirement

Every finding must identify a concrete failure mechanism. A valid finding should include:

- the affected file/symbol/path;
- what the code or documentation currently does;
- the execution path, invariant, test gap, or contract that makes this a problem;
- the user/system impact;
- what condition would make the finding resolved.

Prefer evidence from current code, tests, authoritative subsystem documentation, generated/API contracts, documented product/operational requirements, or reproducible command output.

Do not file a finding based only on:

- a generic best practice;
- a style preference not encoded by repository conventions;
- a hypothetical problem without a plausible path from the changed code;
- stale architecture assumptions contradicted by current code;
- a request to broaden the PR beyond its stated scope without a correctness reason.

If evidence is uncertain, say so and classify the item as a concern/question rather than presenting it as a confirmed blocker.

## Finding format

Use a compact structure:

```text
[P1][blocking] Short imperative title
Location: path/to/file.go:123 (symbol if useful)
Evidence: <specific execution path, invariant, test, or contract>
Impact: <what can go wrong>
Resolution: <observable condition that would resolve the finding>
```

Keep one root cause per finding. Do not split one issue into several comments merely because it appears at multiple call sites.

## What not to review

Do not report:

- formatting already enforced mechanically;
- generated-file drift already caught by canonical validation unless the check itself is bypassed;
- naming/style preferences that do not violate repository conventions;
- optional abstractions or refactors unrelated to correctness;
- unchanged pre-existing issues unless the PR makes them worse or the new change depends on them being correct.

If a pre-existing issue prevents the new change from being safe, explain that dependency explicitly.

## Test review

Do not accept a test merely because it passes. Check that the observation actually proves the behavior claimed by the test and, for significant decisions, the observable requirement recorded in the traceability chain.

For concurrency, timing, retry, and failure-path tests, prefer synchronization on an observable state transition over arbitrary sleeps. In particular, verify that a rewritten test still reaches the original regression state rather than only a nearby proxy state.

For changes to admission, preload coverage, cache planning, storage scans, or
proposal encoding, review the operational cost boundary as part of correctness.
Identify the request-sized work, any work proportional to persisted state, lock
scope, cancellation behavior, proposal/WAL amplification, and the validation
that proves the difference. Functional tests do not cover this review point by
themselves. State-dependent work is allowed when the semantics require it, but
its trigger, cardinality, cost shape, and failure strategy must be explicit.
Admission must release every lifecycle lock before waiting for the proposal
future and must never retain one through FSM application. Treat a violation as
a blocking finding. If the cost or lock lifetime is unexplained, request the
traceability and benchmark evidence before approval.

When a test is intentionally probabilistic or stress-based, state that clearly and verify that its failure signal corresponds to the invariant being tested.

## Review current evidence

Review the current PR diff and unresolved GitHub findings. Verify each claim
against the current code before treating it as a finding. After a change,
review the new candidate as [follow-up rounds](#follow-up-rounds) describes,
with its validation results.

## Final decision

Use one of these outcomes:

### APPROVE

No actionable findings or human-decision questions remain.

### FINDINGS

At least one actionable issue or human-decision question remains. List only the
items needed to make the candidate ready, followed by any materially useful
non-blocking concerns. State when repository evidence cannot decide a genuine
product choice, conflict, missing traceability, or proposed invariant change.

## Review summary

End with a compressed summary:

```text
DECISION: APPROVE | FINDINGS
Head reviewed: <commit SHA>
Blocking findings: <count>
Non-blocking findings: <count>
Validation considered: <relevant CI/checks/tests, or N/A>
Residual risk: LOW | MEDIUM | HIGH
```

The summary is a decision aid, not a transcript. Human reviewers should be able to understand why the PR is or is not mergeable without reconstructing the review process.
