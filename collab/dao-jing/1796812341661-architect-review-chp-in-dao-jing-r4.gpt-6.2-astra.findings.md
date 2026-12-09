Completed-GMT: 2026-12-09 10:32:54 GMT
Completed-Local: 2026-12-09 17:32:54 +07
Coding-Agent: codex
Session-ID: 01a25a04-5136-7bb0-994e-2b2b91a6d6dc
# Task: Architecture Review (r4) of Content-Addressed .chp Views in dao.jing & dao.stream
Role: Lead System Architect
Implementers:
- Model: gpt-6.2-astra | Assigned: 2026-12-09 17:32:21 +07 | Status: completed | Rationale: Round 4 follow-up resuming the existing Codex Lead System Architect thread (01a25a04-5136-7bb0-994e-2b2b91a6d6dc) per docs/agents/delegate-invocation-reference.md session-continuity rules to verify reconciliation of r3 findings in docs/design/chp-in-dao-jing.md at main@142feb1.

## 1. Architecture decision

**Approve for Phase 1.** At `main@142feb1`, r4 defines the evidence needed to commit, activate, delete, and retry a publication. In particular, a higher transaction watermark cannot authorize activation: the owner must find the exact occurrence in a specific verified manifest and independently match the projected revision. Deletion now has an equally precise settlement rule. All eight Round 3 items are resolved at the design level. The implementation gates below belong in Phase 1 acceptance.

## 2. Round 3 finding reconciliation

Line references are to the [r4 design](/Users/sto/workspace/dao.commerce/docs/design/chp-in-dao-jing.md).

| Round 3 item | Disposition | Evidence |
|---|---|---|
| H1. Exact commit evidence | Resolved | Lines 68–80 require a manifest-specific query matching request ID, view, revision, operation, and address on one occurrence. Line 256 tests a higher-`t` manifest that lacks that occurrence. |
| H2. Delete settlement | Resolved | Lines 114–118 advance `:view/rev-t` on delete. Lines 79–80 and 183–185 require both active-view absence and the exact tombstone revision. Recreation uses that revision for CAS and ancestry. |
| H3. Typed action lowering and object authorization | Resolved | Lines 227–235 specify a verified principal, a filtered context, per-view descriptors, literal argument encoding, host-owned token handling, and an ownership check when the action is consumed. Line 259 tests a valid action against a foreign order. |
| M1. Request ID scope | Resolved | Lines 72–74 reserve IDs across the owner. Lines 120–135 persist principal and command fingerprint with the occurrence, distinguish matching retries from conflicting reuse, and support receipt lookup after durable recovery. |
| M2. Reply delivery versus commit outcome | Resolved | Lines 84–89 fence new requests, return the receipt for a confirmed commit, and give an appended command with unknown settlement a retryable `:indeterminate` result. Reply draining precedes HTTP and storage teardown. |
| M3. Migration batch recovery | Resolved | Lines 198–204 route binding, occurrence, and migration-marker datoms to the same stream. Migration reads a verified basis, skips a completed version, and appends the marker with all missing defaults in one transaction. |
| Implementation gate. Observable bounds and pure diagnostics | Resolved | Lines 218–223 put limits at reading, parsing, evaluation, helper execution, and encoding. Lines 234 and 241 define validation order and return diagnostics as data. Line 260 specifies limit and replay tests. |
| Phase 2. Queryable lowering | Resolved | Line 264 sends lowering facts through `:commerce/space-indexer` and links source address, lowering ABI, graph, and capabilities. Runtime checks continue to govern data-dependent output. |

## 3. Remaining findings

No remaining architectural blocker was identified. Four integration details warrant explicit acceptance checks because the current code exposes different contracts from the proposed feature.

| Severity | File:line | Invariant / evidence | Recommended correction |
|---|---|---|---|
| Implementation gate | `chp-in-dao-jing.md:70` · `src/cljc/dao/commerce/indexer.cljc:136` | The existing commerce `published-db` helper obtains the indexer’s current manifest. Settlement must use the address from the particular drained manifest record. Reading a moving HEAD would lose the correspondence between evidence and decision. | Open `dao.space.query/published-db` with the recorded manifest address and query all occurrence fields on the same `pub-eid`. In the regression test, advance HEAD between draining the record and checking it. |
| Implementation gate | `chp-in-dao-jing.md:227–235` · `src/cljc/dao/commerce/program.cljc:124` · `src/cljc/dao/commerce/view.cljc:89` | The current `"order"` transition accepts `arg` as the selection, and the existing click helper builds an expression string. Filtering the rendered detail page alone would leave the proposed consumption-time check unimplemented. | Exercise the normal `POST /k/<token>` path with a foreign order ID and verify the specified denial. Separately, round-trip encoded arguments through HTML parsing and Datastar evaluation. Derive ownership from the verified principal on that same session. |
| Implementation gate | `chp-in-dao-jing.md:61–62,223,241` · `src/cljc/dao/commerce/main.cljc:222` | The diagram places `{:hiccup :diags}` at the public projection boundary, while the detailed contract assigns `{:hiccup :diagnostics}` to `render-view`. Existing begin and project callers consume HTML and SSE strings. Also, encoding can fail after a bounded writer has produced a prefix. | Keep the structured result internal, use one diagnostics key, and preserve the public HTML/SSE contracts. Buffer one bounded result before emitting it. Test overflow late in encoding and require exactly one complete error projection, with diagnostics emitted by the owner. |
| Implementation gate | `chp-in-dao-jing.md:84–89` · `src/cljc/dao/commerce/main.cljc:245` | Current site shutdown stops the shop and admin boundaries before closing the store. The new contract requires an owner-stepped drain while the HTTP egress path is still usable. A disconnected client can make physical delivery impossible even after commit. | Test shutdown through the assembled site with both an open and a disconnected exchange. Preserve the committed receipt independently of delivery, bound the drain, and verify that no writer or pending request remains held after close. |

## 4. Confirmed properties

- **Explicit ownership and control.** Publication state, request reservations, and compilation caches belong to the assembled owner. The CLI submits commands through HTTP. Flow advancement, activation, diagnostics, and shutdown each have an explicit owner turn.
- **Storage and algebraic consistency.** Immutable content addresses identify template bytes. Immutable occurrence entities identify publications. Tombstones retain revision order across deletion, while the active projection omits deleted views. Existing transaction-local replacement semantics support the paired retractions and assertions.
- **Rendering and session isolation.** Preparation occurs outside request projection. Templates receive customer-scoped data, while the host owns credentials, tokens, and action lowering. Publication becomes visible on an ordinary projection without advancing a parked continuation.
- **Recovery and portability.** The static defaults inventory, verified migration basis, and atomic marker provide a clean bootstrap and restart contract. Four-host parity, queryable VM lowering, and multi-peer adoption have separate release gates.

This was a read-only architecture review. No files were edited and no tests were run.
