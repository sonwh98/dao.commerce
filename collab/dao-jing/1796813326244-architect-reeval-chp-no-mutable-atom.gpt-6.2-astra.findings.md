Completed-GMT: 2026-12-09 10:49:18 GMT
Completed-Local: 2026-12-09 17:49:18 +07
Coding-Agent: codex
Session-ID: 01a25a04-5136-7bb0-994e-2b2b91a6d6dc
# Task: Architecture Re-Evaluation — Eliminating Datomic v1's Mutable Atom from chp-in-dao-jing.md
Role: Lead System Architect
Implementers:
- Model: gpt-6.2-astra | Assigned: 2026-12-09 17:48:46 +07 | Status: completed | Rationale: Re-evaluation follow-up resuming the Lead System Architect thread (01a25a04-5136-7bb0-994e-2b2b91a6d6dc) cited in collab/dao-jing/architect-reeval-chp-no-mutable-atom.brief.md per docs/agents/delegate-invocation-reference.md session-continuity rules.

## 1. Verdict

**The owner’s diagnosis is correct at the application-protocol level. I withdraw the r4 recommendation to implement conditional view bindings.** R4 kept `dao.jing` content-addressed, but made every publisher participate in replacing one logical cell per view. The publisher read its revision, proposed a replacement, and depended on a sole authority to reject competing replacements. The pending tables, ABA checks, and delete tombstone followed from that choice. My earlier reviews made that protocol internally consistent without first establishing that commerce needed its conditional-write guarantee. [R4 publication protocol](/Users/sto/workspace/dao.commerce/docs/design/chp-in-dao-jing.md:32)

The distinction in `core2` matters. Its value store, append log, and `atom.logged` are separate contracts. A durable atom remains an available *derived abstraction* for applications that need one. For `.chp`, the question “which publication should this interpreter render from these facts?” can be answered by a deterministic fold. It does not require an operation that replaces a reference only if every publisher agrees on its previous value. [Datomic storage analysis](/Users/sto/workspace/datomworld/docs/datomic.md) · [DaoJing storage boundary](/Users/sto/workspace/datomworld/docs/design/dao.jing.md:70)

The assumption also leaked into the mandatory status read before sync, the exact-manifest-plus-snapshot activation barrier, the second snapshot map maintained for revision CAS, and the requirement to settle an HTTP command as a globally meaningful publication outcome. The existing Flow owner, fenced ingress writer, index HEAD, and local render cache serve different purposes. They remain useful for local resource ownership, recovery, and execution. None needs authority to choose a winner for other interpreters. [R4 activation and shutdown](/Users/sto/workspace/dao.commerce/docs/design/chp-in-dao-jing.md:66) · [Commerce materializer](/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/flow.cljc:222)

## 2. Keep vs. cut

| r4 mechanism | Verdict | Rationale |
|---|---|---|
| Canonical `.chp` payload, `segment-key`, `materialize!`, verified retrieval | Keep | These establish immutable content identity and locally verified bytes. Many publication facts can reference one blob. |
| Retract/assert binding swings, `:view/rev-t`, CAS tombstone, `:view-revs` | Cut | Publish and withdraw can each be positive assertions. The active map and withdrawal status are projections. |
| `:expected-rev`, `:stale-parent`, ABA checks, mandatory status-before-write | Cut | An authorized publication remains valid evidence even when another author publishes first. |
| `:pending-views`, `:pending-requests`, global request-ID reservations and collision locks | Cut | Stable immutable event identity and an idempotent fold handle redelivery. Distinct events coexist. |
| Occurrence entities, publisher provenance, parent revision and audit queries | Simplify | Keep immutable events and verified provenance. An optional observed predecessor can document author intent; it grants no permission and imposes no precondition. |
| `POST /admin/chp/publish`, status endpoint, correlated replies | Simplify | Keep an authenticated transport adapter where a separate CLI needs it. Report the appended event ID. Status can expose this peer’s projection and availability. |
| Exact manifest membership, synchronized activation, shutdown settlement | Simplify | Preserve exact evidence for any claim that an event is durably indexed. Remove it from ordinary rendering and transport acknowledgement. Keep bounded drain, fencing, and close. |
| Fifth ingress, transaction router, independent storage and view peers, explicit stepping | Keep | They provide the declared stream topology and preserve separate interpretations of the same facts. |
| Static defaults, migration marker, verified recovery | Simplify | Ship deterministic baseline facts and a packaged blob inventory. Replaying a baseline must never override an authored publication or withdrawal. |
| Prepared render environment, bounded ABI-keyed cache, next-projection visibility | Keep | These are rebuildable local execution state. Rendering stays pure and publication leaves parked sessions intact. |
| Bounded EDN, filtered contexts, typed actions, output validation, object authorization, pure diagnostics and fixed errors | Keep | Their security and replay properties are independent of publication coordination. |
| Indexed VM lowering, program compatibility, four-host parity and multi-peer tests | Keep | These remain separate release gates. A future atomic UI release can itself be one immutable manifest referenced by one publication event. |

## 3. Proposed r5 architecture

**Data model.** Store the canonical template payload in Jing. Publish one immutable event containing `view-name`, `op` (`:publish` or `:withdraw`), verified origin, a logical clock value, and the segment address for `:publish`. Give the event an ID derived from its canonical body. Persist each event as a complete assertion-only transaction in `dao.space`, with its logical identity carried explicitly. A withdrawal has its own event ID and carries no replacement address. A rollback is a new publication of earlier bytes. Both previous publications remain queryable.

**Ordering and fold.** For each view, fold complete events as units. One concrete policy is lexicographic maximum over **`[logical-clock, operation-rank, origin-id, event-id]`**, with withdrawal winning at equal clock and canonical comparison for IDs. An origin issuing a new decision advances its clock beyond its own previous value and the relevant facts it has observed. Independent origins may produce equal clocks. The remaining fields break those ties identically on every host. Store the origin clock in the event; never substitute a receiver’s local transaction `t`, replay position, or wall time.

The binding peer emits `{view-name → event}`. `⊕` is pointwise maximum under that total order, so regrouping, reordering, or duplicating deliveries yields the same winner. Project a winning publish to its address and a winning withdrawal to absence. The complete log and covered index retain the losing events. Reuse the existing LWW merge pattern with the **whole event** as its value; folding address and operation in separate slots risks constructing a decision no publisher made. [Existing merge law](/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/view_algebra.cljc:33)

**Flow and authoring.** Add the fenced `:commerce/views` ingress and a stateless view-publication interpreter to `commerce-topology`. Route assertion batches over the existing `tx-router → tx-log` path. The space indexer observes the full history. The publication interpreter independently emits fragments to `view-fragments → view-compose`. Extend recovery routing and the documented topology together. [Flow assembly](/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/flow.cljc:365) · [Recovery routing](/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/streams.cljc:241)

`bb chp:sync` reads `resources/views/*.chp` and submits the payload to an authenticated host adapter. On its normal turn, the app validates the publication, materializes the blob locally, and appends the assertion batch through its Flow-minted writer. A separate CLI cannot access the running `:mem` handles; HTTP remains a reasonable way across that process boundary. Its success response means **this ingress accepted this event**. Another authorized origin can append independently without consulting this endpoint for a revision. Preserve the same event envelope on transport retry; an intentional later republication gets a new event. [Stream append contract](/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/streams.cljc:162) · [Site stepping](/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/main.cljc:239)

**Availability and activation.** Keep two separate local results: the *selected event* and its *render readiness*. A winning withdrawal immediately selects absence. For a winning publish, prepare the exact selected address under the installed ABI. If the blob is missing, use the fixed unavailable projection and retry on explicit content arrival or a bounded owner step. Recheck the winner before installing a prepared result. A late blob for a superseded event must never revive it. This choice gives a cold peer and a warm peer the same fallback for the same unavailable winner; it needs no history-dependent `last-good` cell.

Keep filesystem reads, DHT work, verification, and compilation outside begin/SSE projection. Retain the bounded EDN interpreter, customer-filtered context, host-owned token, typed action lowering, consumption-time authorization, and owner-emitted diagnostics. [Execution and projection contracts](/Users/sto/workspace/dao.commerce/docs/design/chp-in-dao-jing.md:210)

## 4. Trade-offs and open risks

- **Concurrent edits are accepted.** R5 gives up reject-on-stale-revision. Two authors can both succeed at appending, while only one publication wins the fold. No reviewed `.chp` workflow requires strict CAS: authoring, rollback, withdrawal, restart, and audit all work from immutable events. For this workflow, convergence is the better fit. If editors need to notice overlapping work, display both events and the observed predecessor; let an author resolve the disagreement by publishing again.
- **Ordering requires trustworthy, portable metadata.** An uncontrolled client timestamp could dominate future publications. Mint logical order at an authenticated origin, recover its clock from durable history, and bind origin identity to the event. Preserve original order metadata during import while allocating any required local storage IDs separately. Test disconnected concurrent authors, clock ties, duplicate delivery, and restart.
- **Convergence requires the same admitted facts; rendering also requires the bytes.** A DHT announcement alone supplies neither guarantee. Transfer or replay authorized event envelopes and independently fetch and verify their referenced blobs. Test opposite arrival orders, delayed content, withdrawals overtaking fetches, and eventual agreement after both peers have the same inputs.
- **Accepted, durable, and visible are different promises.** A `:mem` append can disappear on restart; an indexed durable publication can lose the fold; a selected publication can await its blob. Expose those states separately when needed. A durable-export or deployment workflow can query a verified manifest for event membership without imposing that barrier on every publisher or renderer.
- **Repeated sync must distinguish delivery from intent.** The same source may legitimately be published again after a withdrawal. Deduplicate retries by event ID, never by blob address alone. Give packaged defaults deterministic identities and a lower precedence class than authored events so restarting or upgrading a peer cannot silently restore a withdrawn view.

This was a read-only re-evaluation. No files were edited and no tests were run.
