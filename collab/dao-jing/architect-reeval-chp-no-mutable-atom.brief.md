# Architecture Re-Evaluation Brief: Eliminating Datomic v1's Mutable Atom from `chp-in-dao-jing.md`

- **Role:** Lead System Architect
- **Mode:** Read-only architectural re-evaluation (do not edit repository files)
- **Target Design:** `/Users/sto/workspace/dao.commerce/docs/design/chp-in-dao-jing.md` (r4 at `main@142feb1`)
- **Prior Review Thread:** `01a25a04-5136-7bb0-994e-2b2b91a6d6dc` (`collab/dao-jing/1796812341661-architect-review-chp-in-dao-jing-r4.gpt-6.2-astra.findings.md`)

## 1. Owner's Architectural Objection

Although r4 was approved for Phase 1, the owner flagged a foundational architectural regression: **r4 accidentally rebuilt Datomic storage v1's mutable-atom / single-writer CAS pattern on top of `dao.jing`.**

Per `/Users/sto/workspace/datomworld/docs/datomic.md`:
- **Datomic v1** coupled storage to a mutable root pointer (`ClusteredStore/set-ref` storing `{:rev nnn :key k}`) guarded by caller-incremented `:ensure {:rev ...}` CAS on `KVStore` and serialized through a single-writer transactor.
- **Datomic `core2`** recognized overwriting as the root flaw and eliminated `:ensure`/`:rev` from the value path by splitting storage into three concerns:
  1. `val-store.spi` (`Put`, `Get`, `Delete`) — pure immutable content-keyed values; no `:rev`, no `:ensure`, no overwrite, no coordination.
  2. `log.spi` (`Append`, `Scan`) — append-only log; no overwrites.
  3. `atom.logged` (`DurableAtom`) — derived on top of the log rather than stored as a mutable cell.

Per `/Users/sto/workspace/datomworld/docs/design/dao.jing.md`, **`dao.jing` already embodies this lesson**: it has no mutable roots, no CAS records, no deletes, and no atoms (`dao.jing/get` throws on anything other than a strict `:segment/<algorithm>-<digest>` content address). And in `datom.world`, **`dao.stream` + independent peer interpreters folding streams via algebraic `⊕`** is the core model—there are no locks and no single mutable cell.

Yet across r1–r4, `docs/design/chp-in-dao-jing.md` re-introduced Datomic v1's mutable-atom machinery *above* `dao.jing` to answer *"which `:segment/...` is currently bound to view X?"*:
- **Mutable binding cell + tombstones:** `:view/address` and `:view/rev-t` updated via retract+assert pointer swings, with `:view/rev-t` retained as a tombstone on delete (mirroring v1 `set-ref`).
- **CAS & ABA machinery:** caller-supplied `:expected-rev`, `:stale-parent` rejection, and cross-view `:request-id` reservation (mirroring v1 `:ensure {:rev ...}`).
- **Locks & single transactor:** `:pending-views` / `:pending-requests` locks, serialized single-owner HTTP endpoint (`POST /admin/chp/publish`), and complex shutdown settlement (`200` vs `503 :indeterminate`) required solely to linearize those mutable-cell swaps.

**Core principle from the owner:** *We should not rebuild the mutable atom, which is a flaw in Datomic storage v1. The core idea is simple: store `.chp` as immutable data in `dao.jing`, emit append-only facts on `dao.stream`, and let independent interpreters materialize their own views.*

## 2. Required Reading

Read first:
- `/Users/sto/workspace/datomworld/docs/datomic.md` (especially Datomic v1 `KVStore`/`ClusteredStore` vs. §1 `core2` separation of `val-store`, `log`, and `atom.logged`)
- `/Users/sto/workspace/datomworld/docs/design/dao.jing.md`
- `/Users/sto/workspace/dao.commerce/docs/design/chp-in-dao-jing.md` (r4 at `main@142feb1`)
- `/Users/sto/workspace/dao.commerce/collab/dao-jing/1796812341661-architect-review-chp-in-dao-jing-r4.gpt-6.2-astra.findings.md`

Cross-check against current `dao.commerce` code:
- `/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/flow.cljc`
- `/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/view_algebra.cljc`
- `/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/streams.cljc`
- `/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/store.cljc`
- `/Users/sto/workspace/dao.commerce/src/cljc/dao/commerce/main.cljc`

## 3. Evaluation Questions

1. **Diagnosis:** Confirm whether r4's `:view/rev-t` + retract/assert + `:expected-rev` + `:pending-views`/`:pending-requests` + single HTTP transactor design indeed reproduces Datomic v1's mutable-atom flaw, and identify any other places in r4 where mutable-cell assumptions leaked in.
2. **Keep vs. Cut Audit:** Classify every mechanism in r4 into:
   - **Cut (v1 mutable-atom artifact):** complexity that exists only because r4 simulates an in-place mutable pointer (e.g., retract+assert bindings, `:view/rev-t` tombstones, `:expected-rev` CAS, ABA guards, `:pending-views` locks).
   - **Keep (true invariant):** properties that remain genuinely required even in a pure append-only `dao.jing` + `dao.stream` architecture (e.g., blob materialized in `dao.jing` before an interpreter activates a reference, bounded pure EDN interpreter, safe typed action lowering, object-level authorization, pure `{:hiccup :diagnostics}`, deterministic error projection).
3. **Pure `dao.jing` + `dao.stream` Replacement (r5 Sketch):**
   - **Data model:** How should `.chp` publication and withdrawal be represented purely as immutable `dao.jing` blobs + append-only `dao.stream` facts (zero retractions, zero mutable cells, zero CAS)?
   - **Interpreter fold (`view_algebra.cljc`):** How should independent peer interpreters derive the active view map deterministically via algebraic `⊕` when multiple publications arrive (including concurrent publishers), while keeping full history intact?
   - **Availability & activation:** Without locks or `:pending-views`, how does an interpreter handle a stream fact referencing a `:segment/...` blob that hasn't arrived in local `dao.jing` yet (e.g., stay on last resolvable view or deterministic fallback until the blob is present)?
   - **Authoring / publishing boundary (`bb chp:sync`):** What is the simplest, lock-free path from `resources/views/*.chp` to `dao.jing` + `dao.stream` that respects `dao.commerce`'s actual `flow.cljc` topology without turning the HTTP server into a Datomic v1 transactor?
4. **Trade-Offs:** Explicitly call out the one real semantic trade-off—losing Datomic v1's reject-on-stale-rev CAS in favor of append-only convergence (where all facts land and the fold selects the active view deterministically)—and state whether any workflow in `dao.commerce` actually needs strict CAS or if append-only history + deterministic fold is strictly better.

## 4. Requested Output Structure

1. **Verdict** on the Datomic v1 mutable-atom diagnosis.
2. **Keep vs. Cut Table:** `r4 mechanism | verdict (Cut / Keep / Simplify) | rationale`.
3. **Proposed r5 Architecture** (concise, concrete: data model, stream/flow wiring, `view_algebra` `⊕` fold, blob-availability / activation rule, authoring ingress, and retained security/purity invariants).
4. **Trade-Offs & Open Risks** (only genuine architectural risks in the simplified model, with recommended mitigations).
