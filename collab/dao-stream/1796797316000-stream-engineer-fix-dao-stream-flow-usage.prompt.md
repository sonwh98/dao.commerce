Created-GMT: 2026-12-09 06:21:56 GMT
Created-Local: 2026-12-09 13:21:56 +07

# Task: Fix `dao.stream.flow` v1 Host-Adapter Bugs, Design Doc Drift, and Conformance Tests in `dao.commerce`

Role: DaoStream and Distributed Protocol Engineer (`docs/agents/roles/stream-engineer.md`)

Provenance: Independent source & spec review of `/Users/sto/workspace/dao.commerce` by `codex` / `gpt-6.2-astra` (`thread_id`: `01a25972-4d16-7e83-b5de-11820cfa1920`), audited against landed `dao.stream.flow` v1 and `dao.stream.literal` on `datomworld` `master` (`5fa4e2b3` / `22eb0ab1`).
Full review artifact: `/Users/sto/workspace/datomworld/collab/dao-stream/1796796975000-reviewer-dao-commerce-flow-usage.gpt-6.2-astra.findings.md`.

## Context & Reference Truth
- **Target workspace**: `/Users/sto/workspace/dao.commerce`
- **Reference truth in `/Users/sto/workspace/datomworld`**:
  - `/Users/sto/workspace/datomworld/docs/design/dao.stream.flow.md` (landed v1 spec)
  - `/Users/sto/workspace/datomworld/docs/design/dao.stream.literal.md` (landed `#dao/stream` spec)
  - `/Users/sto/workspace/datomworld/docs/design/dao.stream.flow.durable.md` (future opt-in durable extensions — not implemented in v1)
  - `/Users/sto/workspace/datomworld/src/cljc/dao/stream/flow.cljc` (landed implementation)
  - `/Users/sto/workspace/datomworld/src/cljc/dao/stream/literal.cljc`
- **Target files to inspect first in `/Users/sto/workspace/dao.commerce`**:
  - `src/cljc/dao/commerce/flow.cljc`
  - `src/cljc/dao/commerce/store.cljc`
  - `src/cljc/dao/commerce/streams.cljc`
  - `src/cljc/dao/commerce/program.cljc`
  - `test/dao/commerce/main_test.clj`
  - `docs/design/dao.commerce.md`
  - `deps.edn`, `bb.edn`, `shadow-cljs.edn`

### Summary of Current State
The running `dao.commerce` store ALREADY uses the landed `dao.stream.flow` v1 API idiomatically for its 10-stream, 6-interpreter graph (`literal/stream-literal`, `(list '-> ...)`, `normalize`, `validate-ir`, `boot!`, `step!`, `close!`, `:fn`, `:args []`, `:input :event`, `:reducer true`, `:init`, `:result :control` with `:dao.stream.flow/{state, emit}`). However, the host adapter has two **P1** correctness bugs, two **P2** boundary/observability gaps, stale pre-rescope syntax in `docs/design/dao.commerce.md`, and a non-reproducible `:local/root` dependency pin in `deps.edn`.

---

## Required Fixes (Prioritized)

### P1-1: Fix Snapshot Eviction Cursor Freeze & Fault Handling in `drain-egress!`
- **Locations**: `src/cljc/dao/commerce/flow.cljc:61`, `:276-281`, `:385` (compare `docs/design/dao.stream.flow.md:228`).
- **Problem**: `drain-egress!` handles `:dao.stream/ok` specially and treats every other `stream/next` outcome (`:dao.stream/gap`, `:dao.stream/blocked`, `:dao.stream/end`, `:dao.stream/transport-error`, etc.) identically as the end of the drain, keeping the same pre-gap cursor. On `:evicting-snapshot` rings (e.g., `catalog-view` / storefront projection), once the ringbuffer evicts past the saved cursor, every subsequent tick hits `:dao.stream/gap` with the same pre-gap cursor forever and permanently freezes the storefront projection. Permanent read faults are also indistinguishable from an empty drain.
- **Required fix**:
  1. Dispatch on `:dao.stream/outcome` from `stream/next` explicitly inside `drain-egress!`:
     - `:dao.stream/ok` -> consume value, update cursor to `(:dao.stream/cursor r)`, continue draining.
     - `:dao.stream/blocked` / `:dao.stream/end` -> stop draining cleanly, preserve current cursor.
     - `:dao.stream/gap`:
       - On an `:evicting-snapshot` egress stream (`:catalog/view`, `:view/storefront`, etc.): **adopt `(:dao.stream/cursor r)`** and continue draining to catch up to the latest retained snapshot (and record a diagnostic/metric if appropriate).
       - On a complete-retention egress log (e.g. manifest/audit `memory-log`): surface the unexpected gap loudly as a host/store fault instead of silently stopping.
     - `:dao.stream/transport-error` / `:dao.stream/refused` / other failures -> surface as a read fault in diagnostics / return value rather than masking as empty drain.
  2. **Regression test** in `test/dao/commerce/main_test.clj`: deliberately overrun the view ringbuffer past capacity (`64`+) so the reader encounters `:dao.stream/gap`, and assert that `drain-egress!` adopts the recovery cursor and advances to the newest retained snapshot.

### P1-2: Fix Shutdown Settlement Timing & Premature Storage Release on `::flow/pending`
- **Locations**: `src/cljc/dao/commerce/flow.cljc:395-416`, `test/dao/commerce/main_test.clj:656` (compare `datomworld/src/cljc/dao/stream/flow.cljc:1206` and `docs/design/dao.stream.flow.md:423`).
- **Problem**:
  1. Shutdown currently appends clean settlement signals BEFORE `flow/close!` has fenced ingress writers, and ignores the settlement `stream/append!` outcomes.
  2. It retries `flow/close!` up to 9 times, and then runs `finally`, closing Jing / the DHT node EVEN IF the last `flow/close!` returned `:dao.stream.flow/pending`. The loop threads the successor runtime, so a caller attempting to retry receives a context whose backing storage has already been closed.
- **Required fix**:
  1. Fence/stop all domain submissions before signaling settlement; alternatively let `flow/close!` Fence phase run first or explicitly fence submissions at the host boundary and verify every settlement `stream/append!` returns `:dao.stream/ok` (retrying/surfacing errors rather than ignoring outcomes).
  2. Make shutdown cleanly resumable without re-appending already accepted settlement signals (track per-ingress settlement completion and accepted cursors/signals in runtime/assembly state).
  3. **Never release Jing / DHT / backend storage inside `finally` while `flow/close!` still returns `:dao.stream.flow/pending`!** Only close backing Jing/DHT resources once `flow/close!` reaches `:dao.stream.flow/ok` (or expose a clean resumable close step returning `{:outcome :pending ...}` with live storage intact so callers can finish teardown safely).
  4. **Regression test** in `test/dao/commerce/main_test.clj`: force a `:dao.stream.flow/pending` return from `flow/close!` (e.g., holding an unclosed egress reader handle open initially), verify Jing/DHT storage remains open and usable until the reader is closed and the retry with the successor runtime returns `:dao.stream.flow/ok`, then verify storage closes cleanly.

### P2-1: Surface `flow/step!` Diagnostics & Budget Exhaustion at Store Boundary
- **Locations**: `src/cljc/dao/commerce/flow.cljc:379-393` (compare `datomworld/src/cljc/dao/stream/flow.cljc:1115`).
- **Problem**: `step-flow!` threads the returned runtime cleanly into the runtime atom on every turn, checks `:busy?`, and enforces a 64-turn cap, but returns only whether a snapshot was drained. Both `:diagnostics` from `flow/step!` and whether `:busy?` was still `true` at the 64-turn cap are discarded — making stage faults look indistinguishable from an unchanged view.
- **Required fix**:
  - Preserve backward compatibility for existing callers needing view-changed status, while collecting and surfacing accumulated `:diagnostics` (any faults, gaps, settlement events) and `:busy?` / budget-exhaustion status in the `step-flow!` return value (or an exposed diagnostics hook/store field) and failing/reporting loudly on terminal faults in tests.

### P2-2: Confine Write Authority to Flow-Minted `:boundary` Writers
- **Locations**: `src/cljc/dao/commerce/flow.cljc:335-341`, `src/cljc/dao/commerce/streams.cljc:213`, `src/cljc/dao/commerce/store.cljc:63` (compare `datomworld/src/cljc/dao/stream/flow.cljc:474`).
- **Problem**: Assembly pulls raw handles out of `runtime :streams` (exposing all 4 domain handles plus internal `:jing-intake`) and `writer-for` falls back to the raw handle if a minted boundary writer is absent. Any caller obtaining a raw handle can bypass Flow's writer fence during shutdown.
- **Required fix**:
  1. Require Flow-minted `:boundary` writers (`(get-in boundary [sid :writer])`) for all flow-backed stores; remove the silent fallback to raw writable handles in `writer-for`.
  2. Keep internal handles such as `:jing-intake` private to the Flow runtime (do not leak them in public assembly handles).
  3. Expose strictly read-only surfaces (or `flow`-managed reader bindings) to consumers that inspect domain history.
  4. Add tests verifying refused writes after fencing and fault propagation through the store entry point.

### P2-3: Reconcile `docs/design/dao.commerce.md` with Landed `dao.stream.flow` v1 & Add Spec EDN Test
- **Locations**: `docs/design/dao.commerce.md:25,69-77,228-360,416,470` and `test/dao/commerce/main_test.clj:638`.
- **Problems**:
  1. Main pipeline example (`:291-360`) shows stage-ended pipelines (`:edge/http-ingress`) and pre-rescope `:exec {:kind :host/:yang :seam ... :mode :fold-project ...}` keys instead of v1 stream-bounded pipelines (`:dao.stream.flow/boundary :ingress`/`:egress` + `:boundary-writers`), qualified `:fn` symbols or `:args` factory calls, and `:result :control`.
  2. `:77` and `:470` promise a `ready-ports` hook for capacity-one backpressure on candidate streams, which does not exist in landed `dao.stream.flow` v1 (currently `flow.cljc:247` uses a pending vector).
  3. Documented EDN is never parsed/validated in tests (`main_test.clj:638` only validates the Clojure-constructed map in `src/cljc/dao/commerce/flow.cljc`).
  4. Design sections on atomic multi-stream checkout (`:25` vs `store.cljc:431`), individual correlation-ID verified witnesses (`:74` vs `streams.cljc:168`), and future opt-in durable control extensions (`dao.stream.flow.durable.md`) need clear alignment and explicit implementation-status notes.
- **Required fix**:
  1. Update `docs/design/dao.commerce.md` so the primary executable topology example reflects the actual deployed `dao.stream.flow` v1 graph (stream-bounded pipelines, `:boundary :ingress`/`:egress`, settlement bindings, qualified `:fn`/`:args`, explicit retention policies `:halt`/`:adopt`/`:reconcile`, and `clojure.edn/read-string` / `cljs.reader/read-string` with `{:readers dao.stream.literal/readers}` — noting the `dao.stream.flow.md` pinned-Jolt programmatic `(list '-> ...)` caveat if Jolt applies).
  2. Clearly label unimplemented/future features (proposed HTTP `:edge/http-ingress`, atomic checkout, per-correlation-ID durable witness verification, explicit admission/acknowledgement if capacity-one candidate pacing is needed, and `dao.stream.flow.durable.md` extensions) separately from what is deployed in v1 today.
  3. Add a test in `test/dao/commerce/main_test.clj` that extracts or reads the documented EDN topology string via `literal/readers`, runs `flow/normalize`, and runs `flow/validate-ir`.

### P3: Reproducible Dependency Pin in `deps.edn` & Clean `shadow-cljs.edn`
- **Locations**: `deps.edn:3,11-13`, `bb.edn:55`, `shadow-cljs.edn:1,7`.
- **Problem**: `deps.edn` currently points to an absolute `:local/root "/Users/sto/workspace/datomworld"` rather than a reproducible git SHA containing `5fa4e2b3` (or `22eb0ab1`), and `shadow-cljs.edn` embeds machine-specific browser paths.
- **Required fix**:
  - Pin a valid `datomworld` git SHA (at or descending from `5fa4e2b3` / `22eb0ab1`) cleanly with `:deps/root` / standard coords, move `:local/root "../datomworld"` into a dev alias if convenient for local co-development, clean up any machine-specific paths in `shadow-cljs.edn` (keeping existing CLJS builds working), and verify `bb test` and `shadow-cljs` builds cleanly against the pinned/alias setup.

---

## Acceptance Criteria & Verification
1. Work only in `/Users/sto/workspace/dao.commerce`. Do NOT commit, merge, or push unless explicitly requested.
2. All existing tests pass PLUS new regression tests for:
   - View ringbuffer `:dao.stream/gap` recovery (`drain-egress!` overrun test),
   - Resumable `::flow/pending` teardown without premature Jing/DHT close,
   - Stage diagnostics / budget exhaustion visibility & refused-write tests after writer fencing,
   - EDN string `literal/readers` -> `flow/normalize` -> `flow/validate-ir` test of the documented topology.
3. Run inside `/Users/sto/workspace/dao.commerce`:
   - `bb test` (and check CLJS build/test via `npx shadow-cljs` if configured)
   - `git status --short` and `git diff --stat` (preserve unrelated local files like `env.sh`, `prod.sh`, etc.).
4. Report changed files, exact test/build outputs, and any unresolved issues.
