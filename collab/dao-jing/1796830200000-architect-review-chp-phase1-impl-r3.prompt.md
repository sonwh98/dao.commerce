You are acting as **Lead System Architect** in read-only review mode, resuming your Phase 1 implementation review of `docs/design/chp-in-dao-jing.md` (`main@767eb27`) in `/Users/sto/workspace/dao.commerce`.

In Round 2 (`collab/dao-jing/1796828400000-architect-review-chp-phase1-impl-r2.gpt-6.2-astra.findings.md`), you verified 7 of 10 Round 1 findings resolved, 3 partially resolved, and raised **7 remaining findings (3 High + 4 Medium)** with verdict **"Revise before commit"**.

All 7 Round 2 findings have now been remediated in the uncommitted working tree, with targeted regression tests added in `test/dao/commerce/chp_test.clj` (`round-2-architect-findings-regression-test`) and `test/dao/commerce/main_test.clj`.

### Summary of Round 2 Remediations to Verify

1. **R2 #1 (High — Literal CHP text bypasses closed HTML policy)**:
   - `resources/views/order-detail.chp`: replaced `"&larr; Back to Order History"` with Unicode `"← Back to Order History"`.
   - `src/cljc/dao/commerce/chp.cljc`: removed `:esc` from `allowed-helpers` and `call-helper`; bumped `execution-abi` (`:helper-table-version 2`, `:renderer-version 3`); introduced unified `escape-html-bounded!` + `emit-text-leaf` used for ALL CHP text (literal strings, `:chp/get`, `:chp/call`) and string attribute values in `eval-template` without double-encoding.
   - `test/dao/commerce/main_test.clj`: updated assertion to expect `"← Back to Order History"`.
   - Regression test: strict XML DOM parse (`parse-xml-doc`) of rendered literal + dynamic + `:str` HTML with `<img src=x onerror=alert(1)><b>lit</b> & "q"` confirms zero injected elements/attributes and exact unescaped text content (zero double-encoding).

2. **R2 #2 (High — Effect result delivery lacks trusted provenance)**:
   - `src/cljc/dao/commerce/program.cljc`: added `make-shop-program` and `make-admin-program` binding an unforgeable per-site `effect-secret` in `await/go*` env; gated all owner-delivered effect confirmation keys (`:order-selected`, `:order-select-rejected`, `:order-saved`, `:order-rejected`, `:admin-saved`, `:admin-rejected`, `:basket-loaded`, `:auth-verified`, `:auth-rejected`) on `(if (= (get s :_effect-secret) effect-secret) s {})`.
   - `src/cljc/dao/commerce/effects.cljc`: added `:effect-secret` to `make-effects` and tagged `send-confirm!` payloads with `:_effect-secret`.
   - `src/cljc/dao/commerce/main.cljc`: `assemble-site` generates a per-site random `effect-secret` (never sent to the browser) and passes it to `make-shop-program`, `make-admin-program`, and `effects/make-effects`.
   - Regression test: Bob submits forged `{:order-selected oid}` and `{:auth-verified ...}` via `POST /k/<token>` — VM state is unaffected; Alice legitimately selects her own order and sees `Order FL-1001`.

3. **R2 #3 (High — Timed join in `main/start!` can reintroduce concurrent owners during shutdown)**:
   - `src/cljc/dao/commerce/main.cljc`: refactored `start!` to use a `CountDownLatch` (`stop-signal`) instead of `Thread/sleep`, execute `((:stop! site))` inside the owner `loop-thread`'s `finally` block (strictly single-owner drain/close), expose `:owner-thread`, and make `:stop!` idempotent (`compare-and-set!`) waiting on `(.join ^Thread loop-thread)` before `kit/server-stop!`.
   - Regression test: deliberately delays an owner step by 250ms, calls `(:stop! srv)` mid-step, and asserts zero overlap between stepping and `store/close!`, that `store/close!` runs on `(:owner-thread srv)`, and that `kit/server-stop!` runs strictly after `store/close!`.

4. **R2 #4 (Medium — End-to-end output budget & non-scalar stringification)**:
   - `src/cljc/dao/commerce/chp.cljc`: added `min-sse-frame-bytes` (`120`), `scalar-str-arg?`, `scalar-utf8-bytes`, and streaming `escape-html-bounded!` charging exact escaped UTF-8 bytes while emitting; enforced scalar/collection types in `call-helper` and `emit-text-leaf` before string conversion; updated `render-sse-patch-bounded` to reject `limit < min-sse-frame-bytes` (`:invalid-frame-budget`) and enforce the caller's `limit` on overflow fallbacks (falling back to compact `compact-sse-fallback-hiccup` if `fallback-hiccup` exceeds `limit`).
   - Regression test: verifies non-scalar `:chp/get`/`:str`/`:blank?` rejection, `&`-expansion bomb abort, `< min-sse-frame-bytes` fail-closed, and overflow fallback `<= 120` UTF-8 bytes.

5. **R2 #5 (Medium — Projector purity vs. diagnostic delivery)**:
   - `src/cljc/dao/commerce/view.cljc`: made public `shop-project` strictly pure (`(:sse (shop-project-detailed st token model))`, zero side effects).
   - `src/cljc/dao/commerce/main.cljc`: `assemble-site` wires `shop-project-adapter` calling `view/shop-project-detailed` and recording diagnostics via `chp/record-diagnostics!` on the owner/driver side.
   - Regression test: verifies calling `view/shop-project` directly produces identical output with zero mutation to `store/chp-diagnostics`, while the owner/driver adapter records `:output-budget-exhausted` in `store/chp-diagnostics`.

6. **R2 #6 (Medium — Journal atomicity & pending entry validation)**:
   - `src/clj/dao/commerce/chp_sync.clj`: added `valid-pending-entry?` validating view key, `chp/validate-event`, `(= view-name (:view-name ev))`, `(<= (:clock ev) own-clock)`, publish blob schema + exact `blob-address` match, and nil blob on withdraw; extracted `atomic-move!` and removed non-atomic `REPLACE_EXISTING` fallback in `save-sync-state!` so `AtomicMoveNotSupportedException` fails closed with `:atomic-move-unsupported` and cleans up `.tmp`.
   - Regression test: verifies `AtomicMoveNotSupportedException` fail-closed + `.tmp` cleanup + intact prior journal, plus 5 malformed pending entry cases.

7. **R2 #7 (Medium — Sync invocation undoing its own withdrawal)**:
   - `src/clj/dao/commerce/chp_sync.clj`: tracks `withdrawn-this-run` (from both `:withdraw-views` and replayed pending `:withdraw` events) and excludes those view names from step 3's publication scan.
   - Regression test: publishes v1, edits local `orders.chp` to v2, runs `sync-views!` with `:withdraw-views ["orders"]`, and confirms only `:withdrawn` is emitted and the view remains withdrawn.

### Verification Run
- `clojure -M:dev:test` in `/Users/sto/workspace/dao.commerce`: **Ran 23 tests containing 383 assertions. 0 failures, 0 errors.**
- All changes remain uncommitted in the working tree.

### Review Instructions
1. Read the modified files directly in the working tree (`resources/views/order-detail.chp`, `src/cljc/dao/commerce/{chp,program,effects,view,main}.cljc`, `src/clj/dao/commerce/chp_sync.clj`, `test/dao/commerce/{chp_test,main_test}.clj`) and inspect `git diff` as needed.
2. Reconcile each of the 7 Round 2 findings (`Resolved` / `Partially resolved` / `Unresolved`) with exact file/line evidence.
3. Flag any new regressions or remaining commit blockers (if any).
4. Issue a clear final verdict (**"Approve for commit"** or **"Revise before commit"**). Do not modify any files.
