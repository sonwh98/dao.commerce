You are acting as **Lead System Architect** in read-only review mode, resuming your Phase 1 implementation review of `docs/design/chp-in-dao-jing.md` (`main@767eb27`) in `/Users/sto/workspace/dao.commerce`.

In Round 3 (`collab/dao-jing/1796830200000-architect-review-chp-phase1-impl-r3.gpt-6.2-astra.findings.md`), you confirmed 6 of 7 Round 2 findings resolved and identified **3 remaining findings (1 High + 2 Medium)** with verdict **"Revise before commit"**.

All 3 Round 3 findings have now been remediated in the uncommitted working tree, with targeted regression tests added in `test/dao/commerce/chp_test.clj` (`round-3-architect-findings-regression-test`) and updated wallet-proof verification in `test/dao/commerce/main_test.clj`.

### Summary of Round 3 Remediations to Verify

1. **R3 #1 (High — Client-asserted `wallet-connect` ownership)**:
   - `src/cljc/dao/commerce/program.cljc`:
     - Storefront `wallet-connect` no longer binds `(get s :wallet)` directly; it emits `{:op "verify-wallet-login" :wallet (get s :wallet) :wallet-proof (get s :walletProof) :basket-id bid :cart cart}` and binds `wallet` only on an owner-tagged (`_effect-secret`) `:wallet-verified` confirmation.
     - Storefront `submit-order` no longer allows `(get s :wallet)` to override or bind `wallet`; it requires an already-verified session `wallet`.
     - Admin `wallet-connect` emits `{:op "verify-wallet-login" :wallet (get s :wallet) :wallet-proof (get s :walletProof)}` and binds `wallet` only on a secret-tagged `:wallet-verified` confirmation.
   - `src/cljc/dao/commerce/effects.cljc`:
     - Added fail-closed default `verify-wallet-proof` (rejects unverified client-asserted wallet claims unless an owner-side verifier is configured via `:wallet-verifier`).
     - Handled `"verify-wallet-login"` in both `handle-shop-effect` (loads/merges basket and returns `:wallet-verified` / `:wallet-rejected`) and `handle-admin-effect` (verifies wallet proof AND `store/admin-authorized?` before returning `:wallet-verified` / `:wallet-rejected`).
   - `src/cljc/dao/commerce/main.cljc`: wired optional `:wallet-verifier` through `assemble-site` into `effects/make-effects`.
   - `test/dao/commerce/chp_test.clj` (`round-3-architect-findings-regression-test`): exercises ordinary `POST /k/<token>` `wallet-connect` with missing/forged proof on both storefront (proving attacker cannot bind Alice's wallet or open `FL-1001`) and admin (proving attacker cannot bind `admin-wallet` or mutate stock), plus positive verified-proof flow.

2. **R3 #2 (Medium — Typed `:chp/action` argument validation & incremental bounded encoding)**:
   - `src/cljc/dao/commerce/chp.cljc`:
     - Replaced JVM `utf8-byte-length` with a zero-allocation UTF-8 codepoint length loop (no intermediate byte-array allocation).
     - Enforced `(:arg-type spec)` (`:string` -> `string?`, `:integer` -> `integer?`, default `scalar-str-arg?`) on evaluated `:chp/action` arguments BEFORE any string conversion, throwing `:disallowed-action-arg` on mismatch.
     - Added streaming `emit-js-attr-lit-bounded!` + `lower-action-attrs-bounded!` charging exact escaped UTF-8 bytes and eval steps incrementally during `:chp/action` and `:chp/route` lowering.
     - Bumped `:renderer-version` to `4` in `execution-abi`.
   - `test/dao/commerce/chp_test.clj`: verifies collection-valued `:order-id` fails with `:disallowed-action-arg` and oversized string `:order-id` aborts incrementally with `:output-budget-exhausted`.

3. **R3 #3 (Medium — Compact overflow SSE fallback preserves `data-token`)**:
   - `src/cljc/dao/commerce/chp.cljc`:
     - Bumped `min-sse-frame-bytes` to `256` and parameterized `compact-sse-fallback-hiccup` with `token`, emitting `[:div {:id "dao-commerce-app" :data-token (esc token)} "View Temporarily Unavailable"]`.
     - Updated `render-sse-patch-bounded` (3- and 4-arity) to pass `token` into `compact-sse-fallback-hiccup` and fail closed with `:invalid-frame-budget` if the caller's budget cannot fit even the token-preserving compact fallback.
   - `src/cljc/dao/commerce/view.cljc`: `shop-project-detailed` passes `token` to `chp/render-sse-patch-bounded`.
   - `test/dao/commerce/chp_test.clj`: verifies compact overflow patch stays `<= 256` UTF-8 bytes, preserves `data-token`, and a subsequent ordinary `POST /k/<token>` (`{:act "nav" :arg "cart"}`) using that extracted token drives the parked server session to `:page "cart"`.

### Verification Run
- `clojure -M:dev:test` in `/Users/sto/workspace/dao.commerce`: **Ran 24 tests containing 404 assertions. 0 failures, 0 errors.**
- All changes remain uncommitted in the working tree.

### Review Instructions
1. Read the modified files directly in the working tree (`src/cljc/dao/commerce/{program,effects,main,chp,view}.cljc`, `test/dao/commerce/{chp_test,main_test}.clj`) and inspect `git diff` as needed.
2. Reconcile each of the 3 Round 3 findings (`Resolved` / `Partially resolved` / `Unresolved`) with exact file/line evidence.
3. Flag any new regressions or remaining commit blockers (if any).
4. Issue a clear final verdict (**"Approve for commit"** or **"Revise before commit"**). Do not modify any files.
