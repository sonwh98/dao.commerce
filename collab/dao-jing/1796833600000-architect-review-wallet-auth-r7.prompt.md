# Lead System Architect Review — Round 7 (Final Push Sign-Off): Amended Commit `09c35e7`

You are acting in read-only mode as Lead System Architect resuming session `01a25a04-5136-7bb0-994e-2b2b91a6d6dc` (`gpt-6.2-astra`) in `/Users/sto/workspace/dao.commerce`.

## Context
In Round 6 (`collab/dao-jing/1796833000000-architect-review-wallet-auth-r6.gpt-6.2-astra.findings.md`), commit scope for `44ff508` (Phase 1 CHP) and the follow-up wallet-auth commit was confirmed clean, and R5 #3 (canonical Base32 address) was marked Resolved. Two surgical gaps remained in the wallet-auth commit (now amended as **`09c35e7`**):
1. **R5 #1 (High)**: Remove the 2-arity `ArityException` custom-verifier fallback, reject incompatible verifiers at configuration time, and test pairing an old/unused proof from session A with session B's current challenge.
2. **R5 #2 (Medium)**: Capture the checkout continuation token/action URL alongside the verified wallet, recheck both before `sendRawTransaction`, and add a browser-host test where the token changes during signing while the wallet stays identical (expecting 0 broadcasts).

## Changes Made in Amended Commit `09c35e7`
1. **`src/cljc/dao/commerce/effects.cljc`**:
   - Removed the 2-arity overload from `verify-wallet-proof` and removed the `ArityException` 2-arity fallback from `verify-session-wallet-login!` — every configured `:wallet-verifier` is invoked strictly as `(wallet-verifier w p expected-challenge)`.
   - Added `supports-3-arity?` and `validate-wallet-verifier!` called inside `make-effects` to reject non-3-arity `:wallet-verifier` functions at configuration time (`ex-info` `"Configured :wallet-verifier must be a 3-argument function [wallet proof challenge]"`).
2. **`src/cljs/dao/commerce/browser.cljs`** & rebuilt **`resources/public/js/dao-commerce-client.js`**:
   - Captured `expected-action-url (get-action-url)` at entry in `pay-and-submit-order-with-deps!`, required it to be non-blank on entry, and updated `session-still-authorized?` to check BOTH `(= expected-addr (get-verified-wallet))` AND `(= expected-action-url (get-action-url))` before signing and immediately before `sendRawTransaction`.
   - Rebuilt `resources/public/js/dao-commerce-client.js` via `shadow-cljs release client` (`145 files, 2 compiled, 0 warnings`).
3. **Tests (`test/dao/commerce/wallet_auth_test.clj`, `test/dao/commerce/main_test.clj`, `test/dao/commerce/browser_test.cljs`)**:
   - Updated `main_test.clj` stub verifiers to 3-arity `[w proof ch]`.
   - Added configuration-time 2-arity `:wallet-verifier` rejection tests and cross-session tests where session B pairs session A's unused proof with session B's own current challenge (rejected on both default Ed25519 and challenge-authenticating custom `:wallet-verifier`) in `wallet_auth_test.clj`.
   - Added case #3 in `browser_test.cljs`: wallet stays identical (`sample-wallet`), `[data-token]` advances (`"tok-2"` -> `"tok-3"`) during async `signTransaction` -> `:session-changed-before-broadcast`, 0 broadcasts, 0 `post-signals` calls.

## Verification Run
- `clojure -M:dev:test`: `Ran 27 tests containing 433 assertions. 0 failures, 0 errors.`
- `clojure -M:cljs -m shadow.cljs.devtools.cli release client`: `Build completed. (145 files, 2 compiled, 0 warnings)`
- `clojure -M:cljs:cljs-test -m shadow.cljs.devtools.cli compile browser-test` + `NODE_PATH="../datomworld/node_modules" node target/browser-test.js`: `Ran 1 tests containing 20 assertions. 0 failures, 0 errors.`

## Review Instructions (Read-Only)
Inspect amended commit `09c35e7` and confirm whether both remaining Round 6 items (**R5 #1 High** and **R5 #2 Medium**) are now Resolved, giving a clear final verdict (**"Approve to push"** or **"Revise"**).
