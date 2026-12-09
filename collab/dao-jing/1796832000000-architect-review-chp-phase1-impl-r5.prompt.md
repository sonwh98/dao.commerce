# Lead System Architect Review — Round 5 (Final Commit Sign-Off): Phase 1 Implementation of `docs/design/chp-in-dao-jing.md`

You are acting in read-only mode as Lead System Architect resuming session `01a25a04-5136-7bb0-994e-2b2b91a6d6dc` (`gpt-6.2-astra`) in `/Users/sto/workspace/dao.commerce`.

## Context
In Round 4 (`collab/dao-jing/1796831000000-architect-review-chp-phase1-impl-r4.gpt-6.2-astra.findings.md`), all 3 Round 3 findings were marked Resolved (0 CHP findings remaining), leaving **1 High commit blocker**:
- **R4 #1 (High)**: Production Pera Wallet login and checkout were broken/unsafe under the new fail-closed wallet verification:
  1. `browser.cljs` posted `wallet-connect` without `walletProof` (and without a session challenge),
  2. `main/start!` did not forward `:wallet-verifier` (and `effects/verify-wallet-proof` had no real cryptographic default),
  3. `pay-and-submit-order!` could sign/broadcast an Algorand payment before the server confirmed a verified session wallet.

## Changes Made Since Round 4
1. **`src/cljc/dao/commerce/effects.cljc`**:
   - Implemented RFC 4648 Base32 encode/decode, `encode-algorand-address` / `decode-algorand-address` (32-byte Ed25519 pubkey + 4-byte `SHA-512/256` checksum), and JDK `Ed25519` signature verification (`verify-ed25519-bytes?`).
   - Upgraded default `verify-wallet-proof` to verify single-use session-bound challenges (`dao.commerce:wallet-login:<token>`) consumed atomically from `wallet-challenges`, accepting Pera `signData` (`"MX" || challenge`) or raw `challenge` Ed25519 signatures.
   - Threaded `:wallet-challenge` and `:wallet-challenges` through `invoke-wallet-verifier`, `handle-shop-effect`, `handle-admin-effect`, `make-effects`, and `step!`.
2. **`src/cljc/dao/commerce/program.cljc`**:
   - Forwarded `:wallet-challenge (get s :walletChallenge)` in `verify-wallet-login` effects for both `shop-program` and `admin-program`.
3. **`src/cljc/dao/commerce/main.cljc`**:
   - Added bounded single-use `wallet-challenges` atom in `assemble-site`, recording every rendered `token` in `begin-fn` and `project-fn` for both `shop` and `admin`, and passed `:wallet-challenges` into `effects/make-effects`.
   - Forwarded optional `:oauth-verifier` and `:wallet-verifier` in `main/start!` to `assemble-site`.
4. **`src/cljc/dao/commerce/view.cljc`**:
   - Added `:data-wallet-challenge` (`dao.commerce:wallet-login:<token>`) and `:data-verified-wallet` (`(or (:wallet model) "")`) to both `#dao-commerce-app` and `#dao-commerce-admin`.
5. **`src/cljc/dao/commerce/client_program.cljc`**, **`src/cljs/dao/commerce/browser.cljs`**, and rebuilt **`resources/public/js/dao-commerce-client.js`**:
   - Forwarded `:challenge` through the register VM `"login"` -> `"sync-login"` effect.
   - Added `get-wallet-challenge`, `get-verified-wallet`, `bytes->base64`, and `sign-wallet-challenge!` (Pera `signData` on the DOM challenge).
   - Updated `login-pera!` and `restore-session!` to sign the session challenge and post `{:act "wallet-connect" :wallet wallet :walletProof token :walletChallenge challenge :basketId bid}` (never storing single-use proofs in `localStorage`).
   - Gated `pay-and-submit-order!` strictly on `(and (not (str/blank? addr)) (not (str/blank? verified-wallet)) (= addr verified-wallet))` before touching `algosdk`, `signTransaction`, or `sendRawTransaction`.
   - Rebuilt `resources/public/js/dao-commerce-client.js` via `clojure -M:cljs -m shadow.cljs.devtools.cli release client` (`145 files, 2 compiled, 0 warnings`).
6. **`test/dao/commerce/chp_test.clj`**:
   - Added `round-4-architect-findings-regression-test` covering the default production `Ed25519` verifier (real `Ed25519` keypair + canonical Algorand address + Pera `MX` signature), missing-proof rejection & blocked `submit-order`, verified checkout creating `FL-1001`, single-use challenge replay rejection, `main/start!` default & custom `:wallet-verifier` wiring, and `client-program` VM `:challenge` forwarding.

## Verification Run
- `clojure -M:dev:test`: `Ran 25 tests containing 424 assertions. 0 failures, 0 errors.`
- `clojure -M:cljs -m shadow.cljs.devtools.cli release client`: `Build completed. (145 files, 2 compiled, 0 warnings)`

## Review Instructions (Read-Only)
Inspect the updated files above and verify:
1. Whether **R4 #1 (High)** is completely resolved across server (`effects.cljc`, `program.cljc`, `main.cljc`, `view.cljc`), browser (`client_program.cljc`, `browser.cljs`, compiled `resources/public/js/dao-commerce-client.js`), and regression tests (`chp_test.clj`).
2. Whether any new High or Medium regressions were introduced.
3. Provide a clear final verdict (**"Approve for commit"** or **"Revise before commit"**) with a concise reconciliation table for R4 #1.
