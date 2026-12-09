# Lead System Architect Review — Round 6 (Final Verification): Commit `25e673c` (Pera Wallet Ownership Proof & Checkout Hardening)

You are acting in read-only mode as Lead System Architect resuming session `01a25a04-5136-7bb0-994e-2b2b91a6d6dc` (`gpt-6.2-astra`) in `/Users/sto/workspace/dao.commerce`.

## Context
Per user instruction to keep commit scope clean, the work was landed as two separate local commits on `main`:
1. **`44ff508`** — `feat(chp): implement Phase 1 content-addressed .chp views in dao.jing` (18 files, strictly Phase 1 CHP; 0 remaining Architect CHP findings from Round 5).
2. **`25e673c`** — `fix(auth): enforce session-bound Ed25519 Pera wallet login and pre-broadcast checkout gate` (12 files), implementing all 3 remaining Round 5 findings (`collab/dao-jing/1796832000000-architect-review-chp-phase1-impl-r5.gpt-6.2-astra.findings.md`):
   - **R5 #1 (High)**: Bind wallet challenge to its issuing surface, lineage, and occurrence; apply uniformly before both default and custom verifiers; consume the challenge only after verification succeeds; test 2 live sessions (unused proof from A rejected on B, A still succeeds, replay rejected) and the shop-to-admin boundary.
   - **R5 #2 (Medium)**: Recheck session/verified wallet after async `signTransaction` resolves before `sendRawTransaction`, with a browser-host test using mocked Pera SDK.
   - **R5 #3 (Medium)**: Enforce canonical Base32 Algorand address re-encoding (`(= addr (encode-algorand-address pubkey))`) so non-canonical trailing Base32 bits are rejected.

## Changes Made in Commit `25e673c`
1. **`src/cljc/dao/commerce/main.cljc`**:
   - Exposed `:facts facts` from `assemble-app` and passed `:shop-facts`, `:admin-facts`, and optional `:wallet-verifier` to `effects/make-effects`.
   - Forwarded `:oauth-verifier` and `:wallet-verifier` in `main/start!`.
2. **`src/cljc/dao/commerce/effects.cljc`**:
   - Enforced canonical Base32 Algorand address re-encoding (`(= addr (encode-algorand-address pubkey))`) in `decode-algorand-address`.
   - Drained `:shop-facts` and `:admin-facts` (`dao.star.facts/fact-kind` = `:consumption`) into `last-consumed` (`{[surface lineage] predecessor-occ}`) to establish trusted consumer context.
   - Added `verify-session-wallet-login!` checking `(= supplied-challenge (str "dao.commerce:wallet-login:" expected-occ))` and `(not (contains? @(:consumed-challenges fx) [surface lineage expected-occ]))` uniformly **before** both custom and default verifiers, and marking `[surface lineage expected-occ]` consumed **only after** verification succeeds.
3. **`src/cljc/dao/commerce/program.cljc` & `src/cljc/dao/commerce/view.cljc`**:
   - Routed `wallet-connect` through `verify-wallet-login` / `:wallet-verified` / `:wallet-rejected`, gated `submit-order` on server-verified `:wallet`, and projected `:data-wallet-challenge` and `:data-verified-wallet`.
4. **`src/cljc/dao/commerce/client_program.cljc`, `src/cljs/dao/commerce/browser.cljs`, and `resources/public/js/dao-commerce-client.js`**:
   - Forwarded `:challenge` through the register VM; signed the DOM session challenge via Pera `signData`.
   - Upgraded `pay-and-submit-order-with-deps!` to verify `(and (not (str/blank? expected-addr)) (= expected-addr (:connected-address @runtime-state)) (= expected-addr (get-verified-wallet)))` on entry, before signing, AND again after async `.signTransaction` resolves right before `.sendRawTransaction`.
   - Rebuilt `resources/public/js/dao-commerce-client.js` via `shadow-cljs release client` (0 warnings).
5. **Tests (`test/dao/commerce/wallet_auth_test.clj`, `test/dao/commerce/main_test.clj`, `test/dao/commerce/browser_test.cljs`, `deps.edn`, `shadow-cljs.edn`)**:
   - JVM tests covering canonical Base32 alias rejection, 2-live-session cross-session unused-proof rejection (A still succeeds, replay fails), shop-to-admin boundary rejection, custom `:wallet-verifier` session-binding enforcement, production checkout, `main/start!` wiring, and `client-program` VM `:challenge` forwarding.
   - Added `:cljs-test` alias in `deps.edn` and `:browser-test` (`:target :node-test`) build in `shadow-cljs.edn` running `test/dao/commerce/browser_test.cljs` against mocked DOM, Pera SDK, and `algosdk` (unverified entry -> 0 broadcasts; wallet changed during `signTransaction` -> 0 broadcasts; unchanged verified wallet -> 1 broadcast + `submit-order`).

## Verification Run
- `clojure -M:dev:test`: `Ran 27 tests containing 423 assertions. 0 failures, 0 errors.`
- `clojure -M:cljs -m shadow.cljs.devtools.cli release client`: `Build completed. (145 files, 2 compiled, 0 warnings)`
- `clojure -M:cljs:cljs-test -m shadow.cljs.devtools.cli compile browser-test` + `NODE_PATH="../datomworld/node_modules" node target/browser-test.js`: `Ran 1 tests containing 16 assertions. 0 failures, 0 errors.`

## Review Instructions (Read-Only)
Inspect commits `44ff508` and `25e673c` (and the files above) and verify:
1. Whether all 3 Round 5 findings (**R5 #1 High**, **R5 #2 Medium**, **R5 #3 Medium**) are completely resolved with zero remaining High or Medium blockers.
2. Whether `44ff508` is cleanly scoped to Phase 1 `chp-in-dao-jing` and `25e673c` is cleanly scoped to wallet-auth/checkout hardening.
3. Provide a clear final verdict (**"Approve"** / **"Approve to push"** or **"Revise"**) with a concise reconciliation table for R5 #1–#3.
