# Lead System Architect Review — Phase 1 `.chp` Implementation (Round 2)

You are resuming Lead System Architect session `01a25a04-5136-7bb0-994e-2b2b91a6d6dc` (`gpt-6.2-astra`) in **read-only mode** to review the working-tree remediation of all 10 findings (6 High + 4 Medium) from your Round 1 Phase 1 implementation review (`collab/dao-jing/1796818285000-architect-review-chp-phase1-impl.gpt-6.2-astra.findings.md`) against `docs/design/chp-in-dao-jing.md` (`main@767eb27`).

## Scope & Modified Files
Inspect the current working tree (`git diff` and full files as needed):
- `resources/public/css/dao-commerce.css`
- `resources/views/orders.chp`, `resources/views/order-detail.chp`
- `src/cljc/dao/commerce/chp.cljc`
- `src/cljc/dao/commerce/store.cljc`
- `src/cljc/dao/commerce/program.cljc`
- `src/cljc/dao/commerce/effects.cljc`
- `src/cljc/dao/commerce/view.cljc`
- `src/cljc/dao/commerce/main.cljc`
- `src/clj/dao/commerce/chp_sync.clj`
- `test/dao/commerce/chp_test.clj`, `test/dao/commerce/main_test.clj`

## Summary of Remediation Implemented
1. **Fail-closed CHP auth & credential-owned origin binding (High #1)**: `default-chp-auth-fn` returns `(constantly nil)` unless `:chp-principals` or non-blank `:chp-auth-token` is configured; credentials resolve strictly to server-configured `:permitted-origins` and `:permitted-tiers` (never trusting `X-Chp-Origin`).
2. **Owner-turn `dao.stream.http` boundary & ordered shutdown (High #2)**: `assemble-chp-boundary` routes `/admin/chp/status` and `/admin/chp/publish` through `http/make-boundary` + `http-jvm/handler`; request threads only enqueue via `http/accept!`, while admission, `store/step-store!`, and correlated egress emission run exclusively on the owner turn inside `:step!`. `stop!` fences `:chp` (503), drains queued owner-turn work while egress stays open, stops all HTTP boundaries, and then closes Flow/storage.
3. **Closed tag/attribute/value allowlist (High #3)**: Replaced denylists with closed `allowed-tags` and `allowed-attrs` (`:src` only on `:img` via `valid-local-url?`, zero `:style`/`on*`/`data-*` on template elements), enforced both statically (`validate-ast!`) and dynamically (`validate-evaluated-hiccup!`, with `:chp/host-lowered?` metadata on lowered `:button` nodes). Moved `.chp` inline styles to CSS classes.
4. **View-scoped LRU cache key (High #4)**: Keyed compiled cache by `[execution-abi view-name addr]` in `sync-render-env!`.
5. **Single-grammar bounded EDN parser, bounded body read, expansion budgeting & streaming UTF-8 serialization (High #5)**: Implemented `read-bounded-edn` (including `#:ns{...}` namespace maps), hard-capped `InputStream` read loop in `read-body-bounded`, portable UTF-8 byte length via `dao.host.bytes`/`dao.host.text`, incremental `:max-eval-steps` + `:max-output-bytes` charging during helper/expansion work, and streaming UTF-8 byte-bounded `render-hiccup-bounded` / `render-sse-patch-bounded`.
6. **Order authorization at action consumption (High #6)**: `(= a "order")` in `program.cljc` emits `{:op "select-order" ...}` without mutating `:page` or `:selected`; `effects.cljc` verifies ownership on the owner turn and emits `:order-selected` or `:order-select-rejected`.
7. **Crash-safe & locked CLI origin journal (Medium #7)**: `chp_sync.clj` fails closed on corrupt/malformed journal (`:corrupt-sync-state`), writes via sibling temp file + `FileChannel/force(true)` + atomic `Files/move`, and serializes concurrent threads/processes via `ReentrantLock` + OS `FileChannel/lock`.
8. **Strictly pure `render-view` & diagnostic delivery (Medium #8)**: `render-view` requires an immutable `prepared-render-env` snapshot (throws `:mutable-render-env` on live atom); `shop-project` delivers diagnostics to `store/chp-diagnostics`.
9. **Exact canonical event identity (Medium #9)**: `validate-event` enforces exact `(= id (jing/segment-key body))`.
10. **Cross-platform feature-flag parity (Medium #10)**: Gated `.chp` projection on `:chp-enabled?` (`#?(:clj true :default false)`), retaining legacy `orders`/`order-detail` Hiccup projection on non-JVM targets.

## Verification Status
- `clojure -M:dev:test` passed: **22 tests, 337 assertions, 0 failures, 0 errors**.

## Review Questions
1. Reconcile each of the 10 Round 1 findings (`Resolved` / `Partially resolved` / `Unresolved`) with concrete file/line evidence.
2. Identify any new regressions, subtle edge cases, or remaining blockers introduced by the remediation.
3. State your commit verdict (`Approve for commit` or `Revise before commit`).
