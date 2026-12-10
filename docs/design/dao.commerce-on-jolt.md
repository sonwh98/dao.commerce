# Design Plan: Standalone `dao.commerce` on Jolt

**Status:** Draft (Plan Only — Not Yet Implemented)  
**Date:** 2026-12-10  
**Scope:** Compile and run `dao.commerce` as a single standalone Jolt native binary (`target/dao-commerce-jolt`) while preserving full JVM parity.

---

## 1. Architectural Target

Mirror the standalone Jolt packaging model already proven in `datomworld/src/jolt/dao/star/standalone_main.jolt` and `datomworld/bin/build-daostar-jolt`:

- **Single-owner event loop**: One `dao.stream.http.jolt` TCP listener (`http/listen!` + `http/step!`) driving `shop`, `admin`, `chp`, `effects`, and `store` on the same owner turn using `jolt.io-poller/clock-ms`—eliminating `org.httpkit.server`, `java.lang.Thread`, and `CountDownLatch` on the Jolt host.
- **Single-binary asset embedding**: Bundle `resources/public/*` (including prebuilt `js/dao-commerce-client.js`, `js/datastar.js`, CSS, and product images) and `resources/views/*.chp` via `:jolt/build {:embed ["resources"]}`, alongside native `jolt-crypto` / `jolt-file` resolution per `jolt-toolchain.edn`.
- **Zero JVM-only runtime dependencies on `:jolt`**: Remove `org.httpkit.server`, `stigmergy/ikota`, `clojure.data.json`, and `java.security` / `java.net.http` from the Jolt execution path while keeping the JVM path intact and green.

The core runtime layers (`dao.star`, `dao.space`, `dao.jing`, `dao.jing.file`, `dao.stream.flow`, `yin.vm`) already run on Jolt. The work below addresses the four remaining JVM-only boundaries in `dao.commerce`.

---

## 2. Phase 1 — Remove JVM-Only Library Dependencies from Shared `.cljc` Code

### 2.1 Replace `stigmergy/ikota` with a Portable Hiccup Serializer
- `src/cljc/dao/commerce/view.cljc` and `src/cljc/dao/commerce/catalog_view.cljc` only call `ikota/hiccup->html-str`.
- Introduce a pure-Clojure `dao.commerce.html/hiccup->html-str` (sharing the HTML escaping and attribute/void-element rules already implemented in `chp.cljc`) so both JVM and Jolt produce identical HTML with zero external Hiccup dependency.

### 2.2 Portable JSON Codec for `effects.cljc`
- `src/cljc/dao/commerce/effects.cljc` is the only source file importing `clojure.data.json` (used in `send-confirm!` and OAuth response parsing).
- Introduce a thin `dao.commerce.json` abstraction (`#?(:clj clojure.data.json :jolt ...)` backed by Jolt JSON support or a compact pure-`.cljc` JSON encoder/decoder).
- Verify `dao.star.signals/parse-json` has a `:jolt` override/arm in `datomworld` so incoming Datastar JSON signal payloads parse identically on Jolt.

### 2.3 Audit `#?(:clj ...)` Guards Across `src/cljc/dao/commerce/`
- **`chp.cljc`**:
  - Enable `:chp-enabled?` on `:jolt` (currently `#?(:clj true :default false)`).
  - Ensure `read-body-bounded` handles Jolt request body byte arrays / strings without `java.io.InputStream`.
  - Ensure `load-packaged-default` reads embedded `resources/views/*.chp` via `clojure.java.io/resource` + `slurp` on Jolt.
- **`store.cljc` / `indexer.cljc` / `flow.cljc`**:
  - Verify `:mem` and durable `:dht` (`dao.jing.file` + `dao.space.store.fs`) startup, stepping, and ordered shutdown on Jolt.

---

## 3. Phase 2 — Portable Cryptography & Auth on Jolt (`effects.cljc`)

### 3.1 Ed25519 Verification via `dao.host.sign`
- Replace `java.security.{KeyFactory, Signature}` and `X509EncodedKeySpec` in `verify-wallet-proof` with `dao.host.sign/verify`.
- `datomworld/src/jolt/dao/host/sign.jolt` already implements `dao.host.sign/verify` backed by `libjolt_crypto` (OpenSSL 3 EVP `jolt_crypto_ed25519_verify`) with the same signature and semantics as the JVM arm.

### 3.2 Algorand SHA-512/256 Checksum & Portable Base64
- `datomworld/native/jolt-crypto/jolt_crypto.c` currently exports BLAKE3, SHA-256, SHA-1, and Ed25519—not SHA-512/256.
- Two options for Algorand address checksum validation (`decode-algorand-address` / `encode-algorand-address`):
  - **Option A (Recommended — self-contained in `dao.commerce`)**: Implement a pure-Clojure SHA-512/256 (~90 lines using 64-bit longs / `dao.host.integer`) and portable RFC 4648 Base64 decoder inside `dao.commerce`. Keeps `dao.commerce` decoupled from `datomworld`'s C export policy and runs identically across CLJ, CLJS, CLJD, and Jolt.
  - **Option B (Native OpenSSL in `datomworld`)**: Export `jolt_crypto_sha512_256` from `native/jolt-crypto/jolt_crypto.c` and bump `JOLT_CRYPTO_LAYOUT`.

### 3.3 Configuration-Time 3-Arity `:wallet-verifier` Validation
- `supports-3-arity?` in `effects.cljc` currently uses JVM `.getDeclaredMethods` inside `#?(:clj ...)` and defaults to `true` on non-JVM hosts.
- Add a `:jolt` arity check so incompatible 2-arity custom `:wallet-verifier` functions fail closed at configuration time on Jolt as well as JVM.

### 3.4 Google / Facebook OAuth (`verify-oauth-token`)
- `verify-oauth-token` currently relies on `java.net.http.HttpClient` for outbound HTTPS requests to Google UserInfo and Facebook Graph API.
- Two-milestone rollout:
  - **Milestone 1 (Recommended first)**: Fail closed on Jolt with a clear error unless an `:oauth-verifier` is injected, shipping full cryptographic **Pera Wallet Ed25519 login** out of the box.
  - **Milestone 2 (Optional)**: Add an outbound HTTPS GET shim on Jolt (via `libcurl` FFI or a strictly allowlisted `curl` subprocess limited to `https://www.googleapis.com/oauth2/v3/userinfo` and `https://graph.facebook.com/me` with hard timeouts).

---

## 4. Phase 3 — Single-Port Jolt HTTP Edge & Static Asset Serving

`dao.stream.http.jolt/listen!` binds one `dao.stream.http` boundary per TCP socket (unlike `http-kit`'s Ring handler). To keep storefront (`/`), merchant admin (`/admin`), CHP admin (`/admin/chp/*`), and static assets (`/images/*`, `/css/*`, `/js/*`) on one port:

### 4.1 Unified Front Edge Boundary
- Create a Jolt edge entrypoint (`src/jolt/dao/commerce/jolt_main.jolt`, or a portable `dao.commerce.edge` namespace) with one front `dao.stream.http` boundary passed to `dao.stream.http.jolt/listen!`.
- On each owner turn, route incoming `:http/request` messages:
  - **Static assets** (`/images/*`, `/css/*`, `/js/*` and `/admin/{images,css,js}/*`): normalize path (refusing `..`, `\`, NUL), load bytes from embedded `io/resource` (`public/...`), and emit `:http/head` + `:http/chunk` + `:http/end` with `content-type` and `cache-control` headers.
  - **CHP endpoints** (`/admin/chp/status`, `/admin/chp/publish`): dispatch to the existing owner-turn `chp/handle-chp-request` (preserving `:fenced?` and `:max-body-bytes`).
  - **Merchant backend** (`/admin`, `/admin/*`): strip the `/admin` prefix and relay to/from the `admin` `dao.star` boundary, preserving SSE streaming and `http/peer-closed!` propagation.
  - **Storefront** (`/*`): relay to/from the `shop` `dao.star` boundary.
- **Write-buffer sizing**: `dao.stream.http.jolt` defaults `:max-write-bytes` to `262144` (256 KiB). Audit the size of `resources/public/js/dao-commerce-client.js` and `resources/public/images/*`; either raise `:max-write-bytes` appropriately or stream large static responses in bounded chunks as the connection drains.

### 4.2 Single-Owner Poll Loop & Ordered Shutdown
- Replace the JVM `main/start!` thread + `CountDownLatch` loop with a single-owner Jolt loop:
  ```clojure
  (while @running
    ((:step! site) (long (poller/clock-ms)))
    (http-jolt/step! server tick-ms))
  ```
- Wire environment / CLI parsing (`PORT`, `HOST`, `DAO_COMMERCE_*`) and ordered shutdown in `finally` (`((:stop! site))` -> `(http-jolt/stop! server)`).

### 4.3 Universal AST Pre-Embedding (Optional Optimization)
- Verify whether `program/make-shop-program` and `program/make-admin-program` (`await/go*`) compile cleanly at Jolt startup.
- If startup latency or runtime compiler footprint matters, follow `standalone_main.jolt/embed-ast!` to pre-compile and verify content-addressed `.fasl` AST artifacts at build time.

---

## 5. Phase 4 — Build Pipeline & Packaging (`bb build:jolt`)

1. **Client bundle prerequisite**: Build `resources/public/js/dao-commerce-client.js` via `clojure -M:cljs -m shadow.cljs.devtools.cli release client` before Jolt packaging so the latest browser bundle is embedded.
2. **Staging & `jolt build` script** (modeled on `datomworld/bin/build-daostar-jolt`):
   - Update `deps.edn` (`:jolt` alias) and `bb.edn` (`build:jolt`, `run:jolt`) to place `src/jolt` first on `:paths`, include `datomworld`'s `src/jolt` + `src/cljc` + `jolt-toolchain.edn` + `build/native`, and configure `:jolt/build {:embed ["resources"]}`.
   - Compile via `jolt build -m dao.commerce.jolt-main -o target/dao-commerce-jolt`.
3. **Native library resolution**:
   - `dao.host.hash` and `dao.host.sign` on Jolt currently resolve `libjolt_crypto.dylib`/`.so` relative to `user.dir` (`build/native/<os>-<arch>/jolt-crypto/lib/...`).
   - Confirm whether `jolt build` / `jolt-toolchain.edn` resolves the native wrapper relative to the executable or `user.dir`, and adjust resolution or packaging so `./target/dao-commerce-jolt` runs cleanly from any working directory.

---

## 6. Phase 5 — Verification Plan

1. **JVM & Browser Regression Gate**:
   - `clojure -M:dev:test` (all 27+ tests, 0 failures/errors).
   - `shadow-cljs release client` (0 warnings) and `shadow-cljs compile browser-test` + Node `target/browser-test.js` (0 failures/errors).
2. **Jolt Interpreted Verification (`bb run:jolt`)**:
   - Run `wallet_auth_test` (canonical Base32, Ed25519, session-bound challenges, cross-session & shop-to-admin rejection) and core `chp_test` assertions under Jolt.
   - Smoke-test `GET /`, `GET /js/dao-commerce-client.js`, `GET /s/<tok>` (SSE), `POST /k/<tok>` (basket + Pera wallet login + order submission), `GET /admin`, `GET /admin/chp/status`, and `POST /admin/chp/publish`.
3. **Standalone Binary Verification (`./target/dao-commerce-jolt`)**:
   - Launch the compiled binary from a clean temp directory outside the repo to verify zero external source/resource dependencies.
   - Verify both `:mem` and durable `:dht` (`--dir /tmp/...`) restart persistence (`HEAD` + `content.jing` intact across stop/restart).
   - Verify clean shutdown (`SIGINT`/`SIGTERM`) settles Flow and Jing storage without corruption.

---

## 7. Open Decisions Before Implementation

1. **Social OAuth on Jolt**: Ship Milestone 1 as Pera-Wallet-only (fail-closed OAuth) or include outbound HTTPS for Google/Facebook OAuth in the first pass?
2. **SHA-512/256**: Pure-Clojure implementation inside `dao.commerce` (Option A — zero `datomworld` C changes) or add an OpenSSL export in `datomworld/native/jolt-crypto` (Option B)?
