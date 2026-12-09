# Content-Addressed `.chp` Views in `dao.jing` & `dao.stream`

Status: **Revised Design (r3)** — reconciled with Lead System Architect r2 review (`collab/dao-jing/1796808741781-architect-review-chp-in-dao-jing-r2.gpt-6.2-astra.findings.md`) and `dao.commerce` `dao.stream.flow` v1 (`src/cljc/dao/commerce/flow.cljc`, `view_algebra.cljc`, `streams.cljc`, `store.cljc`, `main.cljc`).

## 1. Motivation & Core Principle

Today, `dao.commerce` compiles Hiccup views (`src/cljc/dao/commerce/view.cljc`) into JVM bytecode at startup, so Hiccup edits require restarting the server or reloading namespaces in a REPL.

This design decouples **view authoring** from **view execution** while preserving `datom.world`'s axioms:

1. **Disk is an authoring surface only.** Humans and AI agents edit `.chp` files under a single canonical authoring root: `resources/views/*.chp`.
2. **`dao.jing` + `dao.stream` are the sole runtime source of truth.** The running server never reads `.chp` files from disk during `shop-begin` or `shop-project`. It only renders pre-verified, pre-compiled templates activated by the owner from `dao.jing` segments and `:commerce/views` bindings.
3. **Serialized owner publication & explicit activation.** Every `.chp` revision is published through one concrete authenticated owner endpoint (`POST /admin/chp/publish`), linearized per view, materialized in `dao.jing` before binding, acknowledged only when a verified manifest covers the binding transaction, and activated into an immutable prepared render environment only when the verified manifest and projected snapshot agree.

---

## 2. Architecture, Concrete Wiring & Linearization

```text
  [Human / AI Agent]
         │ edits
         ▼
  resources/views/orders.chp   (canonical authoring root on disk)
         │
         │  bb chp:sync (thin host adapter)
         │  1. GET  /admin/chp/status  -> {:views {"orders" {:rev-t 41 :address ...}}}
         │  2. POST /admin/chp/publish (authenticated, with :request-id + :expected-rev)
         ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  HTTP Edge -> Owner-Stepped Publication Queue (caller-stepped boundary) │
  │                                                                         │
  │  Owner Turn (serialized per view — at most 1 pending pub per view):     │
  │  1. Verify publisher credentials (owner-verified admin identity)        │
  │  2. Check :request-id receipt in dao.space -> replay original receipt   │
  │  3. Check :expected-rev against current active :view/rev-t (CAS on t)   │
  │     -> :stale-parent if mismatch; :busy if view has pending pub         │
  │  4. Pure hash comparison via dao.jing/segment-key against active addr   │
  │     -> :unchanged if identical (no write, no tx)                        │
  │  5. Parse, compile, ABI-check (actions + context schema), & validate    │
  │  6. Effectful write: dao.jing/materialize! content blob -> addr         │
  │  7. Append atomic :view/* + :view.pub/* tx via fenced :commerce/views   │
  │     writer at owner-allocated tx-t; record pending-pub for view         │
  │  8. Step Flow:                                                          │
  │       :commerce/views ─► :commerce/tx-router ─► :commerce/tx-log        │
  │         ├─► :commerce/space-indexer ─► :commerce/jing-materializer      │
  │         │     (verified manifest covers tx-t -> ack :committed)         │
  │         └─► :commerce/view-bindings ─► :commerce/view-fragments         │
  │               ─► :commerce/view-compose (⊕) ─► :commerce/view-state     │
  │  9. Explicit Activation Step (on owner turn):                           │
  │       when verified manifest >= tx-t AND projected (:views snap)        │
  │       matches {:address addr :rev-t tx-t}, verify/compile into owner's  │
  │       bounded [execution-abi addr] cache -> swap immutable render-env   │
  │       -> complete correlated HTTP reply and clear pending-pub           │
  │                                                                         │
  │  shop-begin / shop-project (PURE: zero disk I/O, zero compilation)      │
  │       pre-filtered context + prepared render-env ─► allowlist ─► ikota  │
  └─────────────────────────────────────────────────────────────────────────┘
```

### 2.1 Publication Linearization & Durability Semantics

Because `:commerce/jing-materializer` and `:commerce/view-compose` consume `:commerce/tx-log` independently, the owner enforces strict per-view linearization:

- **Pending publication table**: The owner tracks `{view-name {:eid ... :expected-rev ... :request-id ... :new-addr ... :tx-t ...}}`. While a view has an unsettled pending publication, competing commands for that same view are queued (or rejected with `:busy`) until settlement.
- **Verification vs. durability**:
  - In **`:mem` mode**, settlement means `dao.space.index/verify-candidate` has verified the manifest containing `tx-t` in `dao.jing.mem` (**verified in-memory commit**, not restart-durable).
  - In **`:dht` mode**, settlement means `verify-candidate` has verified the manifest containing `tx-t` in `dao.jing.file` / `dao.space.dht` and promoted `HEAD` on disk (**durable commit**).
- **Synchronized activation**: Even if `:commerce/view-compose` projects `{:address B :rev-t t2}` before `:commerce/jing-materializer` verifies `t2`, the owner does **not** activate `B` into `render-env` until a verified manifest covering `t2` has been drained from `:commerce/manifests`.
- **Shutdown with pending replies**: During `stop!` / `close-flow!`, the owner fences `:commerce/views`, completes any unsettled HTTP publication replies with `503 Service Unavailable` (`{:status :failed :reason :shutting-down}`), and settles all 5 ingress streams cleanly.

---

## 3. Data Model, Idempotency & Query Contracts

### 3.1 Immutable Content Blobs in `dao.jing`

Content identity is strictly separated from revision lineage (**no `:chp/parent` inside the blob**):

```edn
{:chp/version    1
 :chp/media-type "application/vnd.dao.chp+edn"
 :chp/source     "[...]"}
```

- Pure equality check: compute candidate address with `dao.jing/segment-key` (pure, zero I/O) and compare against the active `:view/address`.
- Effectful persistence: only on change, write via `dao.jing/materialize!` on the owner's turn and assert the returned `:segment/blake3-...` address.
- Returning to identical source + media-type under the same version always reproduces the exact same `:segment/blake3-...` address across restarts and rollbacks.

### 3.2 Binding Entities & Immutable Publication Occurrence Entities

To keep cardinality exact, avoid stale un-retracted metadata, support idempotent `:request-id` retries across restarts, and preserve root publications cleanly in ancestry queries, each publication updates two entity roles in **one atomic transaction** at owner-allocated `t`:

1. **Mutable active binding entity (`view-eid`)** — cardinality-one current pointer:
   - `:view/name` (`:db.unique/identity`, string, e.g. `"orders"`)
   - `:view/address` (`:segment/blake3-...`)
   - `:view/rev-t` (integer `t` of the active publication occurrence)
   - On replacement, both prior `:view/address` and prior `:view/rev-t` are retracted with `(:db/retract datom/reserved)` and their new values asserted with `datom/default-op`. On deletion, `:view/address` and `:view/rev-t` are retracted without replacement.

2. **Immutable publication occurrence entity (`pub-eid`)** — append-only, never retracted:
   - `:view.pub/request-id` (`:db.unique/identity`, string — idempotent retry receipt key)
   - `:view.pub/view-name` (string)
   - `:view.pub/op` (`:publish` or `:delete`)
   - `:view.pub/address` (`:segment/blake3-...`, or `:view/none` on `:delete`)
   - `:view.pub/rev-t` (integer `t` of this publication)
   - `:view.pub/parent-rev` (integer: `0` for root publication, else previous `:view/rev-t`)
   - `:view.pub/parent-addr` (`:view/none` for root publication, else previous `:view/address`)
   - `:view.pub/updated-ms` (integer timestamp)

Example atomic replacement transaction (`retract-op = (:db/retract datom/reserved)`, `assert-op = datom/default-op`):

```edn
{:dao.space/transaction
 {:t 42
  :datoms [[201 :view/address        :segment/blake3-old 42 retract-op]
           [201 :view/rev-t          41                  42 retract-op]
           [201 :view/address        :segment/blake3-new 42 assert-op]
           [201 :view/rev-t          42                  42 assert-op]
           [502 :view.pub/request-id "req-8f2a..."       42 assert-op]
           [502 :view.pub/view-name  "orders"            42 assert-op]
           [502 :view.pub/op         :publish            42 assert-op]
           [502 :view.pub/address    :segment/blake3-new 42 assert-op]
           [502 :view.pub/rev-t      42                  42 assert-op]
           [502 :view.pub/parent-rev 41                  42 assert-op]
           [502 :view.pub/parent-addr :segment/blake3-old 42 assert-op]
           [502 :view.pub/updated-ms 1796800000000       42 assert-op]]}}
```

### 3.3 Retry & Rollback Semantics (Solving Lost Replies & ABA)

- **Lost reply retry**: If `A(rev=1) → B(rev=2)` commits with `:request-id "r1"` and the HTTP reply is lost, retrying `"r1"` hits `[?p :view.pub/request-id "r1"]` in `dao.space` (even after a restart!) and returns the original `:committed` receipt `{:address B :rev-t 2}` without writing a new transaction.
- **ABA rollback protection**: If `A(rev=1) → B(rev=2) → A(rev=3)` occurs, a delayed stale command with `:expected-rev 1` (and a different `:request-id`) sees `current-rev = 3 != 1` and fails cleanly with `:stale-parent`—it cannot republish `B`.
- **Genuine new publication of earlier bytes**: A fresh command with a new `:request-id` and `:expected-rev 3` proposing the bytes of `B` succeeds as `rev=4`, reusing the existing `:segment/blake3-B` blob in `dao.jing`.

### 3.4 Distinct Query Contracts

All three queries operate cleanly over `dao.space.query/current` because publication occurrences are immutable entities:

1. **Current active binding**:
   ```edn
   [:find ?addr ?rev
    :in $ ?name
    :where [?e :view/name ?name]
           [?e :view/address ?addr]
           [?e :view/rev-t ?rev]]
   ```
2. **Publication history** (explicitly sorted in host code by `?rev` ascending):
   ```edn
   [:find ?rev ?op ?addr ?ts ?req
    :in $ ?name
    :where [?p :view.pub/view-name ?name]
           [?p :view.pub/rev-t ?rev]
           [?p :view.pub/op ?op]
           [?p :view.pub/address ?addr]
           [?p :view.pub/updated-ms ?ts]
           [?p :view.pub/request-id ?req]]
   ```
3. **Revision ancestry** (includes root publications where `?parent-rev = 0` and `?parent-addr = :view/none`, sorted by `?rev`):
   ```edn
   [:find ?rev ?addr ?parent-rev ?parent-addr
    :in $ ?name
    :where [?p :view.pub/view-name ?name]
           [?p :view.pub/rev-t ?rev]
           [?p :view.pub/address ?addr]
           [?p :view.pub/parent-rev ?parent-rev]
           [?p :view.pub/parent-addr ?parent-addr]]
   ```

Historical rendering requires retaining all referenced `.chp` blobs in `dao.jing` (no GC of historical segments).

---

## 4. `dao.stream.flow`, Algebraic Merge & Migration

### 4.1 Fifth Ingress Stream & Algebraic Folding

Extend `commerce-topology` (both `src/cljc/dao/commerce/flow.cljc` and `docs/design/dao.commerce.md`) with `:commerce/views` (`:dao.stream/memory-log`, `:dao.stream.flow/boundary :ingress`), its Flow-minted fenceable `:boundary` writer, `:boundary-writers` settlement log, read-only inspection adapter, and `:commerce/view-bindings` peer interpreter (`:commerce/tx-log -> :commerce/view-bindings -> :commerce/view-fragments`).

In `src/cljc/dao/commerce/view_algebra.cljc`:
- Fold `:view/name`, `:view/address`, `:view/rev-t` via `datoms->lww-entries` keyed by `[eid field]`.
- In `project-view-state`, `materialize-entities` applies an explicit **completeness filter**: emit a view entry in `(:views snap)` **only** when the entity has **both** a non-retracted `:name` and a non-retracted `:address` (a deleted view whose `:view/address` was retracted never leaks a name-only entry).

### 4.2 Packaged Manifest & Idempotent Legacy Migration

Do **not** glob the filesystem at runtime for defaults. Instead, ship an explicit static manifest (`dao.commerce.chp/pilot-defaults-manifest`):

```clojure
(def pilot-defaults-manifest
  {:version 1
   :views [{:name "orders"       :resource "views/orders.chp"}
           {:name "order-detail" :resource "views/order-detail.chp"}]})
```

On startup (`store/create-store`):
1. Route `"view"` and `"view.pub"` explicitly to `:views` in `streams/datom->stream-key` (never falling through to `:catalog`).
2. Restore all recovered datoms and clocks first (`restore-domain-streams!`), or run `seed-domain-streams!` on an empty store.
3. Run idempotent migration `v1` by inspecting **publication history** (`:view.pub/view-name`), not just current bindings:
   - If a manifest view has **never** appeared in `:view.pub/view-name` history -> materialize its bundled blob into `dao.jing` and stage its initial binding + `:view.pub/*` occurrence.
   - If it has appeared and has a live binding -> leave customized binding untouched.
   - If it has appeared and was explicitly deleted (`:view.pub/op :delete`) -> leave deleted (never resurrect).
4. Verify all required blobs exist in `dao.jing`, then append all missing default bindings plus `[:schema/views-migration-version 1]` in **one atomic transaction** using fresh owner-allocated `t` and `eid` (never resetting the clock).

---

## 5. Execution Engine, Security & Deterministic Failure Isolation

### 5.1 Phase 1 Execution Engine: Bounded Data/EDN Template Interpreter (No JVM `eval`)

To guarantee sandboxing, step budgets, and deterministic recovery regardless of where a blob came from, **Phase 1 stored `.chp` templates do not use JVM `eval`**. Instead, `.chp` files are pure EDN template expressions evaluated by a small, bounded, cross-platform interpreter (`dao.commerce.chp/eval-template`) supporting:

- Literal Hiccup vectors (`[:div {:class "panel"} ...]`), strings, numbers, keywords, booleans.
- Control & binding forms: `[:chp/if test then else]`, `[:chp/when test body...]`, `[:chp/for [item coll] body]`, `[:chp/let [k expr ...] body]`, `[:chp/get path...]`, `[:chp/call :helper-id arg...]`.
- Typed host action directive: `[:chp/action {:act :order :arg expr :class "..."} label-hiccup]` and `[:chp/route {:to :orders :class "..."} label-hiccup]`.
- Strict budgets enforced on every invocation: `max-source-bytes` (64 KB), `max-ast-nodes` (4,096), `max-eval-steps` (10,000), and `max-output-bytes` (256 KB).

### 5.2 Confidentiality, Action/Route Authority & Output Validation (Phase 1)

1. **Owner-verified principal**: Derive user role and customer keys strictly from owner-verified credentials (verified Google/Facebook OAuth session or verified Pera wallet), never trusting unverified request fields.
2. **Pre-filtered per-view context**:
   - `"orders"` receives only `{:logged-in? bool :identity-label str :orders [...]}` where `:orders` is pre-filtered via `(orders-for-user snap wallet auth)` and contains only customer-safe fields. It **never** receives raw `snap`, other users' orders, `:config`, or `:token`.
   - `"order-detail"` receives only `{:logged-in? bool :order {... or nil}}` for that authenticated user's selected order.
3. **No raw tokens or arbitrary external URLs**:
   - `.chp` templates never see the session `:token` and cannot emit raw `data-on:click` JS strings. The host lowers `[:chp/action {:act ... :arg ...}]` into Datastar attributes using the session's active token only after verifying `:act` is in the installed program's allowlisted action vocabulary.
   - Phase 1 output validation enforces a strict allowlist of HTML tags, attributes, and local-only relative asset paths (`/images/...`). External `http://` / `https://` / `javascript:` URLs, `<script>`, `<iframe>`, and inline `on*` event handlers are rejected at both publication and render time—preventing outbound exfiltration of customer data.

### 5.3 Prepared Render Environment, Execution ABI & Deterministic Errors

- **Owner-scoped bounded cache**: Each `assemble-site` instance owns its own bounded LRU cache keyed by `[execution-abi segment-address]`, where:
  ```clojure
  {:engine-version       1
   :helper-table-version 1
   :renderer-version     1
   :action-schema-version 1
   :program-actions      #{:nav :order :login-modal}
   :view-schemas         {"orders" 1 "order-detail" 1}}
  ```
- **ABI & program compatibility**: At both publication and startup recovery, every template's emitted `:chp/action` keys and referenced top-level context keys are validated against `execution-abi` (tied to the installed `shop-program` / `admin-program`). Incompatible templates are rejected at publish and mapped to the deterministic error projection on recovery.
- **Deterministic failure isolation (no `:last-good` drift)**: If any stage fails—segment missing/corrupt, compile/ABI failure, invocation error/budget exhaustion, or output-allowlist violation—the owner emits a diagnostic event on a diagnostics stream and renders **one fixed, pure error projection** for that view (`view-error-hiccup view-name`). A warm owner and a freshly restarted owner with the same `(data-manifest, view-manifest, session-model, authorized-context, token, execution-abi, effective-revision)` always render **identical HTML**.
- **Idle SSE visibility**: Newly activated revisions take effect on the **next ordinary projection** (next user interaction or new `begin`), never consuming an input token or stepping a parked `shop-program` / `admin-program` continuation.

---

## 6. Phased Implementation Plan & Release Gates

### Phase 1 — Single-Owner `.chp` Pipeline & Pilot Views (`orders`, `order-detail`)
1. **Schema, Flow & Algebra**: Add `:view/*` and `:view.pub/*` schema + `"view"`/`"view.pub"` recovery routing in `streams.cljc`; add `:commerce/views` (5th `:boundary :ingress` stream) and `:commerce/view-bindings` in `flow.cljc` and `docs/design/dao.commerce.md`; add `[eid field]` folding and completeness filtering (`name` + live `address`) in `view_algebra.cljc`.
2. **Interpreter, Cache & Owner Publication (`src/cljc/dao/commerce/chp.cljc`)**:
   - Implement the bounded pure EDN `.chp` interpreter, `:chp/action` lowering, output allowlist validator, `[execution-abi addr]` LRU cache, per-view pending-pub linearizer, `:request-id` receipt check, `:expected-rev` CAS, and deterministic `view-error-hiccup`.
   - Wire `GET /admin/chp/status` and `POST /admin/chp/publish` through the caller-stepped HTTP boundary and add `bb chp:sync`.
   - Implement static `pilot-defaults-manifest` + idempotent history-aware migration `v1` in `store/create-store`.
3. **Pilot Views**: Move customer `orders` and `order-detail` into `resources/views/orders.chp` and `resources/views/order-detail.chp`.
4. **Phase 1 Verification Matrix (`test/dao/commerce/main_test.clj`)**:
   - **Linearization**: Stalled index candidate while view branch and a second publisher advance -> view does not activate before verified manifest covers `tx-t`, and competing publisher is serialized.
   - **Retry & ABA**: Lost reply with same `:request-id` (including across restart) returns original receipt; `A(1)→B(2)→A(3)` rejects stale delayed `expected-rev=1`; genuine new request for `B` succeeds as `rev=4`; unchanged sync after restart/rollback returns `:unchanged`.
   - **Determinism & failure**: Warm, LRU-evicted, and restarted owners render identical HTML for the same `(token, authorized-context, ABI, effective-revision)`; compile, invocation, budget, and output-allowlist failures all render the fixed deterministic error projection.
   - **Security**: Unauthorized publisher rejected; `"orders"` template cannot see another customer's orders; outbound `https://` / `javascript:` URLs, raw `on*` handlers, and undeclared actions are rejected.
   - **Migration & packaging**: Empty, legacy (products/orders without views), partial/interrupted, intentionally deleted, already-migrated, and packaged clean-checkout startup tests.
   - **Algebra, queries & lifecycle**: Update-before-name arrival, same-tx replacement, true deletion (no name-only leak), publish A→publish B→rollback A→restart across current/history/ancestry queries, idle SSE action token preservation, and shutdown with pending HTTP reply returning `503`.

### Phase 2 — Queryable `yin.vm` Datom Lowering, Remaining Views & 4-Host Parity Gate
1. Lower `.chp` templates into `yin.vm` datoms stored in `dao.jing` so static allowlist verification and schema-to-UI impact analysis run directly as `dao.space.query` Datalog rules.
2. Migrate remaining storefront and admin views to `resources/views/*.chp`, add `bb chp:watch` (enqueuing commands to the running owner), and optionally add explicit `release-activated` reprojection for idle SSE tabs.
3. **4-Host Release Gate**: Run identical canonical-address, compile, budget-exhaustion, escaping, and HTML output fixtures on **CLJ, CLJS, CLJD, and Jolt**.

### Phase 3 — Atomic UI Releases & Multi-Peer DHT Adoption
1. **Atomic UI Releases**: Co-version `shop-program` / `admin-program` `yin.vm` datom graphs with `.chp` views under a single `:ui/release` manifest, pinned per session lineage (or with explicit continuation migration).
2. **Multi-Peer DHT Adoption**: Implement trusted remote-head selection, dependency discovery (walking all referenced `:view/address` and program segments), verified local availability in `dao.jing`, and a caller-stepped adoption event that keeps the prior release active while any dependency is missing. Test two live owners with delayed blobs, repeated announcements, conflicting heads, and restart.
