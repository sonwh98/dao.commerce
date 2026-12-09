# Content-Addressed `.chp` Views in `dao.jing` & `dao.stream`

Status: **Revised Design (r4)** — reconciled with Lead System Architect r3 review (`collab/dao-jing/1796811809292-architect-review-chp-in-dao-jing-r3.gpt-6.2-astra.findings.md`) and `dao.commerce` `dao.stream.flow` v1 (`src/cljc/dao/commerce/flow.cljc`, `view_algebra.cljc`, `streams.cljc`, `store.cljc`, `main.cljc`).

## 1. Motivation & Core Principle

Today, `dao.commerce` compiles Hiccup views (`src/cljc/dao/commerce/view.cljc`) into JVM bytecode at startup, so Hiccup edits require restarting the server or reloading namespaces in a REPL.

This design decouples **view authoring** from **view execution** while preserving `datom.world`'s axioms:

1. **Disk is an authoring surface only.** Humans and AI agents edit `.chp` files under a single canonical authoring root: `resources/views/*.chp`.
2. **`dao.jing` + `dao.stream` are the sole runtime source of truth.** The running server never reads `.chp` files from disk during `shop-begin` or `shop-project`. It only renders pre-verified, pre-compiled templates activated by the owner from `dao.jing` segments and `:commerce/views` bindings.
3. **Serialized owner publication & exact-membership activation.** Every `.chp` publication or deletion flows through one authenticated owner endpoint (`POST /admin/chp/publish`), is linearized per view with owner-wide `:request-id` reservation, materializes content blobs in `dao.jing` before binding, acknowledges only upon verifying exact occurrence membership in a verified manifest, and activates into an immutable prepared render environment only when the verified manifest and projected snapshot agree.

---

## 2. Architecture, Concrete Wiring & Linearization

```text
  [Human / AI Agent]
         │ edits
         ▼
  resources/views/orders.chp   (canonical authoring root on disk)
         │
         │  bb chp:sync (thin host adapter)
         │  1. GET  /admin/chp/status  -> {:views {"orders" {:rev-t 41 :active? true :address ...}}}
         │  2. POST /admin/chp/publish (authenticated, with :request-id + :expected-rev)
         ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  HTTP Edge -> Owner-Stepped Publication Queue (caller-stepped boundary) │
  │                                                                         │
  │  Owner Turn (owner-wide :request-id lock + per-view pending lock):      │
  │  1. Verify publisher credentials (owner-verified admin principal)       │
  │  2. Check :request-id in pending-requests & dao.space receipts:         │
  │       same (principal, fingerprint) -> replay receipt / await pending   │
  │       different (principal, fingerprint) -> :conflict                   │
  │  3. Check :expected-rev against current :view/rev-t (including          │
  │     tombstone rev-t on deleted views) -> :stale-parent if mismatch;     │
  │     :busy if view already has a pending publication                     │
  │  4. Pure hash comparison via dao.jing/segment-key against active addr   │
  │     -> :unchanged if identical (no write, no tx)                        │
  │  5. Depth-bounded parse, compile, ABI-check (actions + view schema),    │
  │     & static template validation                                        │
  │  6. Reserve :request-id owner-wide; effectful dao.jing/materialize!     │
  │     content blob -> addr (for :publish)                                 │
  │  7. Append atomic :view/* + :view.pub/* tx via fenced :commerce/views   │
  │     writer at owner-allocated tx-t; record pending-pub for view         │
  │  8. Step Flow:                                                          │
  │       :commerce/views ─► :commerce/tx-router ─► :commerce/tx-log        │
  │         ├─► :commerce/space-indexer ─► :commerce/jing-materializer      │
  │         │     (verify exact occurrence membership in verified manifest) │
  │         └─► :commerce/view-bindings ─► :commerce/view-fragments         │
  │               ─► :commerce/view-compose (⊕) ─► :commerce/view-state     │
  │  9. Explicit Activation Step (on owner turn):                           │
  │       when verified manifest contains the exact pending :view.pub/*     │
  │       occurrence AND projected snapshot matches (:publish -> active     │
  │       {addr, tx-t}; :delete -> absent from :views with tombstone tx-t), │
  │       prepare into bounded [execution-abi addr] cache -> swap immutable │
  │       render-env -> complete correlated HTTP reply & release locks      │
  │                                                                         │
  │  shop-begin / shop-project (PURE: zero I/O, zero side effects)          │
  │       pre-filtered context + prepared render-env -> {:hiccup :diags}    │
  └─────────────────────────────────────────────────────────────────────────┘
```

### 2.1 Exact Commit Evidence & Linearization

Because `:commerce/tx-router` round-robins across 5 ingress streams and `:commerce/jing-materializer` advances independently of `:commerce/view-compose`, a higher-`t` transaction from another stream (e.g. `:orders`) can land in a verified manifest before a pending `:views` transaction at `tx-t`.

- **Exact membership check (never `:max-t >= tx-t` alone)**: `:max-t` on `:commerce/manifests` is used only as a trigger to inspect the newly verified manifest. Settlement requires querying the **specific verified manifest** (`dao.space.query/published-db`) and confirming exact membership of the pending occurrence:
  `(:view.pub/request-id, :view.pub/view-name, :view.pub/rev-t, :view.pub/op, :view.pub/address)`.
- **Owner-wide request reservation + per-view serialization**:
  - `:pending-requests` (`{request-id {:view-name ... :principal ... :fingerprint ... :tx-t ...}}`) is reserved owner-wide *before* append.
  - `:pending-views` (`{view-name {:eid ... :expected-rev ... :request-id ... :op ... :new-addr ... :tx-t ...}}`) permits at most one unsettled publication per view.
- **Verification vs. durability**:
  - **`:mem` mode**: `verify-candidate` passes in `dao.jing.mem` (**verified in-memory commit**, not restart-durable).
  - **`:dht` mode**: `verify-candidate` passes in `dao.jing.file` / `dao.space.dht` and `HEAD` advances on disk (**durable commit**).
- **Synchronized activation**:
  - For `:publish`: activate into `render-env` only when the verified manifest contains the exact `:publish` occurrence **and** `(:views snap)` matches `{:address new-addr :rev-t tx-t}`.
  - For `:delete`: deactivate from `render-env` and settle only when the verified manifest contains the exact `:delete` occurrence **and** `view-name` is absent from `(:views snap)` with tombstone `(:view-revs snap)` at `tx-t`.

### 2.2 Ordered Shutdown & Indeterminate Replies

During `stop!` / `close-flow!`:
1. **Fence new commands first**: Immediately reject newly arriving `POST /admin/chp/publish` requests with `503` (`{:status :failed :reason :shutting-down}`).
2. **Drain confirmed vs. unsettled replies before closing storage**:
   - If an accepted pending command's occurrence is already confirmed in verified `HEAD`, complete its HTTP reply with `200` (`{:status :committed ...}`) using the confirmed receipt.
   - If an accepted command was appended but its settlement cannot be established before shutdown completes, complete its HTTP reply with `503` (`{:status :indeterminate :request-id ... :retryable? true}`) — **never** falsely `:failed` — so the client can safely retry with the same `:request-id` after restart.
3. **Close order**: Complete/flush HTTP publication replies before stopping HTTP servers and closing `dao.jing` / `dao.space.dht` storage.

---

## 3. Data Model, Tombstones, Idempotency & Query Contracts

### 3.1 Immutable Content Blobs in `dao.jing`

Content identity is strictly separated from revision lineage (**no `:chp/parent` inside the blob**):

```edn
{:chp/version    1
 :chp/media-type "application/vnd.dao.chp+edn"
 :chp/source     "[...]"}
```

- Pure equality check: compute candidate address with `dao.jing/segment-key` (pure, zero I/O) and compare against active `:view/address`.
- Effectful persistence: only on change, write via `dao.jing/materialize!` on the owner's turn and assert the returned `:segment/blake3-...` address.

### 3.2 Binding Entities (with Deletion Tombstone) & Immutable Occurrence Entities

Each publication or deletion updates two entity roles in **one atomic transaction** at owner-allocated `t`:

1. **Mutable binding entity (`view-eid`)**:
   - `:view/name` (`:db.unique/identity`, string, e.g. `"orders"`)
   - `:view/address` (`:segment/blake3-...` — present when active, **retracted on delete**)
   - `:view/rev-t` (integer `t` — **retained and advanced on delete** as a tombstone revision!)
   - On `:publish` replacement: retract old `:view/address` and old `:view/rev-t` with `(:db/retract datom/reserved)`; assert new `:view/address` and new `:view/rev-t` with `datom/default-op`.
   - On `:delete`: retract `:view/address` and old `:view/rev-t`; assert new `:view/rev-t` = `tx-t` (tombstone).
   - On `:publish` recreation after delete: `:expected-rev` must match the tombstone `:view/rev-t`; retract tombstone `:view/rev-t` and assert new `:view/address` + new `:view/rev-t` = `tx-t`.

2. **Immutable publication occurrence entity (`pub-eid`)** — append-only, never retracted:
   - `:view.pub/request-id` (`:db.unique/identity`, string)
   - `:view.pub/principal` (string — owner-verified publisher identity)
   - `:view.pub/fingerprint` (`:segment/blake3-...` — canonical hash of `[op view-name media-type source expected-rev]`)
   - `:view.pub/view-name` (string)
   - `:view.pub/op` (`:publish` or `:delete`)
   - `:view.pub/address` (`:segment/blake3-...`, or `:view/none` on `:delete`)
   - `:view.pub/rev-t` (integer `t` of this publication)
   - `:view.pub/parent-rev` (integer: `0` for initial creation, else previous `:view/rev-t` including tombstone `rev-t` on recreate)
   - `:view.pub/parent-addr` (`:view/none` for initial creation or recreate-after-delete, else previous `:view/address`)
   - `:view.pub/updated-ms` (integer timestamp)

### 3.3 Retry, Cross-View Conflict & ABA Safety

- **Idempotent retry (including across restart)**: Retrying `:request-id "r1"` with the same `(principal, fingerprint)` hits `[?p :view.pub/request-id "r1"]` and returns the original `:committed` receipt.
- **Mismatched reuse**: Reusing `:request-id "r1"` with a different principal, different view name, or different payload fingerprint (whether pending or already committed) returns `409 Conflict` (`{:status :conflict :reason :request-id-mismatch}`).
- **ABA & delete→recreate protection**: Because CAS checks `:expected-rev` against `:view/rev-t` (which advances monotonically across publish, rollback, and delete tombstones), neither `A(1)→B(2)→A(3)` nor `create(1)→delete(2)` can be replayed by a delayed command carrying `expected-rev=0` or `expected-rev=1`. `GET /admin/chp/status` exposes both active bindings and tombstone revisions (`{:rev-t 2 :active? false :address nil}`) so authorized recreation supplies `:expected-rev 2`.

### 3.4 Distinct Query Contracts

All three queries operate over `dao.space.query/current` (with host sorting by `?rev` ascending):

1. **Current active binding**:
   ```edn
   [:find ?addr ?rev
    :in $ ?name
    :where [?e :view/name ?name]
           [?e :view/address ?addr]
           [?e :view/rev-t ?rev]]
   ```
2. **Current revision (active or deleted tombstone)**:
   ```edn
   [:find ?rev
    :in $ ?name
    :where [?e :view/name ?name]
           [?e :view/rev-t ?rev]]
   ```
3. **Publication history & ancestry** (includes root publications where `?parent-rev = 0` and `?parent-addr = :view/none`, sorted by `?rev` ascending):
   ```edn
   [:find ?rev ?op ?addr ?parent-rev ?parent-addr ?ts ?req
    :in $ ?name
    :where [?p :view.pub/view-name ?name]
           [?p :view.pub/rev-t ?rev]
           [?p :view.pub/op ?op]
           [?p :view.pub/address ?addr]
           [?p :view.pub/parent-rev ?parent-rev]
           [?p :view.pub/parent-addr ?parent-addr]
           [?p :view.pub/updated-ms ?ts]
           [?p :view.pub/request-id ?req]]
   ```

Historical rendering requires retaining all referenced `.chp` blobs in `dao.jing` (no GC of historical segments).

---

## 4. `dao.stream.flow`, Algebraic Merge & Migration

### 4.1 Fifth Ingress Stream & Algebraic Folding

Extend `commerce-topology` (`src/cljc/dao/commerce/flow.cljc` and `docs/design/dao.commerce.md`) with `:commerce/views` (`:dao.stream/memory-log`, `:dao.stream.flow/boundary :ingress`), its Flow-minted fenceable `:boundary` writer, `:boundary-writers` settlement log, read-only inspection adapter, and `:commerce/view-bindings` peer interpreter (`:commerce/tx-log -> :commerce/view-bindings -> :commerce/view-fragments`).

In `src/cljc/dao/commerce/view_algebra.cljc`:
- Fold `:view/name`, `:view/address`, `:view/rev-t` via `datoms->lww-entries` keyed by `[eid field]`.
- In `project-view-state`:
  - `(:views snap)` applies a strict **completeness filter**: emit `view-name -> {:eid :name :address :rev-t}` **only** when the entity has both a live `:name` and a live `:address`.
  - `(:view-revs snap)` maps `view-name -> {:eid :rev-t :active? (some? (:address ent)) :address (:address ent)}` for all entities with a live `:name` and `:rev-t`, allowing owner settlement and `GET /admin/chp/status` to observe delete tombstones without leaking deleted views into `(:views snap)`.

### 4.2 Packaged Manifest & Verified-Basis Legacy Migration

Ship an explicit static manifest (`dao.commerce.chp/pilot-defaults-manifest`):

```clojure
(def pilot-defaults-manifest
  {:version 1
   :views [{:name "orders"       :resource "views/orders.chp"}
           {:name "order-detail" :resource "views/order-detail.chp"}]})
```

On startup (`store/create-store`):
1. **Unified stream routing**: In `streams/datom->stream-key`, route `"view"`, `"view.pub"`, and `"view.migration"` explicitly to `:views` so a migration transaction is never split across `:views` and `:catalog` during recovery.
2. **Verified DB basis before migration**: Restore recovered datoms (`restore-domain-streams!`) and step Flow until recovery reaches verified visibility (or query the recovered verified `dao.space` database directly) *before* checking migration state.
3. **Idempotent migration check**: Check `[?m :view.migration/id "pilot-v1"] [?m :view.migration/version 1]`.
   - If already present: skip migration completely (zero new transactions on subsequent restarts).
   - If absent: inspect `:view.pub/view-name` history. Stage default blobs + initial bindings + `:view.pub/*` occurrences **only** for manifest views that have never appeared in history (preserving existing customizations and intentional deletions).
   - Verify every required blob exists in `dao.jing`, then append all missing defaults + `[mig-eid :view.migration/id "pilot-v1" t 0]` + `[mig-eid :view.migration/version 1 t 0]` in **one atomic transaction** using fresh owner-allocated `t` and `eid`.

---

## 5. Execution Engine, Security & Deterministic Failure Isolation

### 5.1 Bounded Data/EDN Template Interpreter (Incremental Limits)

Phase 1 stored `.chp` templates **never** use JVM `eval`. They are pure EDN templates evaluated by a bounded, cross-platform interpreter (`dao.commerce.chp/eval-template`) supporting:

- Literal Hiccup vectors, strings, numbers, keywords, booleans.
- Control & binding forms: `[:chp/if test then else]`, `[:chp/when test body...]`, `[:chp/for [item coll] body]`, `[:chp/let [k expr ...] body]`, `[:chp/get path...]`, `[:chp/call :helper-id arg...]`.
- Per-view typed action & route directives (`[:chp/action ...]` and `[:chp/route ...]`).

**Incremental bounds** (enforced as work proceeds, aborting immediately before unbounded allocation):
- `max-source-bytes` (64 KB) checked before reading.
- `max-nesting-depth` (32) enforced during EDN parsing/reading (not post-hoc).
- `max-ast-nodes` (4,096) enforced during AST validation.
- `max-eval-steps` (10,000) and per-helper work units checked on every step/call during expansion.
- `max-output-bytes` (256 KB) enforced incrementally by a bounded writer during HTML encoding.

### 5.2 Confidentiality, Safe Action Lowering & Object Authorization

1. **Owner-verified principal**: Derive user role and customer keys strictly from owner-verified credentials (verified Google/Facebook OAuth session or verified Pera wallet).
2. **Pre-filtered per-view context**:
   - `"orders"` receives only `{:logged-in? bool :identity-label str :orders [...]}` pre-filtered via `(orders-for-user snap wallet auth)` with customer-safe fields only—never raw `snap`, other users' orders, `:config`, or `:token`.
   - `"order-detail"` receives only `{:logged-in? bool :order {... or nil}}` for that authenticated principal's selected order.
3. **Typed action/route descriptors & two-layer encoding**:
   - Each pilot view declares exact allowed action and route descriptors with typed arguments (e.g. `"orders"` allows `[:chp/action {:act :order :order-id expr :class "..."} ...]` and `[:chp/route {:to :catalog ...}]`; `"order-detail"` allows `[:chp/route {:to :orders ...}]`).
   - `.chp` templates never see `:token` and never author raw `data-on:click` expressions.
   - **Validation order**: (a) validate all template-authored tags, attributes, and local-only `/images/...` paths first (rejecting `http://`, `https://`, `javascript:`, `<script>`, `<iframe>`, and any template-authored `on*` or `data-on:*` attributes), (b) host lowers typed `:chp/action` / `:chp/route` directives using a dedicated **JS-string-literal + HTML-attribute-safe encoder** (JSON-encoding literal argument values so quotes, backslashes, and HTML entities survive HTML parsing and Datastar evaluation intact), and (c) encode HTML through the byte-bounded `ikota` writer.
4. **Object-level authorization on action consumption**: When the session consumes an action (e.g. `{:act "order" :arg order-id}`), the host re-verifies that `order-id` belongs to the current owner-verified principal (`orders-for-user`), returning `"Order not found."` for any foreign order ID.

### 5.3 Prepared Render Environment, ABI & Pure Diagnostics

- **Owner-scoped bounded cache**: Each `assemble-site` owns its own bounded LRU cache keyed by `[execution-abi segment-address]`, where `execution-abi` versions `:engine-version`, `:helper-table-version`, `:renderer-version`, `:action-schema-version`, `:program-actions`, and `:view-schemas`.
- **ABI validation**: Validated against the installed `shop-program` / `admin-program` at both publication and startup recovery.
- **Pure rendering & deterministic errors**: `render-view` is strictly pure and returns `{:hiccup <hiccup> :diagnostics [<diag> ...]}` (zero stream writes inside `shop-project` or `shop-begin`). The owner loop emits any returned diagnostics onto the diagnostics stream. On any failure (missing/corrupt segment, compile/ABI error, invocation/budget failure, or output-allowlist violation), `render-view` returns one fixed, pure deterministic error projection (`view-error-hiccup view-name`) so warm and restarted owners render **byte-for-byte identical HTML**.
- **Idle SSE visibility**: Activated revisions take effect on the **next ordinary projection**, preserving the parked continuation and its active action token.

---

## 6. Phased Implementation Plan & Release Gates

### Phase 1 — Single-Owner `.chp` Pipeline & Pilot Views (`orders`, `order-detail`)
1. **Schema, Flow & Algebra**: Add `:view/*`, `:view.pub/*`, and `:view.migration/*` schema + unified routing to `:views` in `streams.cljc`; add `:commerce/views` (5th `:boundary :ingress` stream) and `:commerce/view-bindings` in `flow.cljc` and `docs/design/dao.commerce.md`; add `[eid field]` folding, active-view completeness filter (`:views`), and tombstone map (`:view-revs`) in `view_algebra.cljc`.
2. **Interpreter, Cache & Owner Publication (`src/cljc/dao/commerce/chp.cljc`)**:
   - Implement the incrementally bounded EDN `.chp` interpreter, two-stage attribute validator, JS+HTML-safe typed action/route lowerer, `[execution-abi addr]` LRU cache, owner-wide `:request-id` reservation + fingerprint check, per-view pending-pub linearizer with exact verified-manifest occurrence membership, tombstone delete settlement, ordered shutdown (`200` confirmed / `503 :indeterminate`), and pure `{:hiccup :diagnostics}` rendering with deterministic `view-error-hiccup`.
   - Wire `GET /admin/chp/status` and `POST /admin/chp/publish` through the caller-stepped HTTP boundary and add `bb chp:sync`.
   - Implement static `pilot-defaults-manifest` + verified-basis idempotent migration `v1` in `store/create-store`.
3. **Pilot Views**: Move customer `orders` and `order-detail` into `resources/views/orders.chp` and `resources/views/order-detail.chp`.
4. **Phase 1 Verification Matrix (`test/dao/commerce/main_test.clj`)**:
   - **Exact commit membership**: Higher-`t` manifest from another stream lacks the pending `:views` occurrence while `:commerce/view-compose` already shows it -> must not acknowledge or activate until a manifest containing the occurrence is verified; competing publisher is serialized.
   - **Delete tombstone & ABA**: `create(1)→delete(2)→delayed initial create(expected-rev=0)` fails `:stale-parent`; authorized recreate (`expected-rev=2`) succeeds as `rev=3`, including across restart.
   - **Retry & cross-view conflict**: Lost reply with same `:request-id` (including across restart) replays receipt; concurrent cross-view or mismatched-payload `:request-id` reuse returns `:conflict`; `A(1)→B(2)→A(3)` rejects stale `expected-rev=1`; unchanged sync after restart/rollback returns `:unchanged`.
   - **Action safety & object auth**: Quotes, backslashes, and HTML-entity-bearing arguments encode safely; invalid route targets, outbound `https://`/`javascript:` URLs, raw `on*`/`data-on:*` attributes, and undeclared actions are rejected; a valid `:order` action naming another customer's order is refused.
   - **Bounds, determinism & pure diagnostics**: Deeply nested EDN rejected during parsing; expansion hitting byte limit aborts incrementally; warm, LRU-evicted, and restarted owners render identical HTML for the same `(token, authorized-context, ABI, effective-revision)`; diagnostics are returned as values and emitted only by the owner.
   - **Migration & shutdown**: Empty, legacy (products/orders without views), partial/interrupted, intentionally deleted, already-migrated (second restart writes 0 new txs), and packaged clean-checkout startup tests; shutdown before append, after append (`503 :indeterminate`), and after verified `HEAD` (`200 :committed`).

### Phase 2 — Queryable `yin.vm` Datom Lowering, Remaining Views & 4-Host Parity Gate
1. Lower `.chp` templates into `yin.vm` datoms **indexed through `:commerce/space-indexer`** (linking `:chp/source-address`, `:chp/lowering-abi`, program graph, and capability/action facts in `dao.space`, not merely storing opaque blobs in `dao.jing`) so static allowlist checks and schema-to-UI impact analysis run as `dao.space.query` Datalog rules, while runtime bounds and output checks remain authoritative for data-dependent values.
2. Migrate remaining storefront and admin views to `resources/views/*.chp`, add `bb chp:watch` (enqueuing commands to the running owner), and optionally add explicit `release-activated` reprojection for idle SSE tabs.
3. **4-Host Release Gate**: Run identical canonical-address, compile, budget-exhaustion, escaping, and HTML output fixtures on **CLJ, CLJS, CLJD, and Jolt**.

### Phase 3 — Atomic UI Releases & Multi-Peer DHT Adoption
1. **Atomic UI Releases**: Co-version `shop-program` / `admin-program` `yin.vm` datom graphs with `.chp` views under a single `:ui/release` manifest, pinned per session lineage (or with explicit continuation migration).
2. **Multi-Peer DHT Adoption**: Implement trusted remote-head selection, dependency discovery (walking all referenced `:view/address` and program segments), verified local availability in `dao.jing`, and a caller-stepped adoption event that keeps the prior release active while any dependency is missing. Test two live owners with delayed blobs, repeated announcements, conflicting heads, and restart.
