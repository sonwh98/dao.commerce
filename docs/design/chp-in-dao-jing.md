# Content-Addressed `.chp` Views in `dao.jing` & `dao.stream`

Status: **Revised Design (r2)** — reconciled with Lead System Architect review (`collab/dao-jing/1796806546993-architect-review-chp-in-dao-jing.gpt-6.2-astra.findings.md`) and `dao.commerce` `dao.stream.flow` v1 (`src/cljc/dao/commerce/flow.cljc`, `view_algebra.cljc`, `streams.cljc`, `store.cljc`, `main.cljc`).

## 1. Motivation & Core Principle

Today, `dao.commerce` compiles Hiccup views (`src/cljc/dao/commerce/view.cljc`) into JVM bytecode at startup, so Hiccup edits require restarting the server or manually reloading namespaces in a REPL.

This design decouples **view authoring** from **view execution** while preserving `datom.world`'s axioms:

1. **Disk is an authoring surface only.** Humans and AI agents edit `.chp` files under a single canonical authoring root: `resources/views/*.chp`.
2. **`dao.jing` + `dao.stream` are the sole runtime source of truth.** The running server never reads `.chp` files from disk during request handling (`shop-begin`) or SSE projection (`shop-project`). It only renders pre-verified, pre-compiled templates activated by the owner from `dao.jing` segments and `:commerce/views` bindings.
3. **Owner-mediated publication & explicit activation.** Every `.chp` revision is published through the running owner's single publication protocol, materialized in `dao.jing` by content address, bound via the Flow-minted fenced `:commerce/views` writer, and activated into an immutable prepared render environment only after verification and compilation succeed.

---

## 2. Architecture & Publication Lifecycle

```text
  [Human / AI Agent]
         │ edits
         ▼
  resources/views/orders.chp   (canonical authoring root on disk)
         │
         │  bb chp:sync / dev watcher (thin host adapter)
         │  submits authenticated publication command to running owner:
         │  {:op :publish-view :name "orders" :source ... :expected-address ...}
         ▼
  ┌──────────────────────────────────────────────────────────────────────┐
  │  Running dao.commerce Owner (single serialized authority)            │
  │                                                                      │
  │  1. Authorize publisher & check :expected-address (CAS on active)    │
  │  2. Compare canonical content blob against active revision           │
  │     -> :unchanged if identical; :stale-parent if CAS fails           │
  │  3. Validate, compile, & smoke-check against view contract           │
  │  4. Materialize immutable content blob into dao.jing (get addr)      │
  │  5. Append atomic :view/* tx via fenced :commerce/views writer       │
  │  6. Step Flow:                                                       │
  │       :commerce/views ─► :commerce/tx-router ─► :commerce/tx-log     │
  │         ├─► :commerce/space-indexer ─► :commerce/jing-materializer   │
  │         │     (durable ack at verified HEAD)                         │
  │         └─► :commerce/view-bindings ─► :commerce/view-fragments      │
  │               ─► :commerce/view-compose (⊕) ─► :commerce/view-state  │
  │  7. Explicit Activation Step (on owner turn):                        │
  │       verify segment + populate owner's bounded [abi, addr] cache    │
  │       -> publish immutable prepared render env to begin & project    │
  │                                                                      │
  │  shop-begin / shop-project (PURE: zero disk I/O, zero compilation)   │
  │       pre-filtered context + prepared render env ─► ikota ─► HTML    │
  └──────────────────────────────────────────────────────────────────────┘
```

### Activation & Durability Boundaries

- **Content persistence**: The `.chp` blob is materialized into `dao.jing` *before* any `:view/address` datom is appended to `:commerce/views`. An orphan blob (if a crash occurs before binding) is harmless and retry-safe.
- **Durable acknowledgement**: A publication is durably acknowledged once `:commerce/jing-materializer` verifies the index candidate (`dao.space.index/verify-candidate`) and advances `HEAD`.
- **Render activation**: A revision becomes renderable only at the owner's explicit activation step after (a) the segment is locally verified in `dao.jing`, (b) compilation and validation succeed under the current execution ABI, and (c) the owner swaps the immutable prepared render environment handed to `shop-begin` and `shop-project`.

---

## 3. Data Model & Version Control Semantics

### 3.1 Separating Content Identity from Revision Lineage

Content identity and binding history are deliberately separate:

1. **Immutable content blob in `dao.jing`** (analogous to a Git blob — **no `:chp/parent` inside the blob**):
   ```edn
   {:chp/version    1
    :chp/media-type "application/vnd.dao.chp+edn"
    :chp/source     "(fn [{:keys [orders token helpers]}] ...)"}
   ```
   - Its content address is the BLAKE3 address returned by `dao.jing/materialize!` (`:segment/blake3-...`).
   - Because `:chp/parent` is **not** inside the blob, identical source + media-type always maps to the exact same `:segment/blake3-...` address across restarts, rollbacks, and peers.
   - Change detection compares the candidate blob's canonical content address (or `[:chp/version :chp/media-type :chp/source]`) against the currently active `:view/address` *before* appending anything.

2. **Binding & lineage datoms in `dao.space`** (analogous to Git refs/commits — stored on `:commerce/views`):

| Attribute | Value Type / Constraint | Purpose |
| --- | --- | --- |
| `:view/name` | string (`:db.unique/identity`) | Logical view identifier (`"orders"`, `"order-detail"`, etc.). |
| `:view/address` | `:segment/blake3-...` keyword | Content address of the active `.chp` blob in `dao.jing`. |
| `:view/parent` | `:segment/blake3-...` or `nil` | Previous active `:view/address` replaced by this publication. |
| `:view/updated-ms` | integer | Logical/wall timestamp of the publication. |

Replacing `"orders"` appends one atomic transaction using the actual reserved retract marker `(:db/retract datom/reserved)` (not a bare keyword):

```edn
;; Let retract-op = (:db/retract datom/reserved), assert-op = datom/default-op
{:dao.space/transaction
 {:t 42
  :datoms [[201 :view/address    :segment/blake3-old 42 retract-op]
           [201 :view/address    :segment/blake3-new 42 assert-op]
           [201 :view/parent     :segment/blake3-old 42 assert-op]
           [201 :view/updated-ms 1796800000000       42 assert-op]]}}
```

### 3.2 Distinct Query Contracts (Current, History, Ancestry)

Because a rollback is a **new publication** asserting an earlier `:view/address`, three distinct queries answer three different questions:

1. **Current binding** (over `dao.space.query/current`):
   ```edn
   [:find ?addr :in $ ?name :where [?e :view/name ?name] [?e :view/address ?addr]]
   ```
2. **Publication history** (over the full datom relation, not `current`, ordered by `?t`):
   ```edn
   [:find ?t ?addr ?op
    :in $ ?name
    :where [?e :view/name ?name]
           [?e :view/address ?addr ?t ?op]]
   ```
3. **Previous-binding ancestry** (walking `:view/parent` assertions over the full datom relation):
   ```edn
   [:find ?t ?addr ?parent
    :in $ ?name
    :where [?e :view/name ?name]
           [?e :view/address ?addr ?t 0]
           [?e :view/parent ?parent ?t 0]]
   ```

Historical rendering requires retaining all referenced `.chp` segments in `dao.jing` (no GC of historical segments).

---

## 4. Owner-Mediated Sync & Concurrency Control

A standalone `bb` CLI process cannot acquire a running server's in-memory Flow `:boundary` writer in `:mem` mode, and in `:dht` mode `dao.space.store/open` holds an exclusive directory `lock`.

Therefore, `bb chp:sync` and any optional dev file watcher are **thin host adapters**:

- They read `resources/views/*.chp` and submit an authenticated publication command to the running owner (e.g., an authenticated local/admin command endpoint or queued owner ingress):
  ```edn
  {:op               :publish-view
   :name             "orders"
   :media-type       "application/vnd.dao.chp+edn"
   :source           "..."
   :expected-address :segment/blake3-... ;; nil for initial creation, or :any only in explicit force mode
   :publisher        {:principal "..." :auth ...}}
  ```
- **Serialized owner turn**: The owner processes queued publication commands on its own stepping turn, checking authorization, verifying `:expected-address` (CAS), allocating `t`/`eid`, materializing the blob, appending via the fenced `:commerce/views` writer, and returning one of:
  - `:committed` (with `{:address :t :manifest-address}`)
  - `:unchanged` (source matches active `:view/address`)
  - `:stale-parent` (another publisher advanced `:view/address` first)
  - `:failed` (unauthorized, parse/compile/contract error, or writer fenced on shutdown)
- Watch callbacks only enqueue commands; they never mutate stores or hold writers.

---

## 5. `dao.stream.flow` & Algebraic View Integration

### 5.1 Fifth Ingress Stream & Full Topology Touchpoints

Extending `commerce-topology` (both the executable data structure in `src/cljc/dao/commerce/flow.cljc` and the documented EDN block in `docs/design/dao.commerce.md`) adds:

- **Stream**: `:commerce/views` (`:dao.stream/memory-log`, `:dao.stream.flow/boundary :ingress`), with its own Flow-minted fenceable `:boundary` writer, `:boundary-writers` settlement log, and read-only inspection adapter.
- **Router fan-in**: `:commerce/tx-router` fans in all 5 ingress ports (`:catalog`, `:inventory`, `:orders`, `:baskets`, `:views`) onto `:commerce/tx-log`.
- **Peer view interpreter**: `:commerce/view-bindings` (`tx-log -> :commerce/view-bindings -> :commerce/view-fragments`) folds `:views` transactions.
- **Teardown**: `close-flow!` fences and settles all 5 ingress streams (testing close-during-publication and resumable `::flow/pending`).

### 5.2 Algebraic Folding (`dao.commerce.view-algebra`)

To preserve associativity, commutativity, idempotence, and correct replacement semantics:

- `:commerce/view-bindings` is a pure stateless interpreter using `view-algebra/datoms->lww-entries` with:
  ```clojure
  (def ^:private view-attr->field
    {:view/name       :name
     :view/address    :address
     :view/parent     :parent
     :view/updated-ms :updated-ms})
  ```
- `datoms->lww-entries` already collapses same-`t` retract+assert pairs inside one atomic transaction into a replacement (`:assert` of the new value) while preserving `:retract` precedence across distinct transactions at tied `:t`.
- Entries are keyed by `[eid field]` (not by view name), so an update transaction carrying only `[eid :view/address ...]` without repeating `:view/name` folds cleanly regardless of fragment arrival order.
- During `project-view-state`, `materialize-entities` groups non-retracted fields by `eid` and joins into `{view-name {:eid ... :name ... :address ... :parent ... :updated-ms ...}}`. True deletion (retracting `:view/address` without a paired assert) cleanly removes the active binding.

---

## 6. Bootstrap & Legacy Durable Store Migration

In `src/cljc/dao/commerce/store.cljc`, startup currently chooses either whole-store recovery (`restore-domain-streams!`) or whole-domain seeding (`seed-domain-streams!`). Legacy durable `:dht` directories (such as an existing `target/dao-commerce-dht`) have products and orders but no `:view/*` datoms.

Startup recovery therefore follows a two-step contract:

1. **Explicit recovery routing**: Update `streams/datom->stream-key` to route `"view"` explicitly to `:views` (never falling through to `:catalog`). Restore all existing datoms and the stream clock (`next-t`, `next-eid`, `order-seq`) first.
2. **Idempotent, versioned view migration**: After recovery (or fresh domain seeding), check an explicit migration marker (e.g., `:schema/views-migration-version`) rather than checking "whether any `:view/address` currently exists":
   - If the store has not yet applied migration `v1`, materialize the bundled default `.chp` blobs from `resources/views/*.chp` (or portable bundled payloads) into `dao.jing` and append their initial `:view/*` bindings + migration marker using fresh owner-allocated `t` and `eid` (never resetting the clock).
   - If migration `v1` is already recorded, do nothing—preserving both operator customizations and intentional view removals.

---

## 7. Prepared Render Environment, Caching & Replay ABI

### 7.1 Zero I/O on Render

`shop-begin` and `shop-project` must remain pure projections:

- **Owner-scoped bounded cache**: Each `assemble-site` instance owns its own bounded compilation cache (LRU, e.g. 64 entries) — no namespace-global atoms.
- **ABI-scoped cache keys**: Cache entries are keyed by `[execution-abi segment-address]`, where `execution-abi` identifies the template engine version, compiler version, helper table version, and `ikota` renderer version.
- **Explicit preparation step**: On the owner's stepping turn (`step!`), whenever `(:views snap)` changes, the owner verifies and compiles any newly referenced `segment-address` into its bounded cache and constructs an immutable `render-env` map (`{:abi ... :views {name {:address ... :fn ...}}}`).
- **Deterministic failure behavior**: If compilation or verification fails, the owner does **not** mutate an ad-hoc `:last-good` map during projection. Instead, it emits a diagnostic event on a diagnostics stream and either keeps the previously activated immutable `render-env` (if one exists) or binds that view name to one deterministic, pure error projection function. Two owners with identical facts and ABI always produce identical HTML.

### 7.2 Deterministic Replay Inputs

HTML output is a pure function of:
`(data-manifest, view-manifest, session-model, authorized-context, execution-abi)`
— not `(data-manifest, view-manifest)` alone.

### 7.3 Live Visibility Semantics (Idle SSE Subscriptions)

- **Phase 1 default**: Newly activated `.chp` revisions take effect on the **next ordinary projection** (next user interaction or new `begin`). Publication never consumes an active session's input token or advances a parked `shop-program` / `admin-program` continuation.
- **Optional Phase 2+ enhancement**: If open, idle SSE tabs should refresh immediately on publish, add an explicit `release-activated` reprojection trigger on the driver that re-runs `project-fn` with the session's current model and preserves its existing action token.

---

## 8. Security, Confidentiality & Execution Sandboxing

A BLAKE3 content hash and VM step budget verify integrity and termination, **not** publisher authority, tenant confidentiality, or browser-output safety.

1. **Publisher authorization**: Every `:publish-view` command is authenticated and authorized against the store's admin policy (`DAO_COMMERCE_ADMIN_WALLETS` / `DAO_COMMERCE_ADMIN_EMAILS` or local-dev owner token) before any validation or write.
2. **Pre-filtered per-view context**: `dao.commerce.view` filters and shapes data *before* invoking a `.chp` template. For example:
   - `"orders"` receives only `{:orders (orders-for-user snap wallet auth) :identity-label ... :logged-in? ... :token ...}` — **never** raw `snap`, other customers' orders, or `:config` secrets.
   - `"order-detail"` receives only the single authorized order matching `selected` for that user (or `nil`).
3. **Allowlisted helpers & output safety**:
   - Templates receive serializable data values and a closed, versioned table of pure helpers (`:esc`, `:format-algo`, `:format-vnd`, `:short-wallet`, `:post-action`).
   - Output Hiccup is validated against an allowlist of safe tags, attributes, URL schemes (`/` / `http:` / `https:`), and permitted Datastar action patterns before `ikota/hiccup->html-str` renders it—preventing arbitrary `<script>`, `javascript:` URLs, or forged Datastar expressions.
   - Enforce explicit bounds on source size, compile size, output HTML size, and execution steps (`:yin/budget`).
4. **Execution engine boundary**:
   - **Trusted local development (Phase 1 pilot)**: If JVM `eval` is used during local prototyping, it must be strictly gated behind an explicit local-dev flag and never enabled for remote/DHT templates.
   - **Production & remote templates (Phase 2+)**: Require a bounded, sandboxed engine (`yin.vm` or a pure Hiccup/EDN template interpreter) with no host interop or ambient I/O.

---

## 9. Phased Implementation Plan & Release Gates

### Phase 1 — Single-Owner `.chp` Pipeline & Pilot Views (`orders`, `order-detail`)
1. **Schema & Flow**: Add `:view/*` attributes to `streams.cljc` (with `"view" -> :views` recovery routing), add `:commerce/views` as the 5th `:boundary :ingress` stream in `flow.cljc` and `docs/design/dao.commerce.md`, and add `:commerce/view-bindings` -> `:commerce/view-fragments` -> `:commerce/view-compose` in `view_algebra.cljc`.
2. **Owner Publication & Preparation (`src/cljc/dao/commerce/chp.cljc`)**:
   - Implement pure content blob hashing (`jing/materialize!`), publisher auth, CAS (`:expected-address`), validation, bounded `[abi, addr]` cache, and immutable `render-env` activation on the owner's step.
   - Add idempotent view migration `v1` in `store/create-store` after recovery.
3. **Pilot Views & Adapter**:
   - Move customer `orders` and `order-detail` Hiccup into `resources/views/orders.chp` and `resources/views/order-detail.chp` with pre-filtered per-view contexts.
   - Add authenticated local publication endpoint + `bb chp:sync` adapter.
4. **Phase 1 Verification Matrix (`test/dao/commerce/main_test.clj`)**:
   - Unchanged sync (including after restart and after rollback) returns `:unchanged` with no new tx.
   - Two concurrent publishers with same `:expected-address` -> one `:committed`, one `:stale-parent`; duplicate delivery is idempotent; close-during-publication settles cleanly.
   - Algebraic laws: update-before-name fragment arrival, same-tx replacement, true deletion, rollback, permutations, and duplicates.
   - Cold, warm, LRU-evicted, and restarted renders produce identical HTML; broken `.chp` fails at sync and falls back deterministically at render.
   - Legacy `:dht` store migration (empty, legacy without views, partial, intentionally removed, already migrated).
   - Queries: current binding, publication history, and parent ancestry across publish A -> publish B -> rollback A -> restart.
   - Confidentiality: `"orders"` template cannot see another customer's orders; open idle SSE session retains valid action token across publish.

### Phase 2 — Bounded `yin.vm` Execution, Remaining Views & 4-Host Parity Gate
1. Compile `.chp` templates to `yin.vm` bytecode with `:yin/budget` and Hiccup/attribute allowlist validation.
2. Migrate remaining storefront and admin views to `resources/views/*.chp` and add `bb chp:watch` (enqueuing commands to the running owner).
3. **4-Host Release Gate**: Run identical canonical-address, compile, budget-exhaustion, escaping, and HTML output fixtures on **CLJ, CLJS, CLJD, and Jolt** before claiming cross-target parity.

### Phase 3 — Atomic UI Releases & Multi-Peer DHT Adoption
1. **Atomic UI Releases**: Store compiled `shop-program` / `admin-program` bytecode in `dao.jing` alongside `.chp` views under a single `:ui/release` manifest, pinned per session lineage (or with explicit continuation migration) so parked sessions are never disrupted mid-flight.
2. **Multi-Peer DHT Adoption**: Specify trusted remote-head selection, dependency discovery (all referenced `:view/address` and program blobs), verified local availability in `dao.jing`, and a caller-stepped adoption event that keeps the prior release active while any dependency is missing. Test two live owners with delayed blobs, repeated announcements, conflicting heads, and restart.
