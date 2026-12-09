# Content-Addressed `.chp` Views in `dao.jing` & `dao.stream`

Status: **Revised Design (r6)** — reconciles all Round 5 Lead System Architect findings (`collab/dao-jing/1796813809775-architect-review-chp-in-dao-jing-r5.gpt-6.2-astra.findings.md`) on top of the pure append-only `dao.jing` + `dao.stream` architecture (`datomworld/docs/datomic.md`, `datomworld/docs/design/dao.jing.md`, `dao.commerce` `dao.stream.flow` v1).

## 1. Motivation & Core Principle

Today, `dao.commerce` compiles Hiccup views (`src/cljc/dao/commerce/view.cljc`) into JVM bytecode at startup, so Hiccup edits require restarting the server or reloading namespaces in a REPL.

This design decouples **view authoring** from **view execution** while honoring `datom.world`'s separation of storage, streams, and interpretation:

1. **Disk is an authoring surface only.** Humans and AI agents edit `.chp` files under `resources/views/*.chp`. The running server never reads `.chp` files from disk during `shop-begin` or `shop-project`.
2. **No mutable atom above `dao.jing`.** `dao.jing` deliberately omits mutable roots, `:rev` CAS, locks, and deletes (`dao.jing.md`). We do **not** rebuild Datomic v1's mutable ref cell (`:expected-rev`, retract+assert pointer swings, tombstones, or per-view locks) at the application layer.
3. **Three clean concerns (`core2` / `datom.world` split):**
   - **`dao.jing` (immutable value store):** stores canonical `.chp` template blobs keyed strictly by `:segment/<algo>-<digest>`.
   - **`dao.stream` (append-only log):** carries immutable, assertion-only `.chp` publication and withdrawal events—zero retractions, zero overwrites, zero preconditions.
   - **Peer interpreters (`⊕`):** derive each peer's active view map deterministically by folding complete normalized events with an associative, commutative, idempotent join-semilattice law.

---

## 2. Architecture & Stream Topology

```text
  [Human / AI Agent]
         │ edits
         ▼
  resources/views/orders.chp   (canonical authoring root on disk)
         │
         │  bb chp:sync (thin host adapter — mints immutable envelope ONCE before retryable send)
         │  1. Compute canonical blob & addr via dao.jing/segment-key
         │  2. Mint immutable event envelope {:schema-version 1 :view-name ... :op ... :tier 1
         │     :clock c :origin ... :address addr :observed-prev ... :id <segment-key>}
         │  3. Retain exact envelope across retries; POST /admin/chp/publish (authenticated)
         ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  Authenticated HTTP Adapter -> Caller-Stepped Owner Turn                │
  │                                                                         │
  │  1. Verify publisher credentials, authorized :origin, & permitted :tier │
  │  2. Recompute & verify :id from normalized canonical event body         │
  │     (never mints or rewrites :clock or :id on delivery/retry)           │
  │  3. Depth-bounded parse, compile, ABI check, & static template check    │
  │  4. Verify blob matches :address; idempotent dao.jing/materialize!      │
  │  5. Append assertion-only :view.event/* tx via fenced :commerce/views   │
  │     writer -> reply 200 {:status :accepted :event-id ... :address ...}  │
  │                                                                         │
  │  Independent Peer Interpreters (dao.stream.flow):                       │
  │    :commerce/views ─► :commerce/tx-router ─► :commerce/tx-log           │
  │      ├─► :commerce/space-indexer ─► :commerce/jing-materializer         │
  │      │     (durable covered index of complete event history)            │
  │      └─► :commerce/view-publications ─► :commerce/view-fragments        │
  │            ─► :commerce/view-compose (⊕) ─► :commerce/view-state        │
  │                                                                         │
  │  Local Render Readiness (driven from :view-winners; recheck before swap)│
  │    winner = (get (:view-winners snap) view-name)                        │
  │      -> :withdraw : remove from render-env                              │
  │      -> :publish  : compile/reuse [execution-abi addr] from dao.jing;   │
  │                     recheck current :event-id AND execution-abi before  │
  │                     installing (missing/corrupt -> fixed fallback)      │
  │                                                                         │
  │  Internal render-view (PURE): {:hiccup ... :diagnostics [...]}          │
  │  Public shop-begin / shop-project: preserves public HTML / SSE strings  │
  └─────────────────────────────────────────────────────────────────────────┘
```

### 2.1 Distinct Promises: Accepted, Durable, Selected, Ready

Instead of collapsing publication into one blocking global transactor verdict, r6 keeps four distinct states explicit:

- **Accepted:** The ingress verified the immutable envelope and appended its assertion batch to `:commerce/views` (returned immediately by `POST /admin/chp/publish` with `:event-id`). A `:mem` append carries no restart guarantee.
- **Durable:** In `:dht` mode, `:commerce/jing-materializer` has indexed the event into a verified manifest and advanced `HEAD` (queryable on demand by deployment/export tools via `dao.space.query/published-db` without blocking ordinary publishes or rendering).
- **Selected:** The peer's `⊕` fold over all admitted events picked this event as the current winner in `(:view-winners snap)`. An accepted or durable event can still lose the fold to a higher-precedence concurrent event.
- **Ready:** The selected `:publish` event's `:segment/...` blob is locally present, hash-verified, compiled under the current `execution-abi`, and installed in the peer's local `render-env` for that winning `:event-id`.

---

## 3. Data Model, Causal Clock & Algebraic Fold (Zero Retractions)

### 3.1 Immutable Content Blobs in `dao.jing`

Content identity is purely the canonical CBOR hash of the template payload (no lineage or mutable metadata inside the blob):

```edn
{:chp/version    1
 :chp/media-type "application/vnd.dao.chp+edn"
 :chp/source     "[...]"}
```

Multiple publication events (including rollbacks or republications after withdrawal) may reference the same `:segment/blake3-...` address.

### 3.2 Normalized Versioned Event Envelope (Assertion-Only)

Every publication, rollback, or withdrawal is one **immutable, assertion-only event**—never retracted and never updated in place.

**Versioned canonical event body** (all 8 keys are required; absence is always normalized to `:view/none`, never omitted or `nil`):

```edn
{:schema-version 1
 :view-name      "orders"
 :op             :publish        ;; :publish or :withdraw
 :tier           1               ;; 0 = packaged baseline default, 1 = authored event
 :clock          42              ;; non-negative integer in [0, 9007199254740991] (2^53 - 1)
 :origin         "admin/sonny"   ;; authorized origin identifier
 :address        :segment/blake3-... ;; or :view/none when :op is :withdraw
 :observed-prev  :view/none}     ;; optional observed predecessor event-id, or :view/none
```

- **Canonical identity (`:view.event/id`):** `dao.jing/segment-key` of the exact 8-key canonical event body above. Admission **always validates `:view.event/id` by recomputation** and rejects mismatches or unnormalized fields.
- **Persisted datoms (`:view.event/*`):** All 8 normalized fields plus `:view.event/id` (`:db.unique/identity`) are persisted in one assertion-only transaction batch:
  `:view.event/id`, `:view.event/schema-version`, `:view.event/view-name`, `:view.event/op`, `:view.event/tier`, `:view.event/clock`, `:view.event/origin`, `:view.event/address`, `:view.event/observed-prev`.
- **Delivery metadata stays outside the semantic event:** Informational transport/arrival metadata (such as `:created-ms` or receipt timestamps) is **never** part of the canonical event body, `:view.event/id`, or the `⊕` fold, ensuring two deliveries of the same `:view.event/id` carry identical semantic maps.

### 3.3 Minting Boundary, Retries & Causal Lamport Clock

1. **Single minting boundary before retryable delivery:**
   - The authenticated authoring origin (`bb chp:sync` or an in-process publisher) mints the immutable event envelope **once** before transmission and retains that exact envelope across transport retries.
   - `POST /admin/chp/publish` **never mints or mutates `:clock` or `:id`**. Retrying after a lost reply replays the exact same envelope (`:view.event/id`), which is idempotent in the fold and **cannot** outrank an intervening higher-clock withdrawal.
   - An intentional republication (e.g., republishing the same source bytes after a withdrawal, or rolling back to earlier bytes) mints a **new** envelope with a newly advanced `:clock` and therefore a new `:view.event/id`.
2. **Causal Lamport clock rule (cross-origin observation scope):**
   - Observation scope: all admitted `:view.event/*` facts across **all origins** visible to the publishing origin, plus that origin's own previously minted clocks.
   - Advancement rule (applied identically on live admission and after restart):
     `next-clock = (inc (max own-last-clock max-observed-clock-across-all-origins))`.
   - On startup/restart, recover the local origin's clock floor from **all** `:view.event/*` facts in verified durable history (across all origins, not only `owned-events`), and on live admission of any event from any origin, advance the floor to `(max floor event-clock)`.
   - Preserve source `:view.event/clock` verbatim on import/recovery—never substitute receiver local `t`, replay position, or wall time.
   - **Portable integer range & overflow:** `:clock` must be an integer in `0 .. 9007199254740991` (`2^53 - 1`, exact across CLJ, CLJS, CLJD, and Jolt). Non-integers, negative values, or overflow past `2^53 - 1` are rejected fail-closed (`:invalid-clock` / `:clock-overflow`).

### 3.4 Whole-Event Semilattice Fold (`⊕`) in `view_algebra.cljc`

In `src/cljc/dao/commerce/view_algebra.cljc`, `:commerce/view-publications` reconstructs and validates **one complete normalized event per logical `:view.event/id`** (recomputing `:id`, ignoring transport-only metadata, and deduplicating identical logical events even if persisted under different local `(eid, t)` coordinates).

`:view-events` joins `{view-name -> event}` by folding **complete events as atomic units** (never folding `:address` and `:op` in separate field-level LWW slots).

**Portable total order `compare-view-event(a, b)`** (lexicographic maximum):
1. Higher `:tier` wins (`1` authored beats `0` packaged baseline default).
2. Higher `:clock` wins (integer comparison in `[0, 2^53 - 1]`).
3. Higher `op-rank` wins (`:withdraw` = `1` beats `:publish` = `0` at equal `[tier clock]`).
4. Greater `:origin` wins via **`dao.jing/canonical-compare`** (portable across all hosts).
5. Greater `:id` wins via **`dao.jing/canonical-compare`**.

Because `compare-view-event` is a strict total order over normalized complete events, pointwise maximum `⊕` is **associative, commutative, and idempotent** across arbitrary permutations, regroupings, and duplicate deliveries.

**Projection (`project-view-state`):**
- `(:view-winners snap)` maps `view-name -> winning-event` for all views (both `:publish` and `:withdraw` winners).
- `(:views snap)` maps `view-name -> winning-event` filtered to `:op :publish` only (winning `:withdraw` events project to absence in `:views`).

### 3.5 Audit & History Queries

Because all normalized fields (including `:view/none` for absent `:address` or `:observed-prev`) are persisted on every event, the single Datalog query returns every publication, rollback, and withdrawal without dropping any event:

```edn
[:find ?id ?tier ?clock ?op ?origin ?addr ?prev
 :in $ ?name
 :where [?e :view.event/view-name ?name]
        [?e :view.event/id ?id]
        [?e :view.event/tier ?tier]
        [?e :view.event/clock ?clock]
        [?e :view.event/op ?op]
        [?e :view.event/origin ?origin]
        [?e :view.event/address ?addr]
        [?e :view.event/observed-prev ?prev]]
```

Host code deduplicates by `?id` (one logical audit event per `:view.event/id`) and sorts results by `compare-view-event` so the audit order directly explains selection.

---

## 4. `dao.stream.flow`, Packaged Baselines & Availability

### 4.1 Fifth Ingress Stream & Recovery Routing

Extend `commerce-topology` (`src/cljc/dao/commerce/flow.cljc` and `docs/design/dao.commerce.md`) with:
- `:commerce/views` (`:dao.stream/memory-log`, `:dao.stream.flow/boundary :ingress`), its Flow-minted fenceable `:boundary` writer, and read-only inspection adapter.
- `:commerce/view-publications` stateless peer interpreter (`:commerce/tx-log -> :commerce/view-publications -> :commerce/view-fragments -> :commerce/view-compose`).
- In `streams/datom->stream-key`, route `"view.event"` to `:views` so recovery replays all view events onto `:commerce/views` while preserving original `:view.event/clock` and `:view.event/id`.

### 4.2 Packaged Baseline Defaults & Upgrades

Ship an explicit static manifest (`dao.commerce.chp/pilot-defaults-manifest`):

```clojure
(def pilot-defaults-manifest
  {:version 1   ;; monotonically increasing package release sequence (1, 2, ...)
   :views [{:name "orders"       :resource "views/orders.chp"}
           {:name "order-detail" :resource "views/order-detail.chp"}]})
```

On startup (`store/create-store`):
1. Restore recovered datoms and establish the **verified recovered database basis** first.
2. Materialize each packaged blob into local `dao.jing` (idempotent).
3. Construct each deterministic baseline event with `:schema-version 1`, `:tier 0`, `:clock (:version pilot-defaults-manifest)`, `:op :publish`, `:origin "dao.commerce/default"`, `:observed-prev :view/none`, and canonical `:id`.
4. Query exact `:view.event/id` membership in the verified recovered database; append only baseline events not already present (unchanged restart writes **0 new transactions**).
5. **Upgrade & withdrawal semantics:** upgrading the package from `:version 1` to `:version 2` advances the `:tier 0` clock (`2 > 1`), deterministically upgrading unedited views while still losing to any `:tier 1` authored publication or withdrawal.

### 4.3 Availability & Render Readiness (Driven by `:view-winners`)

Keep *selected winner* (`(:view-winners snap)`) and *render readiness* (`render-env`) strictly separate:
- Drive local readiness directly from `(:view-winners snap)`:
  - If the winning event has `:op :withdraw`, remove `view-name` from `render-env`.
  - If the winning event has `:op :publish` with `(:id winner)` and `(:address winner)`, look up or compile `[execution-abi address]` from local `dao.jing` on the owner turn (outside `shop-begin`/`shop-project`).
- If the blob is missing or corrupt in local `dao.jing`, render the fixed unavailable fallback (`view-error-hiccup view-name`) and retry preparation on content arrival or a bounded owner step.
- **Recheck `:event-id` AND `execution-abi` before installing:** before installing a prepared `[execution-abi address]` into `render-env`, verify that both `(get-in snap [:view-winners view-name :id])` still equals the prepared event's `:id` **and** `execution-abi` still matches the installed ABI. This ensures late blobs for superseded events never revive them and same-address republications attach the current event's metadata.
- Because there is no history-dependent `last-good` fallback cell, a cold peer and a warm peer render **byte-for-byte identical HTML** for any unavailable winner.

### 4.4 Thin Authoring Ingress & Bounded Shutdown

- `GET /admin/chp/status` exposes this peer's current projection (`:views`, `:view-winners`, local blob readiness, and current causal clock floor across observed events) for inspection and CLI clock initialization—never as a CAS precondition.
- `POST /admin/chp/publish` (used by `bb chp:sync` across the CLI/JVM process boundary) is a thin authenticated adapter:
  1. Authenticate publisher principal; bind admitted envelope to an authorized `:origin` and permitted `:tier` (`:tier 1` only for authenticated authors; `:tier 0` reserved for local packaged defaults; reject origin/tier spoofing).
  2. Validate normalized canonical body and recomputed `:id`, validate template + bounds + ABI, verify/materialize blob in `dao.jing`, append the exact assertion-only event batch to `:commerce/views`, and reply `200 {:status :accepted :event-id ... :address ...}`.
  3. Transport failure or client disconnect before/after append neither retracts an appended event nor causes a retry to remint a new `:event-id`.
- On `stop!` / `close-flow!`: fence new HTTP admissions (`503`), run a **bounded caller-stepped reply drain** (keeping egress usable while tolerating disconnected clients so shutdown never hangs), then stop HTTP servers and close Flow / `dao.jing` / `dao.space.dht`.

---

## 5. Execution Engine, Security & Deterministic Failure Isolation

All execution, security, and purity invariants remain independent of publication coordination:

### 5.1 Bounded Data/EDN Template Interpreter (Incremental Limits)

Phase 1 stored `.chp` templates **never** use JVM `eval`. They are pure EDN templates evaluated by a bounded, cross-platform interpreter (`dao.commerce.chp/eval-template`) supporting literal Hiccup, `[:chp/if ...]`, `[:chp/when ...]`, `[:chp/for ...]`, `[:chp/let ...]`, `[:chp/get ...]`, `[:chp/call :helper-id ...]`, and typed `[:chp/action ...]` / `[:chp/route ...]` directives.

**Incremental bounds** (enforced as work proceeds, aborting immediately before unbounded allocation):
- `max-source-bytes` (64 KB) before reading.
- `max-nesting-depth` (32) during EDN parsing.
- `max-ast-nodes` (4,096) during AST validation.
- `max-eval-steps` (10,000) and per-helper work units during expansion.
- `max-output-bytes` (256 KB) incrementally via a bounded HTML writer; overflow produces one complete deterministic fallback projection (never truncated HTML).

### 5.2 Confidentiality, Safe Action Lowering & Object Authorization

1. **Owner-verified principal:** derive user role and customer keys strictly from owner-verified credentials (verified Google/Facebook OAuth session or verified Pera wallet).
2. **Pre-filtered per-view context:** `"orders"` receives only `{:logged-in? :identity-label :orders}` via `(orders-for-user snap wallet auth)` with customer-safe fields; `"order-detail"` receives only `{:logged-in? :order}` for that principal's selected order—never raw `snap`, `:config`, or `:token`.
3. **Two-stage validation & safe lowering:**
   - Validate all template-authored tags, attributes, and local-only `/images/...` paths first (rejecting `http://`, `https://`, `javascript:`, `<script>`, `<iframe>`, and any template-authored `on*` or `data-on:*` attributes).
   - Host lowers declared typed `:chp/action` and `:chp/route` directives using a dedicated **JS-string-literal + HTML-attribute-safe encoder** (JSON-encoding literal argument values so quotes, backslashes, and HTML entities survive HTML parsing and Datastar evaluation intact).
   - Encode HTML through the byte-bounded `ikota` writer.
4. **Consumption-time object authorization:** when the session consumes an action through the normal `POST /k/<token>` path (e.g. `{:act "order" :arg order-id}`), the host re-verifies that `order-id` belongs to the authenticated principal, returning `"Order not found."` for any foreign ID.

### 5.3 Prepared Render Environment, ABI & Pure Diagnostics

- **Owner-scoped bounded cache:** each `assemble-site` owns a bounded LRU cache keyed by `[execution-abi segment-address]` (versioning engine, helper table, renderer, action schema, program actions, and view schemas).
- **Pure internal rendering & public string boundary:** internal `render-view` is strictly pure and returns `{:hiccup <hiccup> :diagnostics [<diag> ...]}` (zero I/O or stream writes inside `shop-begin` or `shop-project`). The owner loop emits diagnostics onto the diagnostics stream, while public `shop-begin` / `shop-project` HTML and SSE string contracts remain unchanged.
- **Deterministic fallback & idle SSE visibility:** any failure (missing/corrupt blob, compile/ABI error, budget/output overflow, allowlist violation) renders one fixed `view-error-hiccup` so warm, LRU-evicted, and restarted peers render identical HTML. Newly ready winners take effect on the **next ordinary projection**, preserving parked continuations and active action tokens.

---

## 6. Phased Implementation Plan & Release Gates

### Phase 1 — Pure Append-Only `.chp` Pipeline & Pilot Views (`orders`, `order-detail`)
1. **Schema, Flow & Algebra:**
   - Add `:view.event/*` schema (all 8 normalized fields + `:view.event/id`) and route `"view.event"` to `:views` in `streams.cljc`.
   - Add `:commerce/views` (5th `:boundary :ingress` stream) and stateless `:commerce/view-publications` peer interpreter in `flow.cljc` and `docs/design/dao.commerce.md`.
   - Implement whole-event `compare-view-event` (using `dao.jing/canonical-compare` for `:origin` and `:id`) and pointwise max `⊕` in `view_algebra.cljc`, projecting `(:view-winners snap)` and `(:views snap)`.
2. **Interpreter, Cache & Thin Ingress (`src/cljc/dao/commerce/chp.cljc`):**
   - Implement canonical envelope minting/verification, causal cross-origin Lamport clock recovery & 53-bit range checks, incrementally bounded EDN `.chp` interpreter, two-stage validator, JS+HTML-safe typed action/route lowerer, `[execution-abi addr]` LRU cache, `:view-winners`-driven readiness with `(:event-id, execution-abi)` install recheck, and pure `{:hiccup :diagnostics}` rendering with fixed `view-error-hiccup`.
   - Implement static `pilot-defaults-manifest` (`:tier 0`, `:clock (:version manifest)`) with verified-recovery deduplication in `store/create-store`.
   - Wire `GET /admin/chp/status`, thin authenticated `POST /admin/chp/publish`, bounded shutdown drain, and `bb chp:sync` (minting envelopes once before retryable delivery).
3. **Pilot Views:** move customer `orders` and `order-detail` into `resources/views/orders.chp` and `resources/views/order-detail.chp`.
4. **Phase 1 Verification Matrix (`test/dao/commerce/main_test.clj`):**
   - **Retry & causality:** `lost reply to publish A -> withdrawal W -> retry exact envelope A` keeps `W` selected; deliberate republication mints new envelope with higher clock and wins; `origin B withdraws at clock 40 -> restart origin A (prior max 4) -> A publishes` mints `clock >= 41` and wins; out-of-range/negative clock rejected.
   - **Semilattice convergence & storage:** disconnected concurrent authors, equal-clock ties (`:withdraw` beats `:publish`, portable `canonical-compare` tie-break on `:origin`/`:id`), duplicate envelopes with different local `(eid, t)` coordinates, `"view.event"` recovery routing, permutation invariance, and one logical audit event per `:view.event/id` sorted by `compare-view-event`.
   - **Baselines & upgrades:** unchanged restart writes **0 new transactions**; package `v1 -> v2` with no authored event upgrades to `v2`; package `v1 -> v2` after an authored `:tier 1` withdrawal keeps the view withdrawn.
   - **Readiness & late blobs:** missing blob renders fixed `view-error-hiccup` on both cold and warm peers; same-address republication updates active `:event-id`; withdrawal overtaking preparation never revives the view; output byte overflow yields one complete fallback projection.
   - **Trust, action safety & object auth:** unauthorized origin or `:tier 0` spoofing rejected; quotes, backslashes, and HTML-entity arguments survive HTML parsing and Datastar evaluation; invalid routes, outbound `https://`/`javascript:` URLs, raw `on*`/`data-on:*` attributes, and undeclared actions rejected; foreign customer `:order` ID refused through normal `POST /k/<token>`.
   - **Bounds, purity & shutdown:** deeply nested EDN rejected during parsing; warm, LRU-evicted, and restarted owners render identical HTML; `{:hiccup :diagnostics}` stays internal; client disconnect before and after append neither retracts an appended event nor hangs bounded shutdown.

### Phase 2 — Queryable `yin.vm` Datom Lowering, Remaining Views & 4-Host Parity Gate
1. Lower `.chp` templates into `yin.vm` datoms indexed through `:commerce/space-indexer` so static allowlist checks and schema-to-UI impact analysis run as `dao.space.query` Datalog rules.
2. Migrate remaining storefront and admin views to `resources/views/*.chp`, add `bb chp:watch`, and optionally add explicit reprojection for idle SSE tabs.
3. **4-Host Release Gate:** run identical canonical-address, event-fold, compile, budget-exhaustion, escaping, and HTML output fixtures on **CLJ, CLJS, CLJD, and Jolt**.

### Phase 3 — Atomic UI Releases & Multi-Peer DHT Adoption
1. **Atomic UI Releases:** co-version `shop-program` / `admin-program` `yin.vm` datom graphs with `.chp` views under one immutable `:ui/release` manifest referenced by one `:view.event/*` publication.
2. **Multi-Peer DHT Adoption:** transfer authorized event envelopes and independently fetch/verify referenced blobs in `dao.jing`, testing opposite arrival orders, delayed blobs, withdrawals overtaking fetches, and eventual convergence across live peers.
