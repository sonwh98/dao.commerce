# `dao.commerce` — Stream Topology, Storage Verification, and Algebraic View Composition

Status: reconciled with landed `dao.stream.flow` v1 and `dao.stream.literal` (`datomworld` `5fa4e2b3` / `22eb0ab1`).
This document separates the **deployed `dao.stream.flow` v1 topology** running in `src/cljc/dao/commerce/flow.cljc` from **planned / future extensions** (atomic correlation-ID checkout, per-correlation witnesses, explicit candidate admission/acknowledgement, and opt-in `dao.stream.flow.durable.md` controls).

## Purpose & Substrate Boundary

`dao.commerce` is composed of independent peer interpreters wired over `dao.stream` media via `dao.stream.flow` (v1). `dao.stream.flow` itself remains payload-agnostic and knows nothing of commerce entities, `dao.space` manifests, DHT replication events, or `ikota` view schemas; all domain semantics live in the `dao.commerce` interpreters.

Governing `datom.world` contracts:
- `docs/design/dao.stream.md` — passive stream substrate, cursors, surfaces, and retention
- `docs/design/dao.stream.literal.md` — `#dao/stream` tagged literal and `dao.stream.literal/readers`
- `docs/design/dao.stream.flow.md` — landed v1 declarative topology DSL, `normalize`, `validate-ir`, `boot!`, `step!`, and `close!`
- `docs/design/dao.stream.flow.durable.md` — future opt-in durable extensions (not implemented in v1)
- `docs/design/datom.world.abi.md` §3 — custody across encoding boundaries
- `dao.space.index`, `dao.space.store`, and `dao.space.dht`

## Implementation Status (Deployed v1 vs. Planned Extensions)

| Capability | Status in `dao.commerce` Today | Notes / Future Direction |
| --- | --- | --- |
| Declarative 10-stream / 6-interpreter `dao.stream.flow` v1 graph | **Implemented** (`src/cljc/dao/commerce/flow.cljc`) | Stream-bounded pipelines, `:boundary :ingress` / `:egress`, `:boundary-writers` settlement, qualified `:fn` / `:args`, `:result :control`. |
| Flow-minted fenced boundary writers & read-only domain stream inspection | **Implemented** (`flow.cljc`, `streams.cljc`) | Domain writes require Flow-minted `:boundary` writers; internal streams (`:commerce/jing-intake`, `:commerce/candidates`) stay private. |
| `:evicting-snapshot` egress gap adoption & resumable `close!` | **Implemented** (`flow.cljc`) | `drain-egress!` adopts `:dao.stream/gap` recovery cursors on `:commerce/view-state`; `close-flow!` fences first and keeps Jing/DHT open while `::flow/pending`. |
| Algebraic view composition (`⊕`) across parallel peer view interpreters | **Implemented** (`src/cljc/dao/commerce/view_algebra.cljc`) | `:lww-slot` (4-level total order, `:retract` beats `:assert` on tied `:t`), `:event-sum-map` (conflict-preserving), `:keyed-collection`, portable `:component/ref` descriptors. |
| HTTP boundary inside Flow (`:edge/http-ingress` / `:edge/http-egress`) | **Planned** (outside Flow today) | `dao.star` currently owns HTTP/SSE ingress & egress outside `dao.commerce.flow` (`src/cljc/dao/commerce/main.cljc`). |
| Atomic multi-stream checkout & `:tx/correlation-id` deduplication | **Planned** (not in v1) | `store/create-order!` and `store/buy-order!` currently append `:orders` and `:inventory` transactions sequentially. |
| Per-correlation-ID verified witnesses (`:witness/{accepted,durable,replicated}`) | **Planned** (not in v1) | `:commerce/jing-materializer` currently emits `{:manifest-address :max-t}` records after `dao.space.index/verify-candidate` and `HEAD` promotion. |
| Capacity-one candidate backpressure | **Planned** (no `ready-ports` in v1) | Landed `dao.stream.flow` v1 has no `ready-ports` scheduler hook. `:commerce/jing-materializer` buffers unverified candidates in a pending FIFO vector; capacity-one pacing would use explicit admission/acknowledgement streams or future `dao.stream.flow.durable.md` controls. |
| Opt-in durable flow control & checkpointing (`dao.stream.flow.durable.md`) | **Planned** (not in v1) | v1 uses `:replay-policy :process-local` with durable `dao.space` + `dao.jing` `HEAD` recovery on startup. |

---

## Deployed `dao.commerce` `dao.stream.flow` v1 Topology (Executable EDN)

The deployed topology below is a valid, inert `dao.stream.flow` v1 surface document. Parse it with `clojure.edn/read-string` (JVM) or `cljs.reader/read-string` (CLJS) passing `{:readers dao.stream.literal/readers}`, then run `dao.stream.flow/normalize` and `dao.stream.flow/validate-ir`.

> **Jolt portability note**: Per `dao.stream.flow.md`, on pinned Jolt builds where custom EDN tagged-literal reader dispatch is not yet wired into `read-string`, `src/cljc/dao/commerce/flow.cljc` constructs the exact same inert data structure programmatically with `dao.stream.literal/stream-literal` and `(list '-> ...)`. Both forms normalize to the identical canonical IR.

Retention & gap-policy mapping in `dao.stream.flow` v1:
- `:complete` (`:dao.stream/memory-log`, `:dao.stream/journal`) -> default `:gap-policy :halt`
- `:evicting-snapshot` (`:dao.stream/ringbuffer` snapshot egress) -> `:gap-policy :adopt`
- `:evicting-command-with-reconcile` (`:dao.stream/ringbuffer` command edge) -> `:gap-policy :reconcile`

```edn
;; dao.commerce.flow/v1-topology
{:dao.stream.flow/version 1
 :streams
 {;; 5 domain ingress streams (complete retention, Flow-minted fenceable :boundary writers + :boundary-writers settlement)
  :commerce/catalog        #dao/stream {:dao.stream/type :dao.stream/memory-log
                                        :dao.stream.flow/boundary :ingress}
  :commerce/inventory      #dao/stream {:dao.stream/type :dao.stream/memory-log
                                        :dao.stream.flow/boundary :ingress}
  :commerce/orders         #dao/stream {:dao.stream/type :dao.stream/memory-log
                                        :dao.stream.flow/boundary :ingress}
  :commerce/baskets        #dao/stream {:dao.stream/type :dao.stream/memory-log
                                        :dao.stream.flow/boundary :ingress}
  :commerce/views          #dao/stream {:dao.stream/type :dao.stream/memory-log
                                        :dao.stream.flow/boundary :ingress}

  ;; Internal complete-retention streams (private to the Flow runtime)
  :commerce/tx-log         #dao/stream {:dao.stream/type :dao.stream/memory-log}
  :commerce/jing-intake    #dao/stream {:dao.stream/type :dao.stream/memory-log}
  :commerce/candidates     #dao/stream {:dao.stream/type :dao.stream/memory-log}
  :commerce/view-fragments #dao/stream {:dao.stream/type :dao.stream/memory-log}

  ;; Egress boundary streams (Flow-minted releasable :boundary readers)
  :commerce/manifests      #dao/stream {:dao.stream/type :dao.stream/memory-log
                                        :dao.stream.flow/boundary :egress}
  :commerce/view-state     #dao/stream {:dao.stream/type :dao.stream/ringbuffer
                                        :dao.stream.ringbuffer/capacity 64
                                        :dao.stream.flow/retention :evicting-snapshot
                                        :dao.stream.flow/boundary :egress}}

 :interpreters
 [;; 1. Unify all 5 domain ingress streams onto one explicit :commerce/tx-log
  (-> [#dao/stream {:dao.stream.flow/ref :commerce/catalog   :dao.stream.flow/port :catalog}
       #dao/stream {:dao.stream.flow/ref :commerce/inventory :dao.stream.flow/port :inventory}
       #dao/stream {:dao.stream.flow/ref :commerce/orders    :dao.stream.flow/port :orders}
       #dao/stream {:dao.stream.flow/ref :commerce/baskets   :dao.stream.flow/port :baskets}
       #dao/stream {:dao.stream.flow/ref :commerce/views     :dao.stream.flow/port :views}]
      {:id :commerce/tx-router
       :fn dao.commerce.flow/route-tx
       :input :event
       :fan-in-order :round-robin}
      #dao/stream :commerce/tx-log)

  ;; 2. Storage peer branch: dao.space covered-tree indexer -> jing-intake + candidates -> jing-materializer -> manifests
  (-> #dao/stream :commerce/tx-log
      {:id :commerce/space-indexer
       :fn dao.commerce.flow/make-space-indexer
       :args []
       :reducer true
       :result :control}
      [#dao/stream {:dao.stream.flow/ref :commerce/jing-intake :dao.stream.flow/port :intake}
       #dao/stream {:dao.stream.flow/ref :commerce/candidates  :dao.stream.flow/port :candidates}]
      {:id :commerce/jing-materializer
       :fn dao.commerce.flow/make-jing-materializer
       :args []
       :reducer true
       :input :event
       :fan-in-order :declaration-order
       :result :control}
      #dao/stream :commerce/manifests)

  ;; 3a. Parallel Peer View Interpreter A: catalog & inventory -> algebraic fragments
  (-> #dao/stream :commerce/tx-log
      {:id :commerce/view-catalog
       :fn dao.commerce.flow/emit-catalog-fragment
       :result :control}
      #dao/stream :commerce/view-fragments)

  ;; 3b. Parallel Peer View Interpreter B: orders & baskets -> algebraic fragments
  (-> #dao/stream :commerce/tx-log
      {:id :commerce/view-orders
       :fn dao.commerce.flow/emit-orders-fragment
       :result :control}
      #dao/stream :commerce/view-fragments)

  ;; 3c. Parallel Peer View Interpreter C: .chp view events -> algebraic fragments
  (-> #dao/stream :commerce/tx-log
      {:id :commerce/view-publications
       :fn dao.commerce.flow/emit-view-fragment
       :result :control}
      #dao/stream :commerce/view-fragments)

  ;; 4. Commutative / associative / idempotent algebraic view composer (⊕) -> snapshot egress
  (-> #dao/stream :commerce/view-fragments
      {:id :commerce/view-compose
       :fn dao.commerce.flow/compose-view-fragment
       :reducer true
       :init {:algebra {:products {}
                        :inventory {}
                        :orders {}
                        :baskets {}
                        :slots {}
                        :view-events {}}
              :version 0}
       :result :control}
      #dao/stream :commerce/view-state)]}
```

### Host Boot, Stepping, Egress Draining, and Resumable Teardown (`src/cljc/dao/commerce/flow.cljc`)

1. **Boot (`boot-commerce-flow!`)**:
   - Normalizes and validates `commerce-topology` (`flow/normalize` -> `flow/validate-ir`).
   - Supplies `:boundary-writers` settlement logs for all 4 `:ingress` streams and a complete-retention `:lifecycle` log to `flow/boot!`.
   - Exposes Flow-minted `:boundary` writers under `:writers` and strictly read-only adapters (`IDaoStreamDescriptor` + `IDaoStreamReader` only) for domain stream inspection; internal streams (`:commerce/jing-intake`, `:commerce/candidates`, etc.) stay private.
2. **Bounded Stepping & Diagnostics (`step-flow-detailed!` / `step-flow!`)**:
   - Runs bounded `flow/step!` turns until quiescent (default 64 steps), collecting `:diagnostics`, `:busy?`, and budget exhaustion.
   - Drains `:commerce/manifests` (`:complete`) and `:commerce/view-state` (`:evicting-snapshot`) via `drain-egress!`:
     - `:dao.stream/ok`: consume value and advance cursor.
     - `:dao.stream/blocked` / `:dao.stream/end`: stop cleanly.
     - `:dao.stream/gap`: adopt `(:dao.stream/cursor r)` and continue on `:evicting-snapshot`; surface a fault on `:complete` streams.
     - `:dao.stream/transport-error` / `:dao.stream/refused` / other: surface loudly as a read fault.
3. **Resumable Teardown (`close-flow!`)**:
   - Calls `flow/close!` first to fence all `:ingress` boundary writers before recording settlement evidence.
   - Appends settlement evidence once per ingress stream, verifying every `stream/append!` returns `:dao.stream/ok` and tracking settled streams so retries never duplicate settlement records.
   - Releases egress readers and runs bounded `flow/close!` retries.
   - Releases backing `dao.jing` / `dao.space.dht` storage **only** once `flow/close!` returns `:dao.stream.flow/ok` (leaving storage open and intact if `flow/close!` returns `:dao.stream.flow/pending`).

---

## Portable `ikota` Component References and Algebraic View Merge Laws (`dao.commerce.view-algebra`)

### Portable Component References Across Encoding Boundaries

Per `datom.world.abi.md` §3, live host functions and closures **never** cross a stream encoding boundary or appear in inert topology documents. In view projections (`dao.commerce.view-algebra/project-view-state`), each product card carries a **portable component reference**:

```edn
{:component/ref   :dao.commerce.catalog-view/product-card
 :component/props {:slug "highland-country-sourdough" :stock 12}}
```

### Algebraic View Merge Laws (`src/cljc/dao/commerce/view_algebra.cljc`)

Every merge law in `dao.commerce.view-algebra` is **associative**, **commutative**, and **idempotent** under reordering, repeated delivery, and conflicting deltas:

1. **`:lww-slot` (Last-Writer-Wins Register with Tombstone Precedence)**
   - Entry shape: `{:t <non-neg-int>, :writer <string>, :op :assert|:retract, :value <val>}` (or `:component` for UI slots).
   - Strict 4-level total order (`compare-lww`):
     1. Higher `:t` wins.
     2. Tied `:t`: `:retract` beats `:assert`.
     3. Tied `:t` and `:op`: lexicographically greater `:writer` wins.
     4. Tied `:t`, `:op`, and `:writer`: greater canonical CBOR bytes (`dao.jing/canonical-compare`) wins.
   - Retracted entries remain as tombstones so late-arriving older assertions cannot resurrect deleted state.

2. **`:event-sum-map` (Convergent Conflict-Preserving Event Counter)**
   - Clean entry: `{:status :ok :delta <int>}`; conflicting entry: `{:status :conflict :deltas #{<int> ...}}`.
   - Identical duplicate deltas stay `{:status :ok :delta d}`; distinct deltas for the same `<event-id>` converge via set union to `{:status :conflict :deltas #{...}}`.
   - Projection sums clean `:ok` events into `:qty` (`(max 0 sum)`) and surfaces conflicting events under `:stock-conflicts` with 0 contribution to `:qty`.

3. **`:keyed-collection` (Pointwise `:lww-slot` Map)**
   - Merges `{k -> lww-entry}` pointwise by key via `merge-lww-slot`.

---

## Planned / Future Extensions (Not Implemented in v1)

The following design targets remain planned for future iterations and are **not** yet implemented in `dao.commerce` or `dao.stream.flow` v1:

1. **Atomic Multi-Stream Checkout & Correlation-ID Deduplication**:
   - Replacing sequential `:orders` + `:inventory` appends in `store/create-order!` and `store/buy-order!` with a single T1 transaction carrying `:tx/correlation-id` and `:tx/command-hash`, plus startup hydration of the correlation table, `next-t`, and `next-eid`.
2. **Per-Correlation-ID Witness Provenance (`:witness/{accepted,durable,replicated}`)**:
   - Extending `:commerce/jing-materializer` and a dedicated manifest-closure DHT announcer to emit per-correlation verified outcomes (`{:manifest-address m :verified-outcomes {cid {:t n :outcome :committed}}}`) and join them with `:dao.space.dht/event` (`:published` / `:republished`, `:result :acknowledged`) reports.
3. **Capacity-One Candidate Pacing**:
   - Because `dao.stream.flow` v1 has no `ready-ports` scheduler hook, `:commerce/jing-materializer` currently buffers pending candidates in a FIFO vector. Strict capacity-one candidate pacing would require explicit admission/acknowledgement streams between `:commerce/space-indexer` and `:commerce/jing-materializer` (or future opt-in controls in `dao.stream.flow.durable.md`).
4. **HTTP Boundary Inside Flow & Polyglot `yang` Guest Interpreters**:
   - Moving `dao.star` HTTP/SSE edges into Flow boundary seams and lowering view interpreters into content-addressed Universal ASTs (`:component/address` with allowlists and `:yin/budget`).
