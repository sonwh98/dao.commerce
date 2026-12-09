# `dao.commerce` — Stream Topology, Confirmation Provenance, and `ikota` View Composition

Status: agreed design target (extracted from `datom.world/docs/design/dao.stream.flow.md`).
This document specifies the `dao.commerce` application composition, its atomic
transaction and confirmation-provenance interpreters, its manifest-closure DHT
replication pipeline, and its algebraic `ikota` view composition (`stigmergy.ikota.merge`)
built on top of the payload-agnostic `dao.stream.flow` substrate.

## Purpose & Substrate Boundary

`dao.commerce` is an application composed of independent guest (`yin.vm`) and
host-seam interpreters wired over `dao.stream` media via `dao.stream.flow`
(v1). `dao.stream.flow` itself remains payload-agnostic and knows nothing
of commerce entities, `dao.space` manifests, DHT replication events, or `ikota`
view schemas; all domain semantics live in the interpreters specified here.

Governing `datom.world` contracts:
- `dao.stream.md` — passive stream substrate, cursors, surfaces, and retention
- `dao.stream.flow.md` — declarative topology DSL, normalization, `boot!`,
  `step!`, `ready-ports`, and close authority
- `datom.world.abi.md` §3 — custody across encoding boundaries
- `dao.space.transactor.md`, `dao.space.index.as-observer.md` §4.2,
  `dao.space.store`, and `dao.space.dht`

## Atomic Domain Mutations, Entity-ID Hydration, and Retry Responses

The `dao.commerce` composition binds one `dao.space.transactor` to
`:commerce/tx-log` through the `:tx` output port of `:tx/commit`
(`:seam-owned-out #{:tx}`, requiring raw T1 `{:dao.space/transaction {:t :datoms}}`
values). Because `:storage/indexer` observes `:commerce/tx-log` independently
(`dao.space.index.as-observer.md` §5), `:tx/commit` either supplies a local
intake writer or uses an observer-mode transactor constructor without a
redundant `publish!` pool (note: `dao.space.transactor/create!` T16 currently
requires a non-empty `:intake-pool` until relaxed for observer-driven
compositions). Its `transactor/transact!` call is the sole append on `:tx`,
returning `:write-results {:tx receipt}` while staging retry/rejection
emissions onto `:retries` and `:rejects`.

Each command carries an application-scoped `:tx/correlation-id` and canonical
`:tx/command-hash`. In a single T1 transaction, `:tx/commit` writes both the
domain datoms and an immutable receipt entity:

```edn
[{:db/id 901 :tx/correlation-id "cid-1001"
  :tx/command-hash "example-command-digest" :tx/outcome :committed}]
```

Because `dao.space.transactor` allocates `:t` (`derive-next-t`) while requiring
caller-supplied positive `:db/id`s (`transactor.cljc:68-69`, T10), startup
hydration from `dao.space.store/open` recovery datoms **must reconstruct three
projections before admitting live commands**:
1. The correlation table (`correlation-id -> {:command-hash :t :outcome}`).
2. The transaction-time watermark `next-t` (seeded by replaying recovered datoms
   grouped by original `:t` into the fresh `memory-log` prior to mounting the
   transactor).
3. **The entity-ID allocator `next-eid`** (`max(datom/first-user-id, 1 + max user entity id across e, declared-ref v, and m)`),
   ensuring post-restart receipt and domain entities never reuse an earlier
   transaction's `:db/id`.

| Condition | Owner action and observable response |
| --- | --- |
| New ID, valid mutation | Allocate fresh `:db/id`(s) from `next-eid` and call `transact!` once. On `:ok`, advance `next-eid` and install fingerprint, outcome, and `:t` before yielding. `:tx/confirm-accepted` emits `:witness/accepted` from `:commerce/tx-log`. |
| ID already committed, same fingerprint | Emit lookup `{:tx/correlation-id cid :t t_orig}` on `:shop/retries`; `:tx/confirm-durable` answers on `:shop/confirms`. Neither `next-t` nor `next-eid` advances. |
| ID reused with different fingerprint, or validation fails | Emit rejection on `:rejects` (`:shop/confirms`), consuming neither `next-t` nor `next-eid`. |
| Append refused or failed | Install table entry and advance `next-eid` only on `:dao.stream/ok`. An uncertain result suspends admission until the log is reconciled. |

## Confirmation Provenance, `ready-ports` Backpressure, and Manifest-Closure DHT Replication

1. **Accepted and durable witnesses**: `:tx/confirm-accepted` extracts
   `:tx/correlation-id` and `:tx/outcome` from T1 datoms on `:commerce/tx-log`.
   `:storage/jing-verify` materializes blobs from `:jing-intake`, runs
   `index/verify-candidate` through the durable read path over all four B-tree
   roots and leaves, promotes `HEAD` via `:head-fn` in publication order, and
   emits `{:dao.stream.flow/manifest-address m :verified-outcomes {cid {:t n :outcome :committed}}}`
   on `:storage/verified-checkpoints`. `:max-t` alone proves no individual
   membership.
2. **Per-port candidate pausing via `ready-ports`**: `:storage/jing-verify`
   holds at most one pending candidate `M` (FIFO capacity one). While `M` is
   pending verification or `HEAD` promotion, its `ready-ports(seam-state)`
   returns `#{:intake}`—**excluding `:candidates` so the topology scheduler
   pauses the `:candidates` cursor before `M2`** while continuing to drain
   `:jing-intake` blobs within its `:declaration-order` quantum. Once `M`'s
   `HEAD` promotion and verified record are staged, `ready-ports` restores
   `#{:intake :candidates}`.
3. **Manifest-closure DHT replication (no shared put-window, no 1-blob false
   acknowledgement)**: Per `dao.space.dht` (`dht.cljc:559-564`, `675-712`),
   `dht/announce!` closes only the addresses written through `(dht/store node)`
   since the prior announcement and reports `:result :acknowledged` whenever
   `(= (:sent pub) (:blobs pub))`. Sharing a live `dht` node with
   `:storage/jing-verify` would both violate the no-backdoors invariant and mix
   `M2`'s intake blobs into `M1`'s window while `M1` awaits verification;
   conversely, announcing `M1` on a separate `dht` node without admitting its
   tree blobs would set `:blobs 1` (manifest only) and emit a **false
   `:result :acknowledged`**. `:storage/dht-announce` therefore owns its `dht`
   node exclusively and, for each verified checkpoint `m` on
   `:storage/verified-checkpoints`, walks `m`'s complete reachable B-tree blob
   closure (`manifest` + all four index roots and leaves) from the verified
   immutable content store, admits every reachable blob into `(dht/store node)`,
   calls `(dht/announce! node m)`, and steps the node to emit
   `{:dao.space.dht/event :published|:republished :manifest m :result ...}` onto
   `:dht/publications`.
4. **Replication witness join**: `:tx/confirm-replicated` joins
   `:storage/verified-checkpoints` (`:dao.stream.flow/manifest-address`) and
   `:dht/publications` (`:manifest`) in either arrival order, emitting
   `:witness/replicated` once per `(manifest, cid)` when
   `(:dao.space.dht/event report)` is `:published` or `:republished` and
   `(= :acknowledged (:result report))`.

## Portable `ikota` Component References and Algebraic View Merge Laws (`⊕` in `stigmergy.ikota.merge`)

### Portable Component References Across Encoding Boundaries

Per `datom.world.abi.md` §3, live host functions and closures **never** cross a
stream encoding boundary or appear in inert topology documents. In view
streams, an `ikota` component invocation is a **portable component reference**:

```edn
{:component/ref   :dao.commerce.views/catalog-grid
 :component/props {:products [:bread] :stock {:bread 2}}}
```

or an allowlisted content-addressed `dao.jing` Universal AST reference:

```edn
{:component/address :segment/blake3-9f86d0...
 :component/props   {:discount 0.1}}
```

The `ikota` boundary seam (`:edge/ikota-html` on server or `:edge/ikota-dom` in
browser—planned in slice `ikota-view-seams`) resolves `:component/ref` against
its explicit host-supplied `:component-set` map, and admits `:component/address`
**only** if that segment address appears in its explicit
`:allowed-component-addresses #{...}` allowlist (pre-lowered from `:code-store`
at `boot!` and evaluated under a bounded `:yin/budget`; un-allowlisted
addresses never compile or execute untrusted code and instead emit a
diagnostic). It constructs the live Reagent-style `[component-fn props]` vector
locally inside its host process and invokes `ikota/hiccup->html-str` or
`ikota/hiccup->dom`.

### Algebraic View Merge Laws (`stigmergy.ikota.merge`)

Algebraic view composition lives in a pure library (`stigmergy.ikota.merge`)
invoked by ordinary guest fold functions (passing the slot schema as plain
`:init` data, e.g., `{:slots {} :schema {:slot/promo :lww-slot}}`). Every merge
law is **associative**, **commutative**, and **idempotent** under reordering,
repeated delivery, and conflicting deltas.

**Canonical CBOR admission normalization**: On admission to `fold-fragment`,
every incoming fragment value is normalized into `dao.jing.cbor`'s canonical
value domain (`cbor/decode-snapshot` of `cbor/encode`, rejecting unencodable
values as data defects). This eliminates cross-host numeric carrier divergence
(such as CLJS `1.5` vs `Float64(1.5)` or JVM `Float` vs `Double`) before either
`:event-sum-map` set union (`=`) or `:lww-slot` tie-breaking runs.

1. **`:lww-slot` (Last-Writer-Wins Register with Tombstone Precedence)**
   - Canonicalized entry shape:
     `{:t <non-neg-int>, :writer <string>, :op :assert|:retract, :component <portable-ref-or-nil>}`
   - Total order `prefer(a, b)` for two canonicalized entries targeting the same
     slot key:
     1. Higher `:t` wins (`(> (:t a) (:t b))`).
     2. On **tied `:t`**: `:retract` (tombstone) beats `:assert`.
     3. On **tied `:t` and equal `:op`**: lexicographically greater `:writer`
        wins.
     4. On **tied `:t`, `:op`, and `:writer`**: greater canonical CBOR bytes
        (`dao.jing.cbor/encoded-compare`) wins.
     Because entries are canonicalized into `dao.jing.cbor`'s value domain at
     admission, `(= 0 (cbor/encoded-compare a b))` implies structural carrier
     equivalence on every host, making `prefer` strict and idempotent.
   - **Tombstone retention**: Retracted slots remain in state with
     `:op :retract` (omitted by the root `ikota` shell) so a late-arriving
     older `:assert` with smaller `:t` cannot resurrect a deleted slot.

2. **`:event-sum-map` (Convergent Conflict-Preserving Event Counter)**
   - Producers emit **delta fragments** containing only newly observed
     `<event-id>` entries (not the full accumulated map on each tick). Each
     `<event-id>` maps to a join-semilattice value:
     - Clean: `{:status :ok :delta <int>}`
     - Conflicting: `{:status :conflict :deltas #{<int> ...}}`
   - **Merge law** for `(a, b)` on the same `<event-id>`:
     - Identical clean deltas (`(= d1 d2)`) → `{:status :ok :delta d1}`
       (idempotent).
     - Distinct deltas (`(not= d1 d2)`) or either side `:conflict` →
       `{:status :conflict :deltas (clojure.set/union (deltas-of a) (deltas-of b))}`.
   - **Projection**:
     - Clean `:ok` events sum into `:qty` (clamped `(max 0 sum)`).
     - Conflicting events contribute `0` to `:qty` and surface deterministically
       under `:conflicts {<event-id> #{d1 d2 ...}}` for UI/diagnostic display.

3. **`:keyed-collection` (LWW-Element-Map of Entities)**
   - Maps `<entity-id>` to a canonicalized `:lww-slot` entry (carrying
     `:sort-key` and `:component`), merging pointwise by `<entity-id>`,
     retaining tombstones, and sorting non-retracted entries by
     `[:sort-key :entity-id]` in the root `ikota` shell.

### Worked Merge Examples

#### A. Tied Versions, Tombstone, Delta Emissions, and Repeated Delivery

Delta fragments on `:view/fragments`:
- `e0`: `{:stock/sourdough {:events {"seed-1" {:status :ok :delta 12}}}}`
- `e1`: `{:slot/promo {:t 10 :writer "promo-a" :op :assert  :component {:component/ref :views/promo-10}}}`
- `e2`: `{:slot/promo {:t 10 :writer "promo-b" :op :retract :component nil}}`
- `e3`: `{:slot/promo {:t 9  :writer "promo-z" :op :assert  :component {:component/ref :views/promo-old}}}`
- `e4`: `{:stock/sourdough {:events {"ord-1001" {:status :ok :delta -2}}}}`

Both **Order A** `[e0, e1, e2, e3, e4, e4, e1]` and **Order B**
`[e4, e3, e2, e1, e0]` converge to the identical state:
- `:slot/promo` = `{:t 10 :writer "promo-b" :op :retract :component nil}` (not
  rendered; `:retract` beats `:assert` at tied `t = 10`, and `t = 10 > t = 9`
  blocks resurrection by late `e3`).
- `:stock/sourdough` = `{"seed-1" {:status :ok :delta 12}, "ord-1001" {:status :ok :delta -2}}`
  → projected `{:qty 10 :conflicts {}}` (repeated `e4` is idempotent).

#### B. Conflicting Event Deltas vs. Identical Duplicate

Starting from `{"seed-1" {:status :ok :delta 12}}`:
- **Identical duplicate** `["inv-7" -2]` followed by `["inv-7" -2]`:
  `{:status :ok :delta -2}` → projected `{:qty 10 :conflicts {}}`.
- **Conflicting deltas — Order A** (`["inv-7" -2]` then `["inv-7" -5]`):
  `"inv-7"` → `{:status :conflict :deltas #{-5 -2}}` → projected
  `{:qty 12 :conflicts {"inv-7" #{-5 -2}}}`.
- **Conflicting deltas — Order B** (`["inv-7" -5]` then `["inv-7" -2]`):
  `"inv-7"` → `{:status :conflict :deltas #{-5 -2}}` → projected
  `{:qty 12 :conflicts {"inv-7" #{-5 -2}}}`.

Both orders produce the exact same state and projection.

## `dao.commerce` Topology Composition

This composition wires HTTP ingress/egress seams, atomic transactions,
`dao.space` + `dao.jing` checkpoint verification, manifest-closure DHT
replication, and polyglot `ikota` views using `:process-local` publication:
- `:edge/http-ingress` (`:role :source`) and `:edge/http-egress` (`:role :sink`)
  explicitly own the HTTP boundary streams inside the topology so every
  `:mode :create` stream has both a declared producer and a declared consumer
  (when `dao.star` instead owns HTTP ingress/egress outside the topology, omit
  those two seams and declare `:dao.stream.flow/boundary :ingress` on
  `:http/in` and `:dao.stream.flow/boundary :egress` on `:http/sse` and
  `:shop/confirms`).
- `:auth/verify` performs synchronous local cryptographic token verification
  (e.g., JWT/HMAC signature + expiry over locally configured keys, zero network
  IO); remote token introspection would instead compose explicit request/result
  streams.
- Guest interpreters use content-addressed `:ast-address` references for
  cross-host portability (`:view/promo` illustrates ahead-of-time lowering from
  TypeScript via `yang.typescript`, or host-local `:file` compilation on Node/JVM).

```edn
{:dao.stream.flow/version 1
 :streams
 {;; Bounded ingress & command edges (evicted commands dropped -> client retry with same :tx/correlation-id)
  :http/in                      #dao/stream {:dao.stream/type :dao.stream/ringbuffer
                                             :dao.stream.ringbuffer/capacity 1024
                                             :dao.stream.flow/retention :evicting-command-with-reconcile}
  :shop/events                  #dao/stream {:dao.stream/type :dao.stream/ringbuffer
                                             :dao.stream.ringbuffer/capacity 256
                                             :dao.stream.flow/retention :evicting-command-with-reconcile}
  :shop/effects                 #dao/stream {:dao.stream/type :dao.stream/ringbuffer
                                             :dao.stream.ringbuffer/capacity 256
                                             :dao.stream.flow/retention :evicting-command-with-reconcile}

  ;; Single authoritative atomic transaction stream (complete retention; T1 {:dao.space/transaction {:t :datoms}})
  :commerce/tx-log              #dao/stream {:dao.stream/type :dao.stream/memory-log}

  ;; Complete-retention retry & receipt logs (process lifetime; durable state reconciled via HEAD on restart)
  :shop/retries                 #dao/stream {:dao.stream/type :dao.stream/memory-log}
  :shop/confirms                #dao/stream {:dao.stream/type :dao.stream/memory-log}

  ;; Durable dao.space + dao.jing + verification + per-manifest DHT publication logs (complete retention)
  :jing-intake                  #dao/stream {:dao.stream/type :dao.stream/memory-log}
  :storage/candidates           #dao/stream {:dao.stream/type :dao.stream/memory-log}
  :storage/verified-checkpoints #dao/stream {:dao.stream/type :dao.stream/memory-log}
  :dht/publications             #dao/stream {:dao.stream/type :dao.stream/memory-log}

  ;; Incremental delta view fragments require complete retention
  :view/fragments               #dao/stream {:dao.stream/type :dao.stream/memory-log}

  ;; Downstream self-contained snapshot / rendered frame streams
  :view/storefront              #dao/stream {:dao.stream/type :dao.stream/ringbuffer
                                             :dao.stream.ringbuffer/capacity 64
                                             :dao.stream.flow/retention :evicting-snapshot}
  :view/html                    #dao/stream {:dao.stream/type :dao.stream/ringbuffer
                                             :dao.stream.ringbuffer/capacity 64
                                             :dao.stream.flow/retention :evicting-snapshot}
  :http/sse                     #dao/stream {:dao.stream/type :dao.stream/ringbuffer
                                             :dao.stream.ringbuffer/capacity 256
                                             :dao.stream.flow/retention :evicting-snapshot}}

 :interpreters
 [;; 1. Zero-input HTTP source -> decode -> local JWT/HMAC auth -> deduplicating atomic transactor
  (-> {:id :edge/http-ingress
       :exec {:kind :host :seam :http/ingress-source}}
      #dao/stream :http/in
      {:id :edge/decode :gap-policy :reconcile
       :exec {:kind :host :seam :http/decode-request}}
      #dao/stream :shop/events
      {:id :auth/verify :gap-policy :reconcile
       :exec {:kind :host :seam :dao.commerce/verify-local-jwt}}
      #dao/stream :shop/effects
      {:id :tx/commit :gap-policy :reconcile
       :exec {:kind :host :seam :dao.commerce/transact-atomic}}
      [#dao/stream {:dao.stream.flow/ref :commerce/tx-log :dao.stream.flow/port :tx}
       #dao/stream {:dao.stream.flow/ref :shop/retries    :dao.stream.flow/port :retries}
       #dao/stream {:dao.stream.flow/ref :shop/confirms   :dao.stream.flow/port :rejects}])

  ;; 2a. Accepted witness (extracts :tx/correlation-id + :tx/outcome :committed from :datoms)
  (-> #dao/stream :commerce/tx-log
      {:id :tx/confirm-accepted :gap-policy :halt
       :exec {:kind :yang :mode :fold
              :source {:ast-address :segment/blake3-confirm-ast}
              :entry :accepted-witness
              :init {}}}
      #dao/stream :shop/confirms)

  ;; 2b. Durable dao.space + dao.jing + verify-candidate + HEAD commit -> named-tx durable witness
  (-> #dao/stream :commerce/tx-log
      {:id :storage/indexer :gap-policy :halt
       :exec {:kind :host :seam :dao.space/indexer
              :config {:mode :dht}}}
      [#dao/stream {:dao.stream.flow/ref :jing-intake        :dao.stream.flow/port :intake}
       #dao/stream {:dao.stream.flow/ref :storage/candidates :dao.stream.flow/port :candidates}])

  (-> [#dao/stream {:dao.stream.flow/ref :jing-intake        :dao.stream.flow/port :intake     :dao.stream.flow/gap-policy :halt}
       #dao/stream {:dao.stream.flow/ref :storage/candidates :dao.stream.flow/port :candidates :dao.stream.flow/gap-policy :halt}]
      {:id :storage/jing-verify :fan-in-order :declaration-order
       :exec {:kind :host :seam :dao.jing/materialize-verify-and-commit-head
              :config {:store :commerce/store}}}
      #dao/stream :storage/verified-checkpoints)

  (-> [#dao/stream {:dao.stream.flow/ref :storage/verified-checkpoints :dao.stream.flow/port :verified}
       #dao/stream {:dao.stream.flow/ref :shop/retries                 :dao.stream.flow/port :retry}]
      {:id :tx/confirm-durable :fan-in-order :round-robin :gap-policy :halt
       :exec {:kind :yang :mode :fold
              :source {:ast-address :segment/blake3-confirm-ast}
              :entry :durable-witness
              :init {}}}
      #dao/stream :shop/confirms)

  ;; 2c. Manifest-closure DHT announce -> per-manifest replicated witness (:published and :republished)
  (-> #dao/stream :storage/verified-checkpoints
      {:id :storage/dht-announce :gap-policy :halt
       :exec {:kind :host :seam :dao.space.dht/walk-closure-announce-and-step
              :config {:store :commerce/store}}}
      #dao/stream :dht/publications)

  (-> [#dao/stream {:dao.stream.flow/ref :storage/verified-checkpoints :dao.stream.flow/port :verified}
       #dao/stream {:dao.stream.flow/ref :dht/publications             :dao.stream.flow/port :report}]
      {:id :tx/confirm-replicated :fan-in-order :round-robin :gap-policy :halt
       :exec {:kind :yang :mode :fold
              :source {:ast-address :segment/blake3-confirm-ast}
              :entry :replicated-witness
              :init {:manifests {}}}}
      #dao/stream :shop/confirms)

  ;; 3. Parallel polyglot view interpreters -> portable ikota delta fragments
  (-> #dao/stream :commerce/tx-log
      {:id :view/catalog :gap-policy :halt
       :exec {:kind :yang :mode :fold-project
              :source {:ast-address :segment/blake3-catalog-ast}
              :entry :fold-tx
              :project :project-fragment
              :init {:products {} :stock {}}}}
      #dao/stream :view/fragments)

  (-> #dao/stream :commerce/tx-log
      {:id :view/orders :gap-policy :halt
       :exec {:kind :yang :mode :fold-project
              :source {:ast-address :segment/blake3-orders-ast}
              :entry :fold-tx
              :project :project-fragment
              :init {:orders {}}}}
      #dao/stream :view/fragments)

  ;; Lowered from src/ts/promo_view.ts via yang.typescript into Universal AST
  (-> #dao/stream :commerce/tx-log
      {:id :view/promo :gap-policy :halt
       :exec {:kind :yang :mode :fold-project
              :source {:ast-address :segment/blake3-promo-ts-ast}
              :entry :foldPromoTx
              :project :projectPromoFragment
              :init {:baskets {}}}}
      #dao/stream :view/fragments)

  ;; 4. Commutative/associative composition -> ikota render -> Datastar SSE -> HTTP egress sink
  (-> #dao/stream :view/fragments
      {:id :view/compose :gap-policy :halt
       :exec {:kind :yang :mode :fold-project
              :source {:ast-address :segment/blake3-compose-ast}
              :entry :fold-fragment
              :project :project-root
              :init {:slots {}
                     :schema {:slot/promo :lww-slot
                              :stock/sourdough :event-sum-map}}}}
      #dao/stream :view/storefront
      ;; Planned host seam (slice ikota-view-seams; returns :unsupported-host-seam until implemented)
      {:id :edge/ikota-html :gap-policy :adopt
       :exec {:kind :host :seam :stigmergy.ikota/hiccup->html-str
              :config {:component-set :dao.commerce/storefront
                       :allowed-component-addresses #{}}}}
      #dao/stream :view/html
      {:id :edge/sse-frame :gap-policy :adopt
       :exec {:kind :yang :mode :stateless
              :source {:ast-address :segment/blake3-sse-ast}
              :entry :wrap-patch}}
      #dao/stream :http/sse)

  ;; 5. HTTP egress sink delivering SSE patches and command receipts/rejections
  (-> [#dao/stream {:dao.stream.flow/ref :http/sse      :dao.stream.flow/port :sse      :dao.stream.flow/gap-policy :adopt}
       #dao/stream {:dao.stream.flow/ref :shop/confirms :dao.stream.flow/port :confirms :dao.stream.flow/gap-policy :halt}]
      {:id :edge/http-egress :fan-in-order :round-robin
       :exec {:kind :host :seam :http/egress-sink}})]}
```

## Operational Walkthroughs

### 1. Lost Receipt, Candidate Port Pausing, Entity-ID Hydration, and Restart

1. `:tx/commit` accepts command `X` at `:t = 5` (allocating receipt `:db/id 901`
   from `next-eid`) and installs its fingerprint and `:t`. Suppose the live
   accepted receipt is missed by the caller; an idempotent retry carrying `X`'s
   `:tx/correlation-id` emits a lookup on `:shop/retries`, and
   `:tx/confirm-durable` answers `:witness/accepted` at `:t = 5` with zero new
   transactions or entity IDs allocated. Reusing `X`'s correlation ID with a
   different command hash emits a rejection on `:rejects`.
2. `:storage/indexer` stages `33` blobs on `:jing-intake` and candidate `M` on
   `:storage/candidates`, followed later by `M2`. Under `:declaration-order`
   (32-event `:intake` quantum), `M` arrives while blob `33` is still queued.
   `:storage/jing-verify` places `M` in its single pending slot and returns
   `ready-ports -> #{:intake}`—**pausing the `:candidates` cursor before `M2`**
   while continuing to drain `:jing-intake`. If the process dies before `M`
   promotes `HEAD`, recovery opens the previous `HEAD`, so `X` can be admitted
   cleanly on retry.
3. Once blob `33` materializes, `:storage/jing-verify` verifies all four roots
   and leaves of `M`, promotes `HEAD`, stages `M`'s verified outcomes, and
   restores `ready-ports -> #{:intake :candidates}` to admit `M2`. If death
   occurs right after `HEAD` promotion and before receipt delivery, startup
   hydration opens `M`, replays its datoms grouped by `:t` into the fresh
   `memory-log`, reconstructs `next-t`, **reconstructs `next-eid >= 902`** (so
   no post-restart receipt collides with `:db/id 901`), and seeds `M`'s
   verified outcomes. A subsequent retry for `X` returns `:witness/durable` at
   `:t = 5`.
4. If the indexer rejects batch `5` for `Y` and admits batch `6` for `Z`, the
   verified manifest at `max-t = 6` proves `Z` by its receipt datoms while `Y`
   has no durable witness (`:max-t` alone never proves membership).

### 2. Manifest-Closure DHT Replication, Repair, and Restart

Verified checkpoint `M1` contains `X` across `14` B-tree/manifest blobs.
`:storage/dht-announce` walks `M1`'s full `14`-blob closure from the verified
content store into `(dht/store node)` and calls `(dht/announce! node M1)` (so
`:blobs` is `14`, never `1`). An initial `:partial` report (`< 14` blobs sent)
emits no `:witness/replicated`. If `M2`'s full `:acknowledged` report arrives on
`:dht/publications` before `M2`'s verified checkpoint record reaches
`:tx/confirm-replicated`, the join retains it and emits `M2/Y` once both arrive.
When DHT repair later completes `M1` (`:dao.space.dht/event :republished`,
`:result :acknowledged`), `:tx/confirm-replicated` emits `M1/X` once; duplicate
reports are idempotent. Across process death, `HEAD` re-establishes
`:witness/durable`, while `:witness/replicated` awaits a fresh acknowledged
publication in the new run.

## Open Decisions & Conformance Tests

- **`dao.star` boundary mode**: When `dao.star` replaces `:edge/http-ingress`
  and `:edge/http-egress`, `:http/in` declares `:dao.stream.flow/boundary :ingress`
  and `:http/sse` + `:shop/confirms` declare `:dao.stream.flow/boundary :egress`.
- **DHT witness scope**: `:witness/replicated` is process-lifetime scoped,
  joining verified checkpoints to `:dht/publications` reports (`:published` /
  `:republished` with `:result :acknowledged`) over full manifest closures.
- **Conformance tests**:
  1. **Commerce & `ready-ports`**: Hold `M` pending across the 32-event `:intake`
     quantum with `M2` queued; verify `ready-ports -> #{:intake}` pauses
     `:candidates` before `M2`, post-restart hydration recovers `next-t`,
     correlation table, and `next-eid` (no `:db/id` reuse), and
     `:storage/dht-announce` walks the full reachable B-tree + manifest closure
     so a manifest-only put never yields a false `:result :acknowledged`.
  2. **Algebraic view laws (`stigmergy.ikota.merge`)**: Property-test
     associativity, commutativity, and idempotence across `:lww-slot`,
     `:event-sum-map` (delta fragments + conflicting deltas), and
     `:keyed-collection` with mixed host numeric carriers (`1.5` vs
     `Float64(1.5)`, `Float` vs `Double`) normalized via `dao.jing.cbor` at
     admission.
  3. **`ikota` custody**: Verify `:component/ref` and `:component/address`
     survive CBOR/EDN encoding and `:component/address` enforces
     `:allowed-component-addresses` and `:yin/budget` inside the `ikota` seam.
