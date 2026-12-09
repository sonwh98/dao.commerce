# AGENTS.md — Building `dao.star` Applications on `datom.world`

This project builds hypermedia web applications with **`dao.star`** on top of **`datom.world`** (`dao.stream`, `dao.stream.flow`, `dao.space`, `dao.jing`, `dao.lease`, `dao.await`, `yin.vm`). Follow these architectural foundations, invariants, stream-topology rules, and storage contracts strictly.

---

## 1. Core Philosophy & Foundational Axioms

- **Everything is data.**
- **Interpretation > abstraction.**
- **Explicit causality > implicit assumptions.**
- **Restrictions are a feature.**

### The Four Axioms
1. **Everything is a Stream**: Portable I/O and system data flow through append-only `dao.stream` media (`dao.stream.ringbuffer`, `dao.stream.memory-log`, etc.). Hosts may install explicit local functions for direct I/O, but portable side effects appear as stream emissions.
2. **Interpretation Creates Semantics**: Data is syntax; semantics emerge through interpreters observing streams. A stream has no privileged reader—multiple interpreters (`yin.vm`, `dao.space.index`, `dao.star.router`, `dao.lease`) may observe the same stream independently.
3. **Code and State are Datoms**: Code (Universal AST) and persistent facts are immutable datoms `[e a v t m]` (entity, attribute, value, transaction, metadata).
4. **Everything is a Continuation**: Computation is modeled as serializable, portable `yin.vm` continuations (`dao.await`) that park on streams and resume on input.

---

## 2. Non-Negotiable Invariants

1. **No hidden global state**: Do not store application state, cursors, or session tables in namespace-level global atoms. Construct and pass explicit state/handles at composition assembly.
2. **No implicit control flow**: Do not spawn hidden background threads, timers, or implicit event loops inside application logic. Time arrives only as explicit tick data (`dao.lease/tick`), and stream topologies advance only through explicit caller-stepped `dao.stream.flow/step!` ticks (`dao.commerce.flow/step-flow!`).
3. **No raw callbacks**: Every external event (HTTP request, socket close, timer tick) is deposited onto a stream; every outbound effect (`:http/head`, `:http/chunk`, `:http/end`) is appended to a stream. Host socket callbacks stay strictly below the `dao.stream.http` boundary.
4. **No shared mutable state**: In `dao.star` Mode 1, the browser holds zero business logic; UI is a pure projection of the parked continuation's state. State is never mutated across threads—each owner steps its own state.
5. **No layer collapsing**: Keep HTTP wire framing (`dao.stream.http.wire`), host socket edges (`dao.stream.http.{jolt,nio,jvm,node,dart}`), boundary correlation (`dao.stream.http`), routing (`dao.star.router`), leases (`dao.star.lease`), stream topology (`dao.stream.flow` / `dao.commerce.flow`), and application logic (`yin.vm` / `dao.await`) cleanly separated.
6. **No assumed graphs**: Declare stream-to-interpreter wiring explicitly as a validated `dao.stream.flow` bipartite graph (`dao.commerce.flow/commerce-topology`) and construct lineage, session, and domain graphs from immutable tuples/datoms—never from socket affinity, arrival order, or hidden maps.
7. **Unitarity (no information loss)**: Streams and datom logs are append-only. Never destroy history; derive views and indexes from immutable facts.

---

## 3. How `dao.star` Mode 1 Works

`dao.star` pairs `datom.world` streams + `yin.vm` continuations with **Datastar** (a stateless browser hypermedia renderer over SSE):

- **HTTP Boundary (`dao.stream.http`)**: Dumb pipe over two streams (`:ingress` and `:egress`). Deposits `:http/request`, `:http/ended`, `:http/closed` on ingress; reads `:http/head`, `:http/chunk`, `:http/end` from egress.
  - All host edges (`dao.stream.http.jolt`, `dao.stream.http.nio`, `dao.stream.http.jvm`, `dao.stream.http.node`, `dao.stream.http.dart`) share `listen!`:
    ```clojure
    (http-edge/listen! boundary {:host "127.0.0.1" :port 3000})
    ```
- **Composition (`dao.star.standalone/assemble`)**: Wires the `dao.star.router`, `dao.star.driver`, `dao.star.lease` judges, and `session-facts` complete-history log for single-owner Mode 1 execution.
- **Request Kinds**:
  - `GET /` (**begin**): Starts a fresh lineage, returns `text/html` carrying the root token and `data-init="@get('/s/<token>')"`.
  - `GET /s/<token>` (**subscribe**): Opens a long-lived SSE exchange; re-projects the current model without stepping the VM.
  - `POST /k/<token>` (**input**): Consumed by the current occurrence; steps the `dao.await` / `yin.vm` process, appends the successor lineage fact, and broadcasts SSE element/signal patches to open subscriptions. Stale tokens are one-shot and re-projected without re-running.
- **Signals**: Client signals arrive as immutable snapshots per request (`dao.star.signals/decode`). A signal is unverified client input—never authority and never shared state.
- **Programs**: Application logic is written as sequential `dao.await/go*` processes reading `in` via `(await/cursor in)` / `(await/<! cursor)` and emitting model values via `(await/>! out model)`. UI projection (`:project-fn`) is a pure function `(fn [token model] sse-string)`.

---

## 4. Stream Topology (`dao.stream.flow`) & Algebraic View Composition

Domain ingestion, indexing, content materialization, and read-model projection are declared as an explicit, pure `#dao/stream` bipartite graph in **`src/cljc/dao/commerce/flow.cljc`** (`commerce-topology`) and executed by **`dao.stream.flow`** (`flow/normalize` -> `flow/validate-ir` -> `flow/boot!`).

### Current `dao.commerce` Flow Graph (10 streams, 6 interpreters)
- **Ingress streams** (4 `:dao.stream/memory-log` boundary streams with fenceable boundary writers): `:commerce/catalog`, `:commerce/inventory`, `:commerce/orders`, `:commerce/baskets`.
- **Routing**: `:commerce/tx-router` (`route-tx`, round-robin fan-in) unifies all 4 domain ingress streams onto `:commerce/tx-log`.
- **Storage peer branch**: `:commerce/space-indexer` folds `:commerce/tx-log` batches through `dao.space.index` and emits blobs/candidates to `:commerce/jing-intake` and `:commerce/candidates` -> `:commerce/jing-materializer` materializes blobs via `dao.jing/materialize!`, verifies candidates via `dao.space.index/verify-candidate`, updates `HEAD`, announces to `dao.space.dht`, and emits verified manifests to `:commerce/manifests` (egress).
- **Algebraic view peer branch (`src/cljc/dao/commerce/view_algebra.cljc`)**:
  - Parallel stateless peer view interpreters `:commerce/view-catalog` (`emit-catalog-fragment`) and `:commerce/view-orders` (`emit-orders-fragment`) observe `:commerce/tx-log` and emit algebraic fragments onto `:commerce/view-fragments`.
  - `:commerce/view-compose` (`compose-view-fragment`) merges fragments via `view-algebra/compose-state` (`⊕`) and projects storefront snapshots (`view-algebra/project-view-state`) onto `:commerce/view-state` (`:dao.stream/ringbuffer`, `:evicting-snapshot` egress).
  - Merge laws (`:lww-slot` with 4-level total order and `:retract` precedence on tied `:t`, `:event-sum-map` with conflict preservation, and `:keyed-collection`) are **associative, commutative, and idempotent** across arrival orders and duplicate deliveries.

### Rules for Extending the Topology
- **No ad-hoc imperative wiring**: Add new domain pipelines, side-effect interpreters, or read-model projections as explicit `dao.stream.flow` streams and interpreters in `dao.commerce.flow/commerce-topology`—never manual cursor polling or hidden callbacks.
- **Keep view fragments algebraic**: New view interpreters should emit composable fragments (`dao.commerce.view-algebra`) rather than mutating a monolithic view state directly.
- **Explicit lifecycle**: Boot via `boot-commerce-flow!`, advance via bounded caller-stepped `step-flow!` (which runs `flow/step!` until quiescent, drains egress, and steps `dao.space.dht`), and tear down cleanly via `close-flow!` (ingress writer settlement -> egress reader close -> bounded `flow/close!` -> store close).

---

## 5. Storage Architecture: `dao.space` + `dao.jing`

All durable application data and domain queries MUST go through **`dao.space`** (immutable datoms, covered indexes via `dao.space.index`, transactions via `dao.space.transact`, Datalog queries via `dao.space.query/q`) backed by **`dao.jing`** content-addressed byte stores (`dao.jing/materialize!`, `dao.jing/get`, `dao.jing/close!`). `dao.commerce.store` acts as the facade over `dao.commerce.flow`, so writes append to the domain ingress streams and persistence flows through `:commerce/space-indexer` and `:commerce/jing-materializer`. See [`docs/dao.jing.users-guide.md`](./docs/dao.jing.users-guide.md) for the full dev/prod storage, multi-peer redundancy, and Datalog querying guide.

Select the `dao.jing` backend by environment mode at composition assembly (never hardcode a store inside handlers or business logic):

### Development Mode — `dao.jing.mem`
Use [`dao.jing.mem`](../datomworld/src/cljc/dao/jing/mem.cljc) for fast, ephemeral, zero-disk local development and tests:
- Construct with `(dao.jing.mem/create-content-mem)`.
- Returns a plain-data `dao.jing` byte-store handle (`:put-bytes-fn`, `:get-bytes-fn`, `:close-fn`).
- Thread-safe, content-addressed canonical CBOR snapshots in memory; nothing persists across restarts.
- Wire this handle into `dao.space.index` / `dao.space.transact` / `dao.space.query/q`.

### Production Mode — `dao.jing.dht` (via `dao.space.dht`)
Use [`dao.jing.dht`](../datomworld/src/cljc/dao/jing/dht.cljc) (composed through `dao.space.dht` and durable `dao.space.store`) for production persistence and peer replication:
- Compose a caller-stepped DHT node via `dao.space.dht/join` over a durable local `dao.jing.file` / `dao.space.store` directory (`:dir`, `:peers`, `:bind-host`, `:bind-port`, `:publish?`).
- Obtain the portable `dao.jing` byte-store handle via `(dao.space.dht/store node)` (or `dao.jing.dht/store-handle`) so `dao.space` transactions, indexes, and Datalog queries (`dao.space.dht/db`, `dao.space.dht/q`, `dao.space.query/q`) use the exact same store contract as dev mode.
- Advance the DHT node explicitly on the owner's turn with `(dao.space.dht/step node now-ms)` / `(dao.jing.dht/step state budget)`—never spawn hidden background threads or timers inside the store layer.
- Use `bb jing:peer` to run standalone storage peers and `bb dql` to inspect stored datoms via Datalog.

---

## 6. Client-Side Execution (`yin.vm.debruijn.register` in the Browser)

- **Write client logic in Clojure, not hand-written JS**: Put pure client state machines (such as login modal state and 15-minute idle auto-logout) in `src/cljc/dao/commerce/client_program.cljc` and compile them to **`yin.vm.debruijn.register`** bytecode (`yang.clojure/compile` -> `yin.vm.semantic.linearize/project` -> `yin.vm.semantic.layout/kernel-task`).
- **Thin ClojureScript Browser Host**: `src/cljs/dao/commerce/browser.cljs` boots the register VM in the browser, feeds DOM/timer/SDK events onto its `in` stream, and interprets emitted `out` effects (real Google OAuth 2.0, real Facebook Login, real Pera Wallet Connect, and Datastar `POST /k/<token>`).
- **Build Command**: Compile the browser bundle with:
  ```sh
  clojure -M:cljs -m shadow.cljs.devtools.cli release client
  ```
  Output: `resources/public/js/dao-commerce-client.js`.

---

## 7. Development & Build Commands (`bb.edn`)

- `bb run:jvm` / `bb run` — Run on JVM.
- `bb run:jolt` / `bb build:jolt` — Run / precompile on Jolt (Chez Scheme).
- `bb test` — Run the Clojure test suite (`dao.commerce.*`).
- `bb jing:peer --help` — Run a standalone `dao.jing.dht` storage peer.
- `bb dql --help` — Run Datalog queries over a `dao.jing` store.

### Code & Portability Guidelines
- Keep shared application logic in `src/cljc/dao/commerce/` so it runs identically on JVM, Jolt, Browser/Node.js, and Dart.
- Confine host-specific listener/clock wiring to `#?(:jolt ... :clj ... :cljs ... :cljd ...)` reader conditionals at the entry point.
- Write tests first (TDD) and keep `dao.stream.flow` topologies, algebraic view merge laws (`dao.commerce.view-algebra`), pure projections, `dao.space` queries, `dao.await` programs, and `yin.vm.debruijn.register` client programs testable in memory over `dao.jing.mem` and `dao.stream.ringbuffer`.
