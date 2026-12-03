# `dao.jing` User's Guide (Humans & LLMs)

`dao.jing` is `datom.world`'s content-addressed, immutable byte-store boundary. Every value is serialized to canonical CBOR and addressed solely by the cryptographic hash of its bytes (`:segment/blake3-...`). Because `dao.jing` is payload-agnostic, `dao.space` layers immutable datoms, covered indexes (`dao.space.index`), and Datalog queries (`dao.space.query`) on top of **any** `dao.jing` backend without changing application code.

---

## 1. Core `dao.jing` Operations (Backend-Agnostic)

Every `dao.jing` backend (`dao.jing.mem`, `dao.jing.file`, `dao.jing.dht` / `dao.space.dht`) returns a plain-data byte-store handle accepted by `dao.jing`:

```clojure
(require '[dao.jing :as jing])

;; Store a value -> returns its content address (e.g. :segment/blake3-...)
(def addr (jing/materialize! store {:type :item :name "Milk"}))

;; Retrieve by content address (verified by hash)
(jing/get store addr)
;; => {:type :item :name "Milk"}

;; Close the store handle (idempotent)
(jing/close! store)
```

- **Insert-if-absent**: Writing equal bytes converges on the same address (`:present`). Writing different bytes to the same address is an integrity collision and throws.
- **Immutability**: Snapshots are never mutated in place; closing a store prevents further operations.

---

## 2. Development Guide: `dao.jing.mem`

Use [`dao.jing.mem`](../../datomworld/src/cljc/dao/jing/mem.cljc) for local development, REPL exploration, and unit/integration tests.

- **Ephemeral & fast**: Holds canonical CBOR snapshots in memory; zero disk I/O, zero sockets, zero cleanup required.
- **Thread-safe & linearizable**: Uses an internal CAS loop; bytes are copied on insert and read.
- **Identical API**: Any `dao.space` index, transaction, or Datalog query written against `dao.jing.mem` runs unchanged on `dao.jing.dht` in production.

### Wiring `dao.jing.mem` in Dev / Tests

```clojure
(require '[dao.jing :as jing]
         '[dao.jing.mem :as jing-mem]
         '[dao.space.query :as q])

;; 1. Create an ephemeral content-addressed store
(def store (jing-mem/create-content-mem))

;; 2. Materialize and read back values
(def addr (jing/materialize! store [[1 :item/name "Milk" 1 true]]))
(jing/get store addr)

;; 3. Clean up when done
(jing/close! store)
```

### Dev Best Practices
- Construct `(jing-mem/create-content-mem)` at composition assembly and pass the handle explicitly—never store it in a global namespace `def` atom.
- Run your entire `dao.star` / `dao.space` test suite over `dao.jing.mem` + `dao.stream.ringbuffer` for deterministic, millisecond TDD loops.

---

## 3. Production Guide: `dao.jing.dht` (via `dao.space.dht`)

In production, use [`dao.jing.dht`](../../datomworld/src/cljc/dao/jing/dht.cljc) composed through [`dao.space.dht`](../../datomworld/src/cljc/dao/space/dht.cljc) over a durable local directory (`dao.space.store` / `dao.jing.file`).

### Key Production Properties
- **Durable local storage**: `:dir` opens an exclusive, locked directory containing `content.jing` (append-only `dao.jing.file` log), `HEAD` (latest published manifest pointer), and `lock` (prevents two processes from corrupting the same directory).
- **Caller-stepped (no hidden threads)**: A `dao.space.dht` node is a plain value advanced only by `(dao.space.dht/step node now-ms)` from its single owner loop, using a nondecreasing monotonic millisecond clock.
- **Wire protocol**: Kademlia routing over UDP (`dao.stream.datagram`), CBOR framing (`dao.stream.cbor`), bounded chunks, and HMAC-BLAKE3 cookie protection.

### Embedding a Production DHT Node in an Application

```clojure
(require '[dao.jing :as jing]
         '[dao.space.dht :as space-dht]
         '[dao.space.query :as q])

;; 1. Join the DHT mesh backed by a durable local directory
(def node
  (space-dht/join
    {:dir "/var/lib/myapp/node-1"
     :bind-host "0.0.0.0"          ;; use "127.0.0.1" for local multi-node testing
     :bind-port 4240               ;; 0 for ephemeral port
     :peers [{:host "10.0.1.10" :port 4240}
             {:host "10.0.1.11" :port 4240}]
     :publish? true}))             ;; serve remote fetches to peers

;; 2. Get the portable dao.jing byte-store handle
;;    Puts insert locally immediately and queue replication for `step`.
(def store (space-dht/store node))

;; 3. Materialize data / publish an index, then announce the batch
(def addr (jing/materialize! store my-payload))
(def node (space-dht/announce! node))

;; 4. Advance the node explicitly on your owner loop with monotonic ms
(let [[node' events] (space-dht/step node (System/currentTimeMillis))]
  ;; `events` reports :published / :republished / load completions as plain data
  ...)

;; 5. Load and query a published covered index via Datalog
(def node (space-dht/load-index node manifest-addr))
;; After `step` finishes fetching missing blobs:
(space-dht/q node manifest-addr
  '[:find ?e ?name
    :where [?e :item/name ?name]])

;; 6. Clean shutdown (closes UDP socket, local log, and releases directory lock)
(space-dht/close! node)
```

---

## 4. Adding Peer Nodes for Redundancy

`dao.jing.dht` uses **Kademlia key-space routing** for replication and fetch:
- A write is acknowledged once the local insert succeeds **and** `STORE` messages have been dispatched to `ack-peers` distinct, fresh, proven peers closest to the content address in key space.
- If a peer goes down or misses a write, `step` tracks outcomes and runs automatic repair (`:republished` events).
- Joining a peer does **not** broadcast the entire mesh's content to every node; each peer stores and serves the addresses routed to its region of key space.

### Running Standalone Storage Peers (`dao.jing.dht.peer`)

`datom.world` ships a dedicated standalone storage peer CLI ([`dao.jing.dht.peer`](../../datomworld/src/clj/dao/jing/dht/peer.clj))—just a `dao.space.dht` node over a durable `dao.jing.file` log with a stepping driver and no HTTP/application layer.

#### Step 1: Start the First (Bootstrap) Peer
```sh
# From datomworld (or `bb jing:peer` from a dao.star app):
clojure -M -m dao.jing.dht.peer \
  --dir /var/lib/jing/peer-1 \
  --bind-host 0.0.0.0 \
  --port 4240 \
  --publish true
```
*(Without `--peers`, a node starts solo until peers contact it or are configured.)*

#### Step 2: Add Peer 2 and Peer 3 for Redundancy
Point each new peer at one or more existing peers via `--peers host:port,...`. Once connected, Kademlia routing discovers the rest of the mesh dynamically:

```sh
# Peer 2 (different machine or different --dir and --port on the same host)
clojure -M -m dao.jing.dht.peer \
  --dir /var/lib/jing/peer-2 \
  --bind-host 0.0.0.0 \
  --port 4241 \
  --peers 10.0.1.10:4240 \
  --publish true

# Peer 3 (pass multiple bootstrap contacts for fault-tolerant bootstrap)
clojure -M -m dao.jing.dht.peer \
  --dir /var/lib/jing/peer-3 \
  --bind-host 0.0.0.0 \
  --port 4242 \
  --peers 10.0.1.10:4240,10.0.1.11:4241 \
  --publish true
```

#### Step 3: Point Your Application Node at the Mesh
Configure your application's `space-dht/join` with multiple bootstrap contacts so startup succeeds even if one seed peer is down:

```clojure
{:dir "/var/lib/myapp/app-node"
 :bind-host "0.0.0.0"
 :bind-port 4250
 :peers [{:host "10.0.1.10" :port 4240}
         {:host "10.0.1.11" :port 4241}
         {:host "10.0.1.12" :port 4242}]
 :publish? true}
```

### Operational Rules for Redundancy
- **Unique `--dir` per process**: Every peer MUST have its own directory. `dao.space.store/open` acquires an exclusive filesystem lock and refuses a second process opening the same directory.
- **Minimum 3 peers for redundancy**: Run at least 3 independent storage peers (ideally across separate hosts/failure domains) so a single node failure leaves multiple replicas available and allows automatic repair.
- **Firewall / UDP**: Open the configured UDP `--port` between all peers and application nodes (`dao.jing.dht` runs over UDP datagrams, not TCP).
- **Graceful shutdown**: `SIGINT`/`SIGTERM` triggers the peer's shutdown hook, closing the UDP socket and flushing/releasing the local store lock.
- **Inspecting stored data**: Use `bb dql --dir /var/lib/jing/peer-1 --head HEAD --query '[:find ?e ?a ?v :where [?e ?a ?v]]'` to query any peer's local store via Datalog.

---

## 5. Querying with Datalog (`dao.space.query`)

Use [`dao.space.query`](../../datomworld/src/cljc/dao/space/query.cljc) to query datoms over any database value (a relation, a `current`/`history` view, an opened published index, or a `dao.space.dht/db`).

### Core API: `q` and `collect`
`dao.space.query/q` returns a **query result value** carrying its `:find` spec; always pass it to `dao.space.query/collect` to materialize plain Clojure data:

```clojure
(require '[dao.space.query :as q])

;; 1. Current state (resolves latest t per [e a v], hides retractions)
(-> (q/q '[:find ?e ?name
           :in $ ?status
           :where
           [?e :item/status ?status]
           [?e :item/name ?name]]
         (q/current db) :open)
    q/collect)
;; => #{[1 "Milk"] [2 "Bread"]}

;; 2. Find specs: scalar (.), collection ([?x ...]), tuple ([?a ?b]), or :keys
(-> (q/q '[:find ?name .
           :in $ ?e
           :where [?e :item/name ?name]]
         (q/current db) 1)
    q/collect)
;; => "Milk"

(-> (q/q '[:find ?e ?name
           :keys id name
           :where [?e :item/name ?name]]
         (q/current db))
    q/collect)
;; => [{:id 1 :name "Milk"} ...]
```

### Time-Travel & History Views
- `(q/current source)` / `(q/current source as-of-t)` — current state (optionally bounded to `t <= as-of-t`), removing retractions.
- `(q/history source)` / `(q/history source as-of-t)` — full append-only `[e a v t m]` history (never destroys retracted facts).

### Multi-Source & DHT Queries
- **Multiple sources**: Pass each physical source as a separate `$` input (`:in $a $b`) and bind clauses explicitly (`[$a ?e :user/name ?n] [$b ?e :order/total ?tot]`). Never add a source-scope slot to a datom.
- **Published `dao.jing` indexes**: Open with `q/open-published!` and close with `q/close-published!` (the caller owns every handle; `q` opens and closes nothing).
- **Production DHT**: Query a loaded covered index on a `dao.space.dht` node with `(dao.space.dht/db node manifest-addr)` + `dao.space.query/q` (or `dao.space.dht/q`).
- **CLI inspection**: Run `bb dql --help` to execute ad-hoc Datalog queries against a `dao.jing` store from the shell.

---

## 6. Quick-Reference Checklist for LLMs

1. **Select backend at assembly, never inside domain logic**: Pass a `dao.jing` store handle (`dao.jing.mem/create-content-mem` in dev/test; `dao.space.dht/store` in prod) into `dao.space` and application components.
2. **Never bypass `dao.jing` with raw files or ad-hoc caches**: All persistent blobs go through `dao.jing/materialize!` and `dao.jing/get`.
3. **Never spawn hidden threads to step `dao.space.dht`**: Call `(dao.space.dht/step node now-ms)` explicitly on the owner's turn.
4. **Always close handles**: Call `dao.jing/close!` (or `dao.space.dht/close!`) on shutdown so sockets and directory locks are released cleanly.
5. **Always pass multiple `--peers` in production**: Never rely on a single bootstrap peer or a single storage node.
