(ns dao.commerce.flow
  "Declarative `dao.stream.flow` v1 composition for `dao.commerce`.

   Replaces manual cursor polling with a validated, explicit `#dao/stream`
   bipartite graph executed by `dao.stream.flow`:

     [:commerce/catalog :commerce/inventory :commerce/orders :commerce/baskets] (ingress)
       -> :commerce/tx-router
       -> :commerce/tx-log
            |-> :commerce/space-indexer
            |     -> [:commerce/jing-intake :commerce/candidates]
            |     -> :commerce/jing-materializer (verify-candidate + HEAD + DHT announce)
            |     -> :commerce/manifests (egress)
            |-> :commerce/view-catalog  -> :commerce/view-fragments
            |-> :commerce/view-orders   -> :commerce/view-fragments
                                             -> :commerce/view-compose (algebraic ⊕)
                                             -> :commerce/view-state (ringbuffer snapshot egress)

   Every boundary between interpreters is an explicit `#dao/stream` edge, and
   `dao.stream.flow` owns all cursors, bounded per-tick scheduling, close
   authority, and `:lifecycle` settlement."
  (:require [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.view-algebra :as view-algebra]
            [dao.datom :as datom]
            [dao.jing :as jing]
            [dao.jing.mem :as jing-mem]
            [dao.space.dht :as space-dht]
            [dao.space.index :as index]
            [dao.stream :as stream]
            [dao.stream.flow :as flow]
            [dao.stream.literal :as literal]
            [dao.stream.memory-log :as memory-log]
            [dao.stream.ringbuffer :as ring]))

(defn- lit
  [payload]
  (literal/stream-literal payload))

(def ingress-stream-ids
  [:commerce/catalog :commerce/inventory :commerce/orders :commerce/baskets])

(def commerce-topology
  "Pure, inert `dao.stream.flow` v1 surface document for `dao.commerce`."
  {:dao.stream.flow/version 1
   :streams
   {:commerce/catalog        (lit {:dao.stream/type :dao.stream/memory-log
                                   :dao.stream.flow/boundary :ingress})
    :commerce/inventory      (lit {:dao.stream/type :dao.stream/memory-log
                                   :dao.stream.flow/boundary :ingress})
    :commerce/orders         (lit {:dao.stream/type :dao.stream/memory-log
                                   :dao.stream.flow/boundary :ingress})
    :commerce/baskets        (lit {:dao.stream/type :dao.stream/memory-log
                                   :dao.stream.flow/boundary :ingress})
    :commerce/tx-log         (lit {:dao.stream/type :dao.stream/memory-log})
    :commerce/jing-intake    (lit {:dao.stream/type :dao.stream/memory-log})
    :commerce/candidates     (lit {:dao.stream/type :dao.stream/memory-log})
    :commerce/manifests      (lit {:dao.stream/type :dao.stream/memory-log
                                   :dao.stream.flow/boundary :egress})
    :commerce/view-fragments (lit {:dao.stream/type :dao.stream/memory-log})
    :commerce/view-state     (lit {:dao.stream/type :dao.stream/ringbuffer
                                   :dao.stream.ringbuffer/capacity 64
                                   :dao.stream.flow/retention :evicting-snapshot
                                   :dao.stream.flow/boundary :egress})}
   :interpreters
   [;; 1. Unify all 4 domain ingress streams onto one explicit :commerce/tx-log
    (list '->
          [(lit {:dao.stream.flow/ref :commerce/catalog   :dao.stream.flow/port :catalog})
           (lit {:dao.stream.flow/ref :commerce/inventory :dao.stream.flow/port :inventory})
           (lit {:dao.stream.flow/ref :commerce/orders    :dao.stream.flow/port :orders})
           (lit {:dao.stream.flow/ref :commerce/baskets   :dao.stream.flow/port :baskets})]
          {:id :commerce/tx-router
           :fn 'dao.commerce.flow/route-tx
           :input :event
           :fan-in-order :round-robin}
          (lit :commerce/tx-log))

    ;; 2. Peer Interpreter 1: dao.space covered-tree indexer -> jing-intake + candidates -> jing-materializer -> manifests
    (list '->
          (lit :commerce/tx-log)
          {:id :commerce/space-indexer
           :fn 'dao.commerce.flow/make-space-indexer
           :args []
           :reducer true
           :result :control}
          [(lit {:dao.stream.flow/ref :commerce/jing-intake :dao.stream.flow/port :intake})
           (lit {:dao.stream.flow/ref :commerce/candidates  :dao.stream.flow/port :candidates})]
          {:id :commerce/jing-materializer
           :fn 'dao.commerce.flow/make-jing-materializer
           :args []
           :reducer true
           :input :event
           :fan-in-order :declaration-order
           :result :control}
          (lit :commerce/manifests))

    ;; 3a. Parallel Peer View Interpreter A: catalog & inventory -> algebraic fragments
    (list '->
          (lit :commerce/tx-log)
          {:id :commerce/view-catalog
           :fn 'dao.commerce.flow/emit-catalog-fragment
           :result :control}
          (lit :commerce/view-fragments))

    ;; 3b. Parallel Peer View Interpreter B: orders & baskets -> algebraic fragments
    (list '->
          (lit :commerce/tx-log)
          {:id :commerce/view-orders
           :fn 'dao.commerce.flow/emit-orders-fragment
           :result :control}
          (lit :commerce/view-fragments))

    ;; 4. Commutative / associative / idempotent algebraic view composer (⊕) -> snapshot egress
    (list '->
          (lit :commerce/view-fragments)
          {:id :commerce/view-compose
           :fn 'dao.commerce.flow/compose-view-fragment
           :reducer true
           :init {:algebra view-algebra/empty-algebra-state :version 0}
           :result :control}
          (lit :commerce/view-state))]})

(def transports
  "Host transport table for `dao.stream.flow/boot!`."
  {:dao.stream/memory-log
   {:dao.stream/create memory-log/create!
    :retention-classes #{:complete}
    :clean-failure? true
    :durable-identity? false
    :immediately-readable? true
    :requires-remote-evidence? false}
   :dao.stream/ringbuffer
   {:dao.stream/create ring/create!
    :dao.stream/attach ring/attach!
    :retention-classes #{:evicting-snapshot :evicting-command-with-reconcile}
    :clean-failure? true
    :durable-identity? false
    :immediately-readable? true
    :requires-remote-evidence? false}})

;; ---------------------------------------------------------------------------
;; Pure Stage Callables
;; ---------------------------------------------------------------------------

(defn route-tx
  "Tag each ingress transaction with its originating domain port."
  [{:keys [port value]}]
  {:port port :batch value})

(defn emit-catalog-fragment
  "Pure stateless stage for `:commerce/view-catalog`."
  [event]
  (if-let [frag (view-algebra/catalog-tx->fragment event)]
    {:dao.stream.flow/emit [frag]}
    {:dao.stream.flow/emit []}))

(defn emit-orders-fragment
  "Pure stateless stage for `:commerce/view-orders`."
  [event]
  (if-let [frag (view-algebra/orders-tx->fragment event)]
    {:dao.stream.flow/emit [frag]}
    {:dao.stream.flow/emit []}))

(defn compose-view-fragment
  "Pure algebraic ⊕ reducer stage for `:commerce/view-compose`.
   Merges incoming fragments commutatively, associatively, and idempotently,
   projecting a fresh storefront snapshot onto `:commerce/view-state` whenever
   the semilattice state advances."
  [{:keys [algebra version] :as state} fragment]
  (let [next-algebra (view-algebra/compose-state algebra fragment)]
    (if (= next-algebra algebra)
      {:dao.stream.flow/state state
       :dao.stream.flow/emit []}
      (let [next-version (inc (long (or version 0)))
            snapshot (view-algebra/project-view-state next-algebra next-version)]
        {:dao.stream.flow/state {:algebra next-algebra :version next-version}
         :dao.stream.flow/emit [snapshot]}))))

(defn- collector-writer
  "Minimal `IDaoStreamWriter` that collects `dao.space.index/publish!` payloads
   into an atom so `dao.stream.flow` owns all appends onto `:commerce/jing-intake`."
  [sink]
  (reify
    stream/IDaoStreamDescriptor
    (descriptor [_]
      {:dao.stream/outcome :dao.stream/ok
       :dao.stream/identity "commerce-index-collector"
       :dao.stream/descriptor {:dao.stream/type :dao.stream/memory-log
                               :dao.stream/identity "commerce-index-collector"}})
    stream/IDaoStreamWriter
    (append! [_ value]
      (swap! sink conj value)
      {:dao.stream/outcome :dao.stream/ok})))

(defn- make-space-indexer-fn
  "Factory returning the `:commerce/space-indexer` reducer bound to `index-state-atom`."
  [index-state-atom]
  (fn []
    (let [sink (atom [])
          collector (collector-writer sink)
          init-sess (index/session {:mode :resolved
                                    :schema {}
                                    :intake collector
                                    :branching-factor 32})]
      (swap! index-state-atom assoc :index-session init-sess)
      (fn [sess {:keys [batch]}]
        (let [s (or sess init-sess)]
          (reset! sink [])
          (let [folded (index/fold-batch s batch)
                pub (index/publish! folded)
                published-sess (:state pub)
                emitted-blobs @sink
                manifest (get-in published-sess [:publish :manifest])
                manifest-addr (when manifest (jing/segment-key manifest))
                t (get-in batch [:dao.space/transaction :t] 0)]
            (swap! index-state-atom assoc :index-session published-sess)
            {:dao.stream.flow/state published-sess
             :dao.stream.flow/emit
             (cond-> {:intake emitted-blobs}
               manifest-addr
               (assoc :candidates [{:manifest-address manifest-addr :max-t t}]))}))))))

(defn- try-verify-candidates!
  "Verify pending candidates in FIFO order against `jing-store` via
   `dao.space.index/verify-candidate`. Verified candidates commit `HEAD`,
   announce to `dht-node`, update `index-state-atom`, and emit manifest records."
  [jing-store local-store dht-node index-state-atom pending]
  (loop [q (vec pending)
         verified []]
    (if-let [cand (first q)]
      (if (index/verify-candidate cand jing-store)
        (let [addr (:manifest-address cand)]
          (when (:head-fn local-store)
            ((:head-fn local-store) addr))
          (swap! index-state-atom assoc :manifest-address addr)
          (when @dht-node
            (reset! dht-node (space-dht/announce! @dht-node addr)))
          (recur (subvec q 1)
                 (conj verified {:manifest-address addr :max-t (:max-t cand)})))
        {:pending q :verified verified})
      {:pending [] :verified verified})))

(defn- make-jing-materializer-fn
  "Factory returning the `:commerce/jing-materializer` reducer bound to `jing-store`,
   `local-store`, `dht-node`, and `index-state-atom`."
  [jing-store local-store dht-node index-state-atom]
  (fn []
    (fn [state {:keys [port value]}]
      (let [pending (or (:pending state) [])]
        (case port
          :intake
          (do
            (jing/materialize! jing-store value)
            (let [{:keys [pending verified]}
                  (try-verify-candidates! jing-store local-store dht-node index-state-atom pending)]
              {:dao.stream.flow/state {:pending pending}
               :dao.stream.flow/emit verified}))

          :candidates
          (let [{:keys [pending verified]}
                (try-verify-candidates! jing-store local-store dht-node index-state-atom
                                        (conj pending value))]
            {:dao.stream.flow/state {:pending pending}
             :dao.stream.flow/emit verified})

          {:dao.stream.flow/state state
           :dao.stream.flow/emit []})))))

;; ---------------------------------------------------------------------------
;; Flow Boot, Stepping, and Clean Teardown
;; ---------------------------------------------------------------------------

(defn- new-log!
  []
  (:dao.stream/handle (memory-log/create! {:dao.stream/type :dao.stream/memory-log})))

(defn- drain-egress!
  "Drain all available values from an egress `{:reader h :cursor cur-atom}`."
  [{:keys [reader cursor]}]
  (loop [cur @cursor
         acc []]
    (let [r (stream/next reader cur)]
      (if (= :dao.stream/ok (:dao.stream/outcome r))
        (recur (:dao.stream/cursor r) (conj acc (:dao.stream/value r)))
        (do
          (reset! cursor cur)
          acc)))))

(defn boot-commerce-flow!
  "Normalize, validate, and boot the `dao.commerce` `dao.stream.flow` graph.
   Options:
     :mode      :mem (default) or :dht
     :dht-opts  passed to `dao.space.dht/join` when :mode is :dht"
  [{:keys [mode dht-opts] :or {mode :mem}}]
  (let [norm (flow/normalize commerce-topology)
        _ (when-not (= :dao.stream.flow/ok (:dao.stream.flow/outcome norm))
            (throw (ex-info "Invalid dao.commerce flow surface" norm)))
        ir (:ir norm)
        valid (flow/validate-ir ir)
        _ (when-not (= :dao.stream.flow/ok (:dao.stream.flow/outcome valid))
            (throw (ex-info "Invalid dao.commerce flow IR" valid)))
        dht-node-val (when (= mode :dht) (space-dht/join dht-opts))
        local-store (when dht-node-val (space-dht/local dht-node-val))
        jing-store (if (= mode :dht)
                     (space-dht/store dht-node-val)
                     (jing-mem/create-content-mem))
        recovery (:recovery local-store)
        dht-node (atom dht-node-val)
        index-state (atom {:index-session nil
                           :manifest-address (:manifest recovery)})
        view-state (atom catalog-view/initial-state)
        lifecycle (new-log!)
        settlement-streams (into {} (map (fn [sid] [sid (new-log!)]) ingress-stream-ids))
        boundary-writers (into {} (map (fn [[sid h]] [sid {:settlement-stream h}]) settlement-streams))
        fns {'dao.commerce.flow/route-tx route-tx
             'dao.commerce.flow/emit-catalog-fragment emit-catalog-fragment
             'dao.commerce.flow/emit-orders-fragment emit-orders-fragment
             'dao.commerce.flow/compose-view-fragment compose-view-fragment
             'dao.commerce.flow/make-space-indexer (make-space-indexer-fn index-state)
             'dao.commerce.flow/make-jing-materializer
             (make-jing-materializer-fn jing-store local-store dht-node index-state)}
        booted (flow/boot! ir {:fns fns
                               :transports transports
                               :boundary-writers boundary-writers
                               :lifecycle lifecycle
                               :max-events-per-tick 256
                               :max-appends-per-tick 256
                               :max-control-events-per-tick 64})]
    (when-not (= :dao.stream.flow/ok (:dao.stream.flow/outcome booted))
      (if-let [node @dht-node]
        (space-dht/close! node)
        (jing/close! jing-store))
      (throw (ex-info "Failed to boot dao.commerce flow" booted)))
    (let [rt (:runtime booted)
          boundary (:boundary booted)
          raw-streams (:streams rt)
          manifest-egress {:reader (get-in boundary [:commerce/manifests :reader])
                           :cursor (atom (get-in boundary [:commerce/manifests :cursor]))}
          view-egress {:reader (get-in boundary [:commerce/view-state :reader])
                       :cursor (atom (get-in boundary [:commerce/view-state :cursor]))}
          ;; Readable underlying domain stream handles + fenceable boundary writers
          domain-streams {:catalog (get-in raw-streams [:commerce/catalog :handle])
                          :inventory (get-in raw-streams [:commerce/inventory :handle])
                          :orders (get-in raw-streams [:commerce/orders :handle])
                          :baskets (get-in raw-streams [:commerce/baskets :handle])
                          :jing-intake (get-in raw-streams [:commerce/jing-intake :handle])
                          :writers {:catalog (get-in boundary [:commerce/catalog :writer])
                                    :inventory (get-in boundary [:commerce/inventory :writer])
                                    :orders (get-in boundary [:commerce/orders :writer])
                                    :baskets (get-in boundary [:commerce/baskets :writer])}
                          :clock (atom {:next-t 1 :next-eid datom/first-user-id :order-seq 0})}
          indexer-handle {:mode mode
                          :streams domain-streams
                          :local-store local-store
                          :jing-store jing-store
                          :recovery recovery
                          :dht-node dht-node
                          :state index-state}
          catalog-view-handle {:streams domain-streams
                               :state view-state}]
      {:ir ir
       :runtime (atom rt)
       :boundary boundary
       :lifecycle lifecycle
       :settlement-streams settlement-streams
       :manifest-egress manifest-egress
       :view-egress view-egress
       :streams domain-streams
       :indexer indexer-handle
       :catalog-view catalog-view-handle
       :dht-node dht-node
       :jing-store jing-store})))

(defn step-flow!
  "Advance the `dao.stream.flow` runtime until quiescent (bounded), drain egress
   snapshots into `:catalog-view` and `:manifests`, and step `dao.space.dht`.
   Returns true when the materialized catalog view changed."
  [flow-ctx now-ms]
  (let [{:keys [runtime manifest-egress view-egress catalog-view dht-node]} flow-ctx]
    (loop [steps 0]
      (when (< steps 64)
        (let [res (flow/step! @runtime)]
          (reset! runtime (:runtime res))
          (when (:busy? res)
            (recur (inc steps))))))
    (drain-egress! manifest-egress)
    (let [snaps (drain-egress! view-egress)
          changed? (boolean (seq snaps))]
      (when changed?
        (reset! (:state catalog-view) (peek snaps)))
      (when-let [node @dht-node]
        (let [[node' _events] (space-dht/step node now-ms)]
          (reset! dht-node node')))
      changed?)))

(defn close-flow!
  "Signal settlement for all ingress boundary writers, release egress readers,
   run bounded `dao.stream.flow/close!`, and release `dao.jing` / `dao.space.dht`."
  [flow-ctx]
  (let [{:keys [runtime settlement-streams manifest-egress view-egress dht-node jing-store]} flow-ctx
        rt-val @runtime]
    (try
      ;; 1. Signal clean writer settlement for every ingress stream
      (doseq [[sid s-handle] settlement-streams]
        (let [identity (get-in rt-val [:streams sid :identity])]
          (stream/append! s-handle
                          {:dao.stream.flow/stream sid
                           :dao.stream/identity identity
                           :dao.stream.flow/writer-settled? true
                           :dao.stream.flow/fault nil})))
      ;; 2. Release egress forwarding readers
      (stream/close! (:reader manifest-egress))
      (stream/close! (:reader view-egress))
      ;; 3. Run bounded flow/close! until settled or bounded limit
      (loop [cur @runtime
             tries 0]
        (let [res (flow/close! cur)]
          (if (or (= :dao.stream.flow/ok (:dao.stream.flow/outcome res))
                  (>= tries 8))
            (do
              (when (:runtime res) (reset! runtime (:runtime res)))
              res)
            (recur (:runtime res) (inc tries)))))
      (finally
        (if-let [node @dht-node]
          (space-dht/close! node)
          (jing/close! jing-store))))))
