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
  [:commerce/catalog :commerce/inventory :commerce/orders :commerce/baskets :commerce/views])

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
    :commerce/views          (lit {:dao.stream/type :dao.stream/memory-log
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
   [;; 1. Unify all 5 domain ingress streams onto one explicit :commerce/tx-log
    (list '->
          [(lit {:dao.stream.flow/ref :commerce/catalog   :dao.stream.flow/port :catalog})
           (lit {:dao.stream.flow/ref :commerce/inventory :dao.stream.flow/port :inventory})
           (lit {:dao.stream.flow/ref :commerce/orders    :dao.stream.flow/port :orders})
           (lit {:dao.stream.flow/ref :commerce/baskets   :dao.stream.flow/port :baskets})
           (lit {:dao.stream.flow/ref :commerce/views     :dao.stream.flow/port :views})]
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

    ;; 3c. Parallel Peer View Interpreter C: .chp view publications -> algebraic fragments
    (list '->
          (lit :commerce/tx-log)
          {:id :commerce/view-publications
           :fn 'dao.commerce.flow/emit-view-fragment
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

(defn emit-view-fragment
  "Pure stateless stage for `:commerce/view-publications`."
  [event]
  (if-let [frag (view-algebra/view-tx->fragment event)]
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

(defn- read-only-stream
  "Wrap a stream handle in a strictly read-only surface (`IDaoStreamDescriptor` +
   `IDaoStreamReader` only). Prevents callers from bypassing Flow's fenced
   `:boundary` writers or closing Flow-owned streams directly."
  [handle]
  (reify
    stream/IDaoStreamDescriptor
    (descriptor [_] (stream/descriptor handle))
    stream/IDaoStreamReader
    (cursor [_ anchor] (stream/cursor handle anchor))
    (next [_ cursor] (stream/next handle cursor))))

(defn- fault-diagnostic?
  "True when a `dao.stream.flow` or egress diagnostic represents a fault."
  [d]
  (boolean
    (and (map? d)
         (or (contains? d :dao.stream.flow/producer)
             (some? (:dao.stream.flow/outcome d))))))

(defn drain-egress!
  "Drain all available values from an egress descriptor
   `{:stream sid :retention r :reader h :cursor cur-atom}`.
   Returns `{:values [...] :diagnostics [...] :faults [...]}`.

   Explicitly dispatches on `:dao.stream/outcome`:
   - `:dao.stream/ok` -> consume value, advance cursor, continue draining.
   - `:dao.stream/blocked` / `:dao.stream/end` -> stop cleanly, preserve cursor.
   - `:dao.stream/gap` -> on `:evicting-snapshot`, adopt `(:dao.stream/cursor r)`
     and continue draining to catch up to the latest retained snapshot; on
     complete-retention streams (or missing recovery cursor), surface a fault.
   - Any other outcome (`:dao.stream/transport-error`, `:dao.stream/refused`,
     `:dao.stream/closed`, malformed) -> surface as a read fault."
  [{:keys [stream retention reader cursor]}]
  (loop [cur @cursor
         values []
         diagnostics []
         faults []
         steps 0]
    (if (>= steps 1024)
      (do
        (reset! cursor cur)
        (let [diag {:dao.stream.flow/stream stream
                    :dao.stream.flow/outcome :dao.commerce.flow/egress-drain-budget-exhausted
                    :cursor cur}]
          {:values values
           :diagnostics (conj diagnostics diag)
           :faults (conj faults diag)}))
      (let [r (stream/next reader cur)
            outcome (:dao.stream/outcome r)
            succ (:dao.stream/cursor r)]
        (case outcome
          :dao.stream/ok
          (recur succ (conj values (:dao.stream/value r)) diagnostics faults (inc steps))

          (:dao.stream/blocked :dao.stream/end)
          (do
            (reset! cursor cur)
            {:values values :diagnostics diagnostics :faults faults})

          :dao.stream/gap
          (if (and (= :evicting-snapshot retention) (some? succ))
            (recur succ
                   values
                   (conj diagnostics {:dao.stream.flow/stream stream
                                      :dao.stream.flow/reason :evicted
                                      :dao.stream.flow/pre-gap-cursor cur
                                      :dao.stream.flow/recovery-cursor succ})
                   faults
                   (inc steps))
            (let [fault {:dao.stream.flow/stream stream
                         :dao.stream.flow/outcome :dao.stream/gap
                         :retention retention
                         :cursor cur
                         :recovery-cursor succ}]
              (reset! cursor cur)
              {:values values
               :diagnostics (conj diagnostics fault)
               :faults (conj faults fault)}))

          (let [fault {:dao.stream.flow/stream stream
                       :dao.stream.flow/outcome (or outcome :dao.stream.flow/malformed-outcome)
                       :cursor cur
                       :result r}]
            (reset! cursor cur)
            {:values values
             :diagnostics (conj diagnostics fault)
             :faults (conj faults fault)}))))))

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
             'dao.commerce.flow/emit-view-fragment emit-view-fragment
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
          manifest-egress {:stream :commerce/manifests
                           :retention :complete
                           :reader (get-in boundary [:commerce/manifests :reader])
                           :cursor (atom (get-in boundary [:commerce/manifests :cursor]))}
          view-egress {:stream :commerce/view-state
                       :retention :evicting-snapshot
                       :reader (get-in boundary [:commerce/view-state :reader])
                       :cursor (atom (get-in boundary [:commerce/view-state :cursor]))}
          ;; Strictly read-only views of domain ingress history + Flow-minted
          ;; fenceable `:boundary` writers. Internal streams (`:commerce/jing-intake`,
          ;; `:commerce/candidates`, etc.) remain private to the Flow runtime.
          domain-streams {:flow-managed? true
                          :catalog (read-only-stream (get-in raw-streams [:commerce/catalog :handle]))
                          :inventory (read-only-stream (get-in raw-streams [:commerce/inventory :handle]))
                          :orders (read-only-stream (get-in raw-streams [:commerce/orders :handle]))
                          :baskets (read-only-stream (get-in raw-streams [:commerce/baskets :handle]))
                          :views (read-only-stream (get-in raw-streams [:commerce/views :handle]))
                          :writers {:catalog (get-in boundary [:commerce/catalog :writer])
                                    :inventory (get-in boundary [:commerce/inventory :writer])
                                    :orders (get-in boundary [:commerce/orders :writer])
                                    :baskets (get-in boundary [:commerce/baskets :writer])
                                    :views (get-in boundary [:commerce/views :writer])}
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
       :jing-store jing-store
       :diagnostics (atom {:last-step nil :history [] :faults []})
       :close-state (atom {:settled-streams #{}
                           :egress-closed? false
                           :storage-closed? false})})))

(defn flow-diagnostics
  "Return the accumulated diagnostics and fault snapshot for `flow-ctx`."
  [flow-ctx]
  @(:diagnostics flow-ctx))

(defn step-flow-detailed!
  "Advance the `dao.stream.flow` runtime up to `:max-steps` (default 64) turns,
   drain egress snapshots and manifests with explicit outcome handling, step
   `dao.space.dht`, and record accumulated diagnostics and faults.
   Returns `{:changed? bool :busy? bool :budget-exhausted? bool :steps int
             :diagnostics [...] :faults [...] :manifests [...]}`."
  ([flow-ctx now-ms]
   (step-flow-detailed! flow-ctx now-ms {}))
  ([flow-ctx now-ms {:keys [max-steps] :or {max-steps 64}}]
   (let [{:keys [runtime manifest-egress view-egress catalog-view dht-node diagnostics]} flow-ctx
         {:keys [steps busy? step-diags]}
         (loop [steps 0
                busy? false
                acc-diags []]
           (if (>= steps max-steps)
             {:steps steps :busy? busy? :step-diags acc-diags}
             (let [res (flow/step! @runtime)
                   next-diags (into acc-diags (:diagnostics res))
                   still-busy? (boolean (:busy? res))]
               (reset! runtime (:runtime res))
               (if still-busy?
                 (recur (inc steps) true next-diags)
                 {:steps (inc steps) :busy? false :step-diags next-diags}))))
         budget-exhausted? (boolean (and busy? (>= steps max-steps)))
         budget-diag (when budget-exhausted?
                       {:dao.stream.flow/outcome :dao.commerce.flow/step-budget-exhausted
                        :steps steps
                        :max-steps max-steps})
         manifest-drain (drain-egress! manifest-egress)
         view-drain (drain-egress! view-egress)
         snaps (:values view-drain)
         changed? (boolean (seq snaps))
         all-diags (cond-> (vec (concat step-diags
                                        (:diagnostics manifest-drain)
                                        (:diagnostics view-drain)))
                     budget-diag (conj budget-diag))
         step-faults (vec (filter fault-diagnostic? step-diags))
         all-faults (vec (concat step-faults
                                 (:faults manifest-drain)
                                 (:faults view-drain)))]
     (when changed?
       (reset! (:state catalog-view) (peek snaps)))
     (when-let [node @dht-node]
       (let [[node' _events] (space-dht/step node now-ms)]
         (reset! dht-node node')))
     (let [summary {:changed? changed?
                    :busy? busy?
                    :budget-exhausted? budget-exhausted?
                    :steps steps
                    :diagnostics all-diags
                    :faults all-faults
                    :manifests (:values manifest-drain)}]
       (when diagnostics
         (swap! diagnostics
                (fn [d]
                  (-> d
                      (assoc :last-step summary)
                      (update :history into all-diags)
                      (update :faults into all-faults)))))
       summary))))

(defn step-flow!
  "Advance the `dao.stream.flow` runtime until quiescent (bounded), drain egress
   snapshots into `:catalog-view` and `:manifests`, record diagnostics, and step
   `dao.space.dht`. Returns true when the materialized catalog view changed."
  ([flow-ctx now-ms]
   (:changed? (step-flow-detailed! flow-ctx now-ms)))
  ([flow-ctx now-ms opts]
   (:changed? (step-flow-detailed! flow-ctx now-ms opts))))

(defn- release-backing-storage!
  [{:keys [dht-node jing-store close-state]}]
  (when-not (:storage-closed? @close-state)
    (if-let [node @dht-node]
      (space-dht/close! node)
      (jing/close! jing-store))
    (swap! close-state assoc :storage-closed? true)))

(defn close-flow!
  "Fence ingress boundary writers, signal settlement cleanly (checking every
   append outcome and never re-appending already accepted signals on retry),
   optionally release egress readers, run bounded `dao.stream.flow/close!`, and
   release `dao.jing` / `dao.space.dht` ONLY once `flow/close!` reaches
   `:dao.stream.flow/ok`.

   If `flow/close!` returns `:dao.stream.flow/pending`, backing storage remains
   open and intact so the caller can resolve the pending condition (e.g., close
   an external egress reader) and call `close-flow!` again on the same context."
  ([flow-ctx]
   (close-flow! flow-ctx {}))
  ([flow-ctx {:keys [release-egress-readers? max-tries]
              :or {release-egress-readers? true
                   max-tries 8}}]
   (let [{:keys [runtime settlement-streams manifest-egress view-egress close-state diagnostics]} flow-ctx
         all-diags (atom [])]
     (if (:storage-closed? @close-state)
       {:dao.stream.flow/outcome :dao.stream.flow/ok
        :diagnostics []
        :storage-closed? true}
       (let [;; 1. Fence ingress writers first via flow/close! so no new domain
             ;;    writes can enter before settlement evidence is recorded.
             fence-res (flow/close! @runtime)
             _ (when (:runtime fence-res) (reset! runtime (:runtime fence-res)))
             _ (swap! all-diags into (:diagnostics fence-res))]
         (if (= :dao.stream.flow/ok (:dao.stream.flow/outcome fence-res))
           (do
             (release-backing-storage! flow-ctx)
             (assoc fence-res :diagnostics @all-diags :storage-closed? true))
           (let [rt-val @runtime
                 ;; 2. Append settlement evidence only for ingress streams not yet settled,
                 ;;    verifying every append outcome.
                 settlement-errors
                 (reduce
                   (fn [errs [sid s-handle]]
                     (if (contains? (:settled-streams @close-state) sid)
                       errs
                       (let [identity (get-in rt-val [:streams sid :identity])
                             res (stream/append! s-handle
                                                 {:dao.stream.flow/stream sid
                                                  :dao.stream/identity identity
                                                  :dao.stream.flow/writer-settled? true
                                                  :dao.stream.flow/fault nil})]
                         (if (= :dao.stream/ok (:dao.stream/outcome res))
                           (do
                             (swap! close-state update :settled-streams conj sid)
                             errs)
                           (let [err {:dao.stream.flow/stream sid
                                      :dao.stream.flow/outcome :dao.commerce.flow/settlement-append-failed
                                      :result res}]
                             (swap! all-diags conj err)
                             (conj errs err))))))
                   []
                   settlement-streams)
                 ;; 3. Release egress readers when requested (idempotent on retry)
                 _ (when (and release-egress-readers? (not (:egress-closed? @close-state)))
                     (let [r1 (stream/close! (:reader manifest-egress))
                           r2 (stream/close! (:reader view-egress))]
                       (when (and (= :dao.stream/ok (:dao.stream/outcome r1))
                                  (= :dao.stream/ok (:dao.stream/outcome r2)))
                         (swap! close-state assoc :egress-closed? true))))
                 ;; 4. Run bounded flow/close! until :ok or max-tries exhausted
                 final-res
                 (loop [cur @runtime
                        tries 0]
                   (let [res (flow/close! cur)]
                     (swap! all-diags into (:diagnostics res))
                     (when (:runtime res) (reset! runtime (:runtime res)))
                     (if (or (= :dao.stream.flow/ok (:dao.stream.flow/outcome res))
                             (>= tries max-tries))
                       res
                       (recur (:runtime res) (inc tries)))))
                 ok? (= :dao.stream.flow/ok (:dao.stream.flow/outcome final-res))]
             ;; 5. Release Jing / DHT storage ONLY when flow/close! reached :ok
             (when ok?
               (release-backing-storage! flow-ctx))
             (when (and diagnostics (seq @all-diags))
               (swap! diagnostics
                      (fn [d]
                        (-> d
                            (update :history into @all-diags)
                            (update :faults into (filter fault-diagnostic? @all-diags))))))
             (cond-> (assoc final-res
                            :diagnostics @all-diags
                            :storage-closed? (:storage-closed? @close-state))
               (seq settlement-errors) (assoc :settlement-errors settlement-errors)))))))))
