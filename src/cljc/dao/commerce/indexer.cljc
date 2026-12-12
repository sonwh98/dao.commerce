(ns dao.commerce.indexer
  "Peer Interpreter 1: The `dao.space` + `dao.jing` Indexer.
   Observes `catalog-stream`, `inventory-stream`, and `order-stream` with its
   own cursors, folds canonical `[e a v t m]` datoms into `dao.space.index`
   covered B-trees (`:eavt`, `:aevt`, `:avet`, `:vaet`), publishes dirty node
   blobs + manifest onto `jing-intake`, and steps `dao.jing/observe-step!` to
   materialize them into `dao.jing.mem` (dev/test) or `dao.space.dht` (prod).

   `dao.space` itself is a pure materialized view of the domain streams."
  (:require [clojure.edn :as edn]
            [clojure.string :as str]
            [dao.commerce.view-algebra :as view-algebra]
            [dao.jing :as jing]
            [dao.jing.mem :as jing-mem]
            [dao.space.dht :as space-dht]
            [dao.space.index :as index]
            [dao.space.query :as q]
            [dao.stream :as stream]
            [dao.stream.memory-log :as memory-log]))

(defn- oldest-cursor
  [h]
  (:dao.stream/cursor (stream/cursor h :dao.stream/oldest)))

(defn- drain-stream
  [h cursor]
  (loop [cur cursor
         acc []]
    (let [r (stream/next h cur)]
      (if (= :dao.stream/ok (:dao.stream/outcome r))
        (recur (:dao.stream/cursor r) (conj acc (:dao.stream/value r)))
        {:cursor cur :values acc}))))

(defn create-indexer
  "Attach a `dao.space` + `dao.jing` indexer interpreter to `streams`.
   Options:
     :mode      :mem (default) or :dht
     :dht-opts  passed to `dao.space.dht/join` when :mode is :dht"
  [streams {:keys [mode dht-opts] :or {mode :mem}}]
  (let [dht-node (when (= mode :dht) (space-dht/join dht-opts))
        local-store (when dht-node (space-dht/local dht-node))
        jing-store (if (= mode :dht)
                     (space-dht/store dht-node)
                     (jing-mem/create-content-mem))
        recovery (:recovery local-store)
        intake (or (:jing-intake streams)
                   (:dao.stream/handle (memory-log/create! {:dao.stream/type :dao.stream/memory-log})))
        idx-sess (index/session {:mode :resolved
                                 :schema {}
                                 :branching-factor 32})
        jing-obs (jing/observer-state [{:stream intake
                                        :cursor (oldest-cursor intake)}])]
    {:mode mode
     :streams streams
     :local-store local-store
     :jing-store jing-store
     :jing-intake intake
     :recovery recovery
     :dht-node (atom dht-node)
     :state (atom {:index-session idx-sess
                   :jing-observer jing-obs
                   :manifest-address (:manifest recovery)
                   :cursors {:catalog (oldest-cursor (:catalog streams))
                             :inventory (oldest-cursor (:inventory streams))
                             :orders (oldest-cursor (:orders streams))
                             :baskets (oldest-cursor (:baskets streams))
                             :views (when (:views streams) (oldest-cursor (:views streams)))}})}))

(defn recovered-datoms
  "Datoms recovered from a durable directory store's persisted `HEAD`, or nil."
  [indexer]
  (let [ds (get-in indexer [:recovery :datoms])]
    (when (seq ds) ds)))

(defn- drain-jing-observer!
  [jing-store obs-state]
  (loop [obs obs-state
         last-addr nil]
    (let [res (jing/observe-step! jing-store obs)]
      (if (= :dao.stream/ok (:signal res))
        (recur (:state res) (:address res))
        {:observer (:state res) :last-address last-addr}))))

(defn- append-publication!
  "Resume at the first unaccepted payload on the replay indexer's intake."
  [intake state]
  (let [{:keys [payloads next]} (:pending-publication @state)]
    (loop [i next]
      (if (= i (count payloads))
        true
        (let [result (stream/append! intake (nth payloads i))]
          (case (when (stream/valid-outcome? :append! result)
                  (:dao.stream/outcome result))
            :dao.stream/ok (do
                             (swap! state assoc-in [:pending-publication :next] (inc i))
                             (recur (inc i)))
            :dao.stream/full false
            (throw (ex-info "replay publication intake refused"
                            {:result result :next i}))))))))


(defn step!
  "Fold newly observed transactions, deliver the publication to jing-intake,
   and advance the published manifest after materialization. A full intake
   retains the unaccepted suffix for the next step."
  [indexer now-ms]
  (let [{:keys [streams local-store jing-store jing-intake state dht-node]} indexer]
    (when-not (:pending-publication @state)
      (let [{:keys [index-session cursors]} @state
            domains (cond-> [:catalog :inventory :orders :baskets]
                      (:views streams) (conj :views))
            drained (mapv (fn [domain]
                            (drain-stream (get streams domain) (get cursors domain)))
                          domains)
            all-batches (sort-by #(get-in % [:dao.space/transaction :t] 0)
                                 (mapcat :values drained))]
        (when (seq all-batches)
          (let [publication (index/publish
                              (reduce index/fold-batch index-session all-batches))]
            (when-not (= :ok (:status publication))
              (throw (ex-info "replay index publication refused"
                              (select-keys publication [:status :reason :oversize]))))
            (swap! state assoc :pending-publication
                   (assoc publication
                          :next 0
                          :cursors (into cursors (map vector domains (map :cursor drained)))))))))
    (when-let [{:keys [manifest-address cursors] published-session :state}
               (:pending-publication @state)]
      (let [accepted? (append-publication! jing-intake state)
            {:keys [observer]} (drain-jing-observer! jing-store (:jing-observer @state))]
        (swap! state assoc :jing-observer observer)
        (when accepted?
          (index/read-manifest jing-store manifest-address)
          (when-let [head! (:head-fn local-store)]
            (head! manifest-address))
          (swap! state
                 (fn [s]
                   (-> s
                       (assoc :index-session published-session
                              :manifest-address manifest-address
                              :cursors cursors)
                       (dissoc :pending-publication))))
          (when-let [node @dht-node]
            (reset! dht-node (space-dht/announce! node manifest-address))))))
    (when-let [node @dht-node]
      (let [[node' _events] (space-dht/step node now-ms)]
        (reset! dht-node node')))
    indexer))

(defn close!
  [indexer]
  (if-let [node @(:dht-node indexer)]
    (space-dht/close! node)
    (jing/close! (:jing-store indexer))))

(defn db-value
  "Live `dao.space.index` covered-tree query value for `dao.space.query/q`."
  [indexer]
  (index/db-value (:index-session @(:state indexer))))

(defn manifest-address
  "Latest BLAKE3 content address of the published `dao.space` manifest in `dao.jing`."
  [indexer]
  (:manifest-address @(:state indexer)))

(defn published-db
  "Construct a `dao.space.query/published-db` directly from `dao.jing` via the
   latest manifest address—verifying durable content-addressed persistence."
  [indexer]
  (when-let [addr (manifest-address indexer)]
    (q/published-db (:jing-store indexer) addr)))

;; ---------------------------------------------------------------------------
;; Datalog Queries over the `dao.space` Materialized View
;; ---------------------------------------------------------------------------

(defn query-products
  [indexer]
  (let [view (q/current (db-value indexer))
        rows (-> (q/q '[:find ?e ?slug ?name ?kind ?cat ?algo ?vnd ?unit ?desc ?ing ?img ?fulf ?avail
                        :keys eid slug name kind category price-microalgo price-vnd unit
                              description ingredients image fulfillment available?
                        :where
                        [?e :product/slug ?slug]
                        [?e :product/name ?name]
                        [?e :product/kind ?kind]
                        [?e :product/category ?cat]
                        [?e :product/price-microalgo ?algo]
                        [?e :product/price-vnd ?vnd]
                        [?e :product/unit ?unit]
                        [?e :product/description ?desc]
                        [?e :product/ingredients ?ing]
                        [?e :product/image ?img]
                        [?e :product/fulfillment ?fulf]
                        [?e :product/available? ?avail]]
                      view)
                 q/collect)]
    (vec (sort-by :eid rows))))

(defn query-stock-map
  "Compute `{slug available-qty}` via Datalog over `inventory-stream` datoms."
  [indexer]
  (let [view (q/current (db-value indexer))
        rows (-> (q/q '[:find ?e ?slug ?delta
                        :where
                        [?e :inventory/slug ?slug]
                        [?e :inventory/delta ?delta]]
                      view)
                 q/collect)]
    (reduce (fn [acc [_ slug delta]]
              (update acc slug (fnil + 0) (long delta)))
            {}
            rows)))

(defn- decode-order-row
  [row]
  (assoc row :items (try (edn/read-string (:items-edn row))
                         (catch Exception _ []))))

(defn query-orders
  [indexer]
  (let [view (q/current (db-value indexer))
        rows (-> (q/q '[:find ?e ?oid ?wallet ?items ?algo ?vnd ?recip ?phone ?area ?addr ?notes ?tx ?status ?ts
                        :keys eid id wallet items-edn total-microalgo total-vnd recipient
                              phone delivery-area delivery-address notes tx-id status created-ms
                        :where
                        [?e :order/id ?oid]
                        [?e :order/wallet ?wallet]
                        [?e :order/items-edn ?items]
                        [?e :order/total-microalgo ?algo]
                        [?e :order/total-vnd ?vnd]
                        [?e :order/recipient ?recip]
                        [?e :order/phone ?phone]
                        [?e :order/delivery-area ?area]
                        [?e :order/delivery-address ?addr]
                        [?e :order/notes ?notes]
                        [?e :order/tx-id ?tx]
                        [?e :order/status ?status]
                        [?e :order/created-ms ?ts]]
                      view)
                 q/collect)]
    (->> rows
         (map decode-order-row)
         (sort-by :created-ms >)
         vec)))

(defn query-orders-by-wallet
  [indexer wallet]
  (if (str/blank? (str wallet))
    []
    (vec (filter #(= wallet (:wallet %)) (query-orders indexer)))))

(defn query-order
  [indexer order-id]
  (first (filter #(= order-id (:id %)) (query-orders indexer))))

(defn query-basket
  "Query a persistent basket by `basket-id` from the `dao.space` materialized view."
  [indexer basket-id]
  (when-not (str/blank? (str basket-id))
    (let [view (q/current (db-value indexer))
          rows (-> (q/q '[:find ?e ?items-edn ?updated-ms
                          :in $ ?bid
                          :where
                          [?e :basket/id ?bid]
                          [?e :basket/items-edn ?items-edn]
                          [?e :basket/updated-ms ?updated-ms]]
                        view (str basket-id))
                   q/collect)]
      (when-let [[eid items-edn updated-ms] (first rows)]
        {:eid eid
         :id (str basket-id)
         :items-edn items-edn
         :items (try (let [m (edn/read-string items-edn)]
                       (if (map? m) m {}))
                     (catch Exception _ {}))
         :updated-ms updated-ms}))))

(defn query-all-view-events
  "Query all normalized `:view.event/*` records from the `dao.space` index
   (or a supplied `db` such as `published-db`), deduplicated to one logical
   event per `:view.event/id` and sorted by `view-algebra/compare-view-event`."
  ([indexer]
   (query-all-view-events indexer (db-value indexer)))
  ([_indexer db]
   (if-not db
     []
     (let [view (q/current db)
           rows (-> (q/q '[:find ?e ?id ?sv ?vn ?op ?tier ?clock ?origin ?addr ?prev
                           :keys eid id schema-version view-name op tier clock origin address observed-prev
                           :where
                           [?e :view.event/id ?id]
                           [?e :view.event/schema-version ?sv]
                           [?e :view.event/view-name ?vn]
                           [?e :view.event/op ?op]
                           [?e :view.event/tier ?tier]
                           [?e :view.event/clock ?clock]
                           [?e :view.event/origin ?origin]
                           [?e :view.event/address ?addr]
                           [?e :view.event/observed-prev ?prev]]
                         view)
                    q/collect)
           by-id (reduce (fn [acc row]
                           (let [id (:id row)]
                             (if (contains? acc id)
                               acc
                               (assoc acc id row))))
                         {}
                         rows)]
       (vec (sort view-algebra/compare-view-event (vals by-id)))))))

(defn query-view-events
  "Query audit history for `view-name`, deduplicated by `:view.event/id` and
   sorted by `view-algebra/compare-view-event`."
  ([indexer view-name]
   (query-view-events indexer view-name (db-value indexer)))
  ([indexer view-name db]
   (vec (filter #(= view-name (:view-name %)) (query-all-view-events indexer db)))))
