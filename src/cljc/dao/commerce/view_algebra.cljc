(ns dao.commerce.view-algebra
  "Algebraic View Composition (⊕) for `dao.commerce`.

   Implements the closed set of join-semilattice merge laws from
   `docs/design/dao.stream.topology.md`:
   1. `:lww-slot`         — Last-Writer-Wins register with strict 4-level total
                            order (higher `:t` > `:retract` beats `:assert` on
                            tied `:t` > lexicographically greater `:writer` >
                            greater canonical CBOR bytes via `dao.jing/canonical-compare`)
                            and tombstone retention.
   2. `:event-sum-map`    — Convergent conflict-preserving event counter where
                            identical duplicate deltas are idempotent and distinct
                            deltas for the same `<event-id>` converge via set union
                            to `{:status :conflict :deltas #{...}}`.
   3. `:keyed-collection` — Pointwise `:lww-slot` map over keyed entities/attributes.

   Every merge law is associative, commutative, and idempotent across arbitrary
   fragment arrival orderings, repeated deliveries, and conflicting deltas."
  (:require [clojure.edn :as edn]
            [clojure.set :as set]
            [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.chp :as chp]
            [dao.datom :as datom]
            [dao.jing :as jing]))

;; ---------------------------------------------------------------------------
;; 1. :lww-slot — Strict 4-Level Total Order with Tombstone Precedence
;; ---------------------------------------------------------------------------

(defn- op-rank
  [op]
  (if (= :retract op) 1 0))

(defn compare-lww
  "Strict 4-level total order over two `:lww-slot` entries:
   1. Higher `:t` wins.
   2. Tied `:t`: `:retract` beats `:assert`.
   3. Tied `:t` & `:op`: lexicographically greater `:writer` wins.
   4. Tied `:t`, `:op`, & `:writer`: greater canonical CBOR bytes wins.
   Returns positive when `a` beats `b`, negative when `b` beats `a`, 0 iff identical."
  [a b]
  (let [c-t (compare (long (or (:t a) 0)) (long (or (:t b) 0)))]
    (if-not (zero? c-t)
      c-t
      (let [c-op (compare (op-rank (:op a)) (op-rank (:op b)))]
        (if-not (zero? c-op)
          c-op
          (let [c-w (compare (str (:writer a)) (str (:writer b)))]
            (if-not (zero? c-w)
              c-w
              (jing/canonical-compare a b))))))))

(defn merge-lww-slot
  "Join two `:lww-slot` entries. Associative, commutative, and idempotent."
  [a b]
  (cond
    (nil? a) b
    (nil? b) a
    (>= (compare-lww a b) 0) a
    :else b))

;; ---------------------------------------------------------------------------
;; 2. :event-sum-map — Convergent Conflict-Preserving Event Counter
;; ---------------------------------------------------------------------------

(defn- deltas-of
  [entry]
  (if (= :conflict (:status entry))
    (set (:deltas entry))
    #{(long (:delta entry))}))

(defn merge-event-entry
  "Join two event-counter entries for the same `<event-id>`.
   Identical clean deltas stay `{:status :ok :delta d}`; distinct deltas or
   either side `:conflict` converge to `{:status :conflict :deltas #{...}}`."
  [a b]
  (cond
    (nil? a) b
    (nil? b) a
    (and (= :ok (:status a))
         (= :ok (:status b))
         (= (long (:delta a)) (long (:delta b))))
    {:status :ok :delta (long (:delta a))}
    :else
    {:status :conflict
     :deltas (set/union (deltas-of a) (deltas-of b))}))

(defn merge-event-sum-map
  "Pointwise join of two `{event-id -> entry}` maps."
  [a b]
  (merge-with merge-event-entry (or a {}) (or b {})))

(defn project-event-sum
  "Project an `:event-sum-map` into `{:qty <non-neg-int> :conflicts {eid #{...}}}`.
   Conflicting events contribute 0 to `:qty` and surface deterministically."
  [event-map]
  (let [{:keys [sum conflicts]}
        (reduce-kv (fn [acc eid entry]
                     (if (= :conflict (:status entry))
                       (assoc-in acc [:conflicts eid] (set (:deltas entry)))
                       (update acc :sum + (long (:delta entry)))))
                   {:sum 0 :conflicts {}}
                   (or event-map {}))]
    {:qty (max 0 sum)
     :conflicts conflicts}))

;; ---------------------------------------------------------------------------
;; 3. :keyed-collection & Storefront Fragment Join (⊕)
;; ---------------------------------------------------------------------------

(defn merge-keyed-collection
  "Pointwise `:lww-slot` join over `{k -> lww-entry}`."
  [a b]
  (merge-with merge-lww-slot (or a {}) (or b {})))

(defn- view-op-rank
  [op]
  (if (= :withdraw op) 1 0))

(defn compare-view-event
  "Portable strict 5-level total order over normalized complete `.chp` events:
   1. Higher `:tier` wins (`1` authored > `0` packaged baseline).
   2. Higher `:clock` wins (exact integer in `[0, 2^53 - 1]`).
   3. Tied `[tier clock]`: `:withdraw` (1) beats `:publish` (0).
   4. Tied `[tier clock op]`: greater `:origin` via `dao.jing/canonical-compare`.
   5. Tied `[tier clock op origin]`: greater `:id` via `dao.jing/canonical-compare`."
  [a b]
  (let [c-tier (compare (long (or (:tier a) 0)) (long (or (:tier b) 0)))]
    (if-not (zero? c-tier)
      c-tier
      (let [c-clock (compare (long (or (:clock a) 0)) (long (or (:clock b) 0)))]
        (if-not (zero? c-clock)
          c-clock
          (let [c-op (compare (view-op-rank (:op a)) (view-op-rank (:op b)))]
            (if-not (zero? c-op)
              c-op
              (let [c-org (jing/canonical-compare (str (:origin a)) (str (:origin b)))]
                (if-not (zero? c-org)
                  c-org
                  (jing/canonical-compare (:id a) (:id b)))))))))))

(defn merge-view-event
  "Join two complete `.chp` events for the same view name.
   Associative, commutative, and idempotent."
  [a b]
  (cond
    (nil? a) b
    (nil? b) a
    (>= (compare-view-event a b) 0) a
    :else b))

(defn merge-view-events
  "Pointwise whole-event join over `{view-name -> event}`."
  [a b]
  (merge-with merge-view-event (or a {}) (or b {})))

(def empty-algebra-state
  "Identity element for `compose-state` (⊕)."
  {:products    {}
   :inventory   {}
   :orders      {}
   :baskets     {}
   :slots       {}
   :view-events {}})

(defn compose-state
  "Algebraic join `a ⊕ b` over two storefront view states or fragments.
   Associative, commutative, and idempotent."
  [a b]
  (let [a (or a empty-algebra-state)
        b (or b empty-algebra-state)]
    {:products    (merge-keyed-collection (:products a) (:products b))
     :inventory   (merge-with merge-event-sum-map (:inventory a) (:inventory b))
     :orders      (merge-keyed-collection (:orders a) (:orders b))
     :baskets     (merge-keyed-collection (:baskets a) (:baskets b))
     :slots       (merge-keyed-collection (:slots a) (:slots b))
     :view-events (merge-view-events (:view-events a) (:view-events b))}))

;; ---------------------------------------------------------------------------
;; Transaction Batch -> Algebraic Fragment Extractors (Pure Stateless)
;; ---------------------------------------------------------------------------

(def ^:private product-attr->field
  {:product/slug :slug
   :product/name :name
   :product/kind :kind
   :product/category :category
   :product/price-microalgo :price-microalgo
   :product/price-vnd :price-vnd
   :product/unit :unit
   :product/description :description
   :product/ingredients :ingredients
   :product/image :image
   :product/fulfillment :fulfillment
   :product/available? :available?})

(def ^:private order-attr->field
  {:order/id :id
   :order/wallet :wallet
   :order/items-edn :items-edn
   :order/total-microalgo :total-microalgo
   :order/total-vnd :total-vnd
   :order/recipient :recipient
   :order/phone :phone
   :order/delivery-area :delivery-area
   :order/delivery-address :delivery-address
   :order/notes :notes
   :order/tx-id :tx-id
   :order/status :status
   :order/created-ms :created-ms})

(def ^:private basket-attr->field
  {:basket/id :id
   :basket/items-edn :items-edn
   :basket/updated-ms :updated-ms})

(defn- tx-datoms
  [batch]
  (cond
    (and (map? batch) (contains? batch :dao.space/transaction))
    (get-in batch [:dao.space/transaction :datoms])
    (vector? batch) [batch]
    :else []))

(defn- datoms->lww-entries
  "Collapse one atomic transaction's datoms for `attr->field` into a map of
   `{[eid field] -> {:t t :writer writer :op :assert|:retract :value v}}`.
   Within a single atomic transaction at the same `t`, an assertion paired with
   a retraction of the old value is a replacement (`:assert` of the new value)."
  [datoms attr->field writer]
  (reduce (fn [acc [e a v t m]]
            (if-let [field (get attr->field a)]
              (let [k [e field]
                    retract? (= m (:db/retract datom/reserved))
                    prev (get acc k)]
                (cond
                  ;; Replacement inside the same atomic tx: assert wins over retract at same t
                  (and retract? prev (= (:t prev) t) (= :assert (:op prev)))
                  acc

                  (and (not retract?) prev (= (:t prev) t) (= :retract (:op prev)))
                  (assoc acc k {:t (long t) :writer writer :op :assert :value v})

                  :else
                  (let [entry {:t (long t)
                               :writer writer
                               :op (if retract? :retract :assert)
                               :value (when-not retract? v)}]
                    (assoc acc k (merge-lww-slot prev entry)))))
              acc))
          {}
          datoms))

(defn- datoms->inventory-fragment
  "Convert `:inventory` datoms from one atomic transaction into
   `{slug {event-id {:status :ok :delta d}}}`."
  [datoms]
  (let [by-eid (reduce (fn [acc [e a v _t m]]
                         (if (= m (:db/retract datom/reserved))
                           acc
                           (case a
                             :inventory/slug (assoc-in acc [e :slug] v)
                             :inventory/delta (assoc-in acc [e :delta] (long v))
                             acc)))
                       {}
                       datoms)]
    (reduce-kv (fn [acc eid {:keys [slug delta]}]
                 (if (and slug (number? delta))
                   (assoc-in acc [slug (str "inv-" eid)] {:status :ok :delta (long delta)})
                   acc))
               {}
               by-eid)))

(defn catalog-tx->fragment
  "Pure stateless interpreter (`:commerce/view-catalog`):
   Converts `:catalog` and `:inventory` transactions into algebraic fragments."
  [{:keys [port batch]}]
  (let [ds (tx-datoms batch)]
    (case port
      :catalog
      (let [prods (datoms->lww-entries ds product-attr->field "view/catalog")]
        (when (seq prods) {:products prods}))

      :inventory
      (let [inv (datoms->inventory-fragment ds)]
        (when (seq inv) {:inventory inv}))

      nil)))

(defn orders-tx->fragment
  "Pure stateless interpreter (`:commerce/view-orders`):
   Converts `:orders` and `:baskets` transactions into algebraic fragments."
  [{:keys [port batch]}]
  (let [ds (tx-datoms batch)]
    (case port
      :orders
      (let [ords (datoms->lww-entries ds order-attr->field "view/orders")]
        (when (seq ords) {:orders ords}))

      :baskets
      (let [bsks (datoms->lww-entries ds basket-attr->field "view/orders")]
        (when (seq bsks) {:baskets bsks}))

      nil)))

(def ^:private view-event-attr->field
  {:view.event/id             :id
   :view.event/schema-version :schema-version
   :view.event/view-name      :view-name
   :view.event/op             :op
   :view.event/tier           :tier
   :view.event/clock          :clock
   :view.event/origin         :origin
   :view.event/address        :address
   :view.event/observed-prev  :observed-prev})

(defn view-tx->fragment
  "Pure stateless interpreter (`:commerce/view-publications`):
   Reconstructs complete normalized `:view.event/*` assertion batches from `:views`,
   validates each event's canonical `:id`, and folds pointwise by `:view-name`."
  [{:keys [port batch]}]
  (when (= port :views)
    (let [ds (tx-datoms batch)
          by-eid (reduce (fn [acc [e a v _t m]]
                           (if (= m (:db/retract datom/reserved))
                             acc
                             (if-let [field (get view-event-attr->field a)]
                               (assoc-in acc [e field] v)
                               acc)))
                         {}
                         ds)
          folded (reduce-kv (fn [acc _eid raw-ev]
                              (try
                                (let [ev (chp/validate-event raw-ev)
                                      vn (:view-name ev)]
                                  (update acc vn merge-view-event ev))
                                (catch #?(:clj Throwable :default :default) _
                                  acc)))
                            {}
                            by-eid)]
      (when (seq folded)
        {:view-events folded}))))

;; ---------------------------------------------------------------------------
;; Algebraic State -> Materialized Storefront Snapshot & Portable Component Refs
;; ---------------------------------------------------------------------------

(defn- decode-items-edn
  [s fallback]
  (try
    (let [v (edn/read-string (str s))]
      (if (coll? v) v fallback))
    (catch Exception _ fallback)))

(defn- materialize-entities
  "Group non-retracted `{[eid field] -> lww-entry}` into `{eid {:eid eid ...}}`."
  [lww-map]
  (reduce-kv (fn [acc [eid field] {:keys [op value]}]
               (if (= :retract op)
                 acc
                 (-> acc
                     (assoc-in [eid :eid] eid)
                     (assoc-in [eid field] value))))
             {}
             (or lww-map {})))

(defn project-view-state
  "Project the converged algebraic semilattice state into the storefront view
   snapshot (products, live stock, conflict diagnostics, portable `ikota`
   component refs, pre-built Hiccup cards, orders, baskets, and active slots)."
  [algebra-state version]
  (let [inv-projected (into {}
                            (map (fn [[slug ev-map]]
                                   [slug (project-event-sum ev-map)]))
                            (:inventory algebra-state))
        stock-by-slug (into {} (map (fn [[slug {:keys [qty]}]] [slug qty])) inv-projected)
        stock-conflicts (into {} (keep (fn [[slug {:keys [conflicts]}]]
                                         (when (seq conflicts) [slug conflicts])))
                              inv-projected)
        by-eid (materialize-entities (:products algebra-state))
        products (->> (vals by-eid)
                      (filter :slug)
                      (map (fn [p]
                             (assoc p :stock (max 0 (long (get stock-by-slug (:slug p) 0))))))
                      (sort-by :eid)
                      vec)
        available (vec (filter :available? products))
        by-slug (into {} (map (juxt :slug identity) products))
        categories (->> available (map :category) distinct sort vec)
        component-refs (into {}
                             (map (fn [p]
                                    [(:slug p)
                                     {:component/ref :dao.commerce.catalog-view/product-card
                                      :component/props p}]))
                             products)
        cards-by-slug (into {}
                            (map (fn [p]
                                   [(:slug p) (catalog-view/product-card-hiccup p "{{TOKEN}}")]))
                            products)
        orders-by-eid (materialize-entities (:orders algebra-state))
        orders (->> (vals orders-by-eid)
                    (filter :id)
                    (map (fn [o]
                           (assoc o :items (decode-items-edn (:items-edn o) []))))
                    (sort-by #(long (or (:created-ms %) 0)) >)
                    vec)
        orders-by-customer (reduce (fn [acc o]
                                     (update acc (:wallet o) (fnil conj []) o))
                                   {}
                                   orders)
        baskets-by-eid (materialize-entities (:baskets algebra-state))
        baskets-by-id (into {}
                            (keep (fn [b]
                                    (when (:id b)
                                      [(:id b) (decode-items-edn (:items-edn b) {})])))
                            (vals baskets-by-eid))
        active-slots (into {}
                           (keep (fn [[slot-k {:keys [op component value]}]]
                                   (when (= :assert op)
                                     [slot-k (or component value)])))
                           (:slots algebra-state))
        view-winners (or (:view-events algebra-state) {})
        active-views (into {}
                           (keep (fn [[vn ev]]
                                   (when (= :publish (:op ev))
                                     [vn ev])))
                           view-winners)]
    {:algebra algebra-state
     :stock stock-by-slug
     :stock-conflicts stock-conflicts
     :products products
     :available available
     :by-slug by-slug
     :categories categories
     :component-refs component-refs
     :cards-by-slug cards-by-slug
     :orders orders
     :orders-by-customer orders-by-customer
     :baskets-by-id baskets-by-id
     :slots active-slots
     :view-winners view-winners
     :views active-views
     :version version}))
