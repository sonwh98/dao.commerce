(ns dao.commerce.catalog-view
  "Peer Interpreter 2: The Stream-Native Hiccup View Materializer.
   Attaches its own independent cursors to ALL four authoritative domain streams
   (`:catalog`, `:inventory`, `:orders`, `:baskets`) — never querying `dao.space`
   or `dao.commerce.indexer` — folds datoms into an immutable projection, and
   constructs HTML views as Hiccup data structures rendered via `stigmergy.ikota`."
  (:require [dao.commerce.streams :as streams]
            [clojure.edn :as edn]
            [clojure.string :as str]
            [dao.datom :as datom]
            [dao.stream :as stream]
            [stigmergy.ikota :as ikota]))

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

(defn esc
  "Escape HTML text and attribute values."
  [s]
  (-> (str s)
      (str/replace "&" "&amp;")
      (str/replace "<" "&lt;")
      (str/replace ">" "&gt;")
      (str/replace "\"" "&quot;")
      (str/replace "'" "&#39;")))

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

(defn- apply-entity-datom
  [state table attr->field [e a v _t m]]
  (if-let [field (get attr->field a)]
    (if (= m (:db/retract datom/reserved))
      (update-in state [table e] dissoc field)
      (-> state
          (assoc-in [table e :eid] e)
          (assoc-in [table e field] v)))
    state))

(defn- apply-catalog-datom
  [state datom]
  (apply-entity-datom state :by-eid product-attr->field datom))

(defn- apply-inventory-datom
  [state [e a v _t m]]
  (if (= m (:db/retract datom/reserved))
    state
    (case a
      :inventory/slug (assoc-in state [:inv-events e :slug] v)
      :inventory/delta (assoc-in state [:inv-events e :delta] (long v))
      state)))

(defn- apply-order-datom
  [state datom]
  (apply-entity-datom state :orders-by-eid order-attr->field datom))

(defn- apply-basket-datom
  [state datom]
  (apply-entity-datom state :baskets-by-eid basket-attr->field datom))

(defn product-card-hiccup
  "Build one product card as a Hiccup data structure for session `token`."
  [p token]
  (let [stock (:stock p)
        in-stock? (pos? stock)
        slug (esc (:slug p))
        tok (esc token)
        vnd (long (or (:price-vnd p) 0))]
    [:article {:class "product-card"}
     [:div {:class "product-media"}
      [:img {:src (esc (:image p))
             :alt (esc (:name p))
             :onerror (str "this.onerror=null;this.src='/images/" slug ".svg';")}]
      [:span {:class "kind-badge"} (esc (:kind p))]
      (if in-stock?
        [:span {:class "stock-badge"} (str stock " left")]
        [:span {:class "stock-badge sold-out"} "Sold out"])]
     [:div {:class "product-body"}
      [:div {:class "product-category"} (str (esc (:category p)) " &middot; " (esc (:unit p)))]
      [:h3 {:class "product-title"} (esc (:name p))]
      [:p {:class "product-desc"} (esc (:description p))]
      [:div {:class "product-meta"} (esc (:fulfillment p))]
      [:div {:class "product-footer"}
       [:div
        [:div {:class "price-algo"} (esc (streams/format-algo (:price-microalgo p)))]
        (when (pos? vnd)
          [:div {:class "price-vnd"} (str "~" (esc (streams/format-price-vnd vnd)))])]
       [:div {:style {:display "flex" :gap "0.4rem"}}
        [:button {:type "button"
                  :class "btn btn-outline btn-sm"
                  "data-on:click" (str "$act='item'; $arg='" slug "'; @post('/k/" tok "')")}
         "Details"]
        (if in-stock?
          [:button {:type "button"
                    :class "btn btn-primary btn-sm"
                    "data-on:click" (str "$act='add'; $arg='" slug "'; @post('/k/" tok "')")}
           "Add"]
          [:button {:type "button"
                    :class "btn btn-outline btn-sm"
                    :disabled "disabled"}
           "Sold out"])]]]]))

(defn- decode-items-edn
  [s fallback]
  (try
    (let [v (edn/read-string (str s))]
      (if (coll? v) v fallback))
    (catch Exception _ fallback)))

(defn- rebuild-derived
  "Materialize sorted products, live stock, categories, orders, baskets, and
   pre-rendered Hiccup card templates from the folded stream state."
  [{:keys [by-eid inv-events orders-by-eid baskets-by-eid] :as st}]
  (let [stock-by-slug (reduce (fn [acc {:keys [slug delta]}]
                                (if (and slug (number? delta))
                                  (update acc slug (fnil + 0) (long delta))
                                  acc))
                              {}
                              (vals inv-events))
        products (->> (vals by-eid)
                      (filter :slug)
                      (map (fn [p]
                             (assoc p :stock (max 0 (long (get stock-by-slug (:slug p) 0))))))
                      (sort-by :eid)
                      vec)
        available (vec (filter :available? products))
        by-slug (into {} (map (juxt :slug identity) products))
        categories (->> available (map :category) distinct sort vec)
        cards-by-slug (into {}
                            (map (fn [p]
                                   [(:slug p) (product-card-hiccup p "{{TOKEN}}")]))
                            products)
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
        baskets-by-id (into {}
                            (keep (fn [b]
                                    (when (:id b)
                                      [(:id b) (decode-items-edn (:items-edn b) {})])))
                            (vals baskets-by-eid))]
    (assoc st
           :stock stock-by-slug
           :products products
           :available available
           :by-slug by-slug
           :categories categories
           :cards-by-slug cards-by-slug
           :orders orders
           :orders-by-customer orders-by-customer
           :baskets-by-id baskets-by-id)))

(def initial-state
  "Pure, inert initial state for the stream-native Hiccup view reducer."
  {:by-eid {}
   :inv-events {}
   :orders-by-eid {}
   :baskets-by-eid {}
   :stock {}
   :products []
   :available []
   :by-slug {}
   :categories []
   :cards-by-slug {}
   :orders []
   :orders-by-customer {}
   :baskets-by-id {}
   :version 0})

(defn- tx-datoms
  [batch]
  (cond
    (and (map? batch) (contains? batch :dao.space/transaction))
    (get-in batch [:dao.space/transaction :datoms])
    (vector? batch) [batch]
    :else []))

(defn fold-domain-event
  "Pure reducer step for a `{:port :catalog|:inventory|:orders|:baskets :batch tx}`
   record from `:commerce/tx-log`. Returns the updated derived view state."
  [st {:keys [port batch]}]
  (let [apply-fn (case port
                   :catalog apply-catalog-datom
                   :inventory apply-inventory-datom
                   :orders apply-order-datom
                   :baskets apply-basket-datom
                   (fn [acc _] acc))
        ds (tx-datoms batch)]
    (if (seq ds)
      (-> (reduce apply-fn st ds)
          rebuild-derived
          (update :version inc))
      st)))

(defn create-materializer
  "Attach the stream-native Hiccup view materializer to all four domain streams."
  [streams]
  {:streams streams
   :state (atom (assoc initial-state
                       :cursors {:catalog (oldest-cursor (:catalog streams))
                                 :inventory (oldest-cursor (:inventory streams))
                                 :orders (oldest-cursor (:orders streams))
                                 :baskets (oldest-cursor (:baskets streams))}))})

(defn step!
  "Explicitly advance this interpreter's cursors over `:catalog`, `:inventory`,
   `:orders`, and `:baskets` and re-materialize the Hiccup view projection when
   new facts arrive. Returns true if the materialized view changed."
  [mat]
  (let [{:keys [streams state]} mat
        {:keys [cursors]} @state
        c-drain (drain-stream (:catalog streams) (:catalog cursors))
        i-drain (drain-stream (:inventory streams) (:inventory cursors))
        o-drain (drain-stream (:orders streams) (:orders cursors))
        b-drain (drain-stream (:baskets streams) (:baskets cursors))
        changed? (boolean (or (seq (:values c-drain))
                              (seq (:values i-drain))
                              (seq (:values o-drain))
                              (seq (:values b-drain))))]
    (when changed?
      (swap! state
             (fn [st]
               (let [st1 (reduce (fn [acc batch]
                                   (reduce apply-catalog-datom acc (tx-datoms batch)))
                                 st
                                 (:values c-drain))
                     st2 (reduce (fn [acc batch]
                                   (reduce apply-inventory-datom acc (tx-datoms batch)))
                                 st1
                                 (:values i-drain))
                     st3 (reduce (fn [acc batch]
                                   (reduce apply-order-datom acc (tx-datoms batch)))
                                 st2
                                 (:values o-drain))
                     st4 (reduce (fn [acc batch]
                                   (reduce apply-basket-datom acc (tx-datoms batch)))
                                 st3
                                 (:values b-drain))]
                 (-> st4
                     rebuild-derived
                     (update :version inc)
                     (assoc :cursors {:catalog (:cursor c-drain)
                                      :inventory (:cursor i-drain)
                                      :orders (:cursor o-drain)
                                      :baskets (:cursor b-drain)}))))))
    changed?))

(defn snapshot
  [mat]
  @(:state mat))

(defn catalog-grid-hiccup
  "Build the filtered catalog grid as a Hiccup data structure from the stream-folded view."
  [mat token category search]
  (let [{:keys [available]} (snapshot mat)
        q-low (str/lower-case (str/trim (str search)))
        shown (->> available
                   (filter (fn [p]
                             (and (or (str/blank? (str category)) (= category (:category p)))
                                  (or (str/blank? q-low)
                                      (str/includes? (str/lower-case (:name p)) q-low)
                                      (str/includes? (str/lower-case (:description p)) q-low)
                                      (str/includes? (str/lower-case (:ingredients p)) q-low)
                                      (str/includes? (str/lower-case (:kind p)) q-low))))))]
    (if (empty? shown)
      [:div {:class "panel"}
       [:p "No products or services match your current filter."]]
      (into [:section {:class "product-grid"}]
            (map #(product-card-hiccup % token) shown)))))

(defn render-catalog-grid
  "Render the Hiccup catalog grid to HTML via `stigmergy.ikota`."
  [mat token category search]
  (ikota/hiccup->html-str (catalog-grid-hiccup mat token category search)))
