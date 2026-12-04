(ns dao.commerce.catalog-view
  "Peer Interpreter 2: The Catalog & Inventory HTML Materializer.
   Attaches its own independent cursors to `catalog-stream` and
   `inventory-stream` (never querying `dao.space`!), folds datoms into an
   immutable catalog + live-stock projection, and pre-materializes HTML
   fragments ready for Datastar SSE."
  (:require [dao.commerce.streams :as streams]
            [clojure.string :as str]
            [dao.datom :as datom]
            [dao.stream :as stream]))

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

(defn- esc
  [s]
  (-> (str s)
      (str/replace "&" "&amp;")
      (str/replace "<" "&lt;")
      (str/replace ">" "&gt;")
      (str/replace "\"" "&quot;")
      (str/replace "'" "&#39;")))

(def ^:private attr->field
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

(defn- apply-catalog-datom
  [state [e a v _t m]]
  (if-let [field (get attr->field a)]
    (if (= m (:db/retract datom/reserved))
      (update-in state [:by-eid e] dissoc field)
      (-> state
          (assoc-in [:by-eid e :eid] e)
          (assoc-in [:by-eid e field] v)))
    state))

(defn- apply-inventory-datom
  [state [e a v _t m]]
  (if (= m (:db/retract datom/reserved))
    state
    (case a
      :inventory/slug (assoc-in state [:inv-events e :slug] v)
      :inventory/delta (assoc-in state [:inv-events e :delta] (long v))
      state)))

(defn- rebuild-derived
  "Materialize sorted product list, live stock map, categories, and
   pre-rendered per-product HTML card templates from the folded stream state."
  [{:keys [by-eid inv-events] :as st}]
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
        ;; Pre-materialize each card's static HTML shell with a `{{TOKEN}}` slot
        ;; so per-session projection is a fast string substitution, never a DB query.
        cards-by-slug
        (into {}
              (map (fn [p]
                     (let [stock (:stock p)
                           in-stock? (pos? stock)
                           stock-badge (if in-stock?
                                         (str "<span class=\"stock-badge\">" stock " left</span>")
                                         "<span class=\"stock-badge sold-out\">Sold out</span>")
                           add-btn (if in-stock?
                                     (str "<button type=\"button\" class=\"btn btn-primary btn-sm\" "
                                          "data-on:click=\"$act='add'; $arg='" (esc (:slug p))
                                          "'; @post('/k/{{TOKEN}}')\">Add</button>")
                                     "<button type=\"button\" class=\"btn btn-outline btn-sm\" disabled>Sold out</button>")]
                       [(:slug p)
                        (str "<article class=\"product-card\">"
                             "<div class=\"product-media\">"
                             "<img src=\"" (esc (:image p)) "\" alt=\"" (esc (:name p))
                             "\" onerror=\"this.onerror=null;this.src='/images/" (esc (:slug p)) ".svg';\">"
                             "<span class=\"kind-badge\">" (esc (:kind p)) "</span>"
                             stock-badge
                             "</div>"
                             "<div class=\"product-body\">"
                             "<div class=\"product-category\">" (esc (:category p)) " &middot; " (esc (:unit p)) "</div>"
                             "<h3 class=\"product-title\">" (esc (:name p)) "</h3>"
                             "<p class=\"product-desc\">" (esc (:description p)) "</p>"
                             "<div class=\"product-meta\">" (esc (:fulfillment p)) "</div>"
                             "<div class=\"product-footer\">"
                             "<div>"
                             "<div class=\"price-algo\">" (esc (streams/format-algo (:price-microalgo p))) "</div>"
                             (when (pos? (long (or (:price-vnd p) 0)))
                               (str "<div class=\"price-vnd\">~" (esc (streams/format-price-vnd (:price-vnd p))) "</div>"))
                             "</div>"
                             "<div style=\"display:flex;gap:0.4rem;\">"
                             "<button type=\"button\" class=\"btn btn-outline btn-sm\" "
                             "data-on:click=\"$act='item'; $arg='" (esc (:slug p))
                             "'; @post('/k/{{TOKEN}}')\">Details</button>"
                             add-btn
                             "</div></div></div></article>")])))
              products)]
    (assoc st
           :stock stock-by-slug
           :products products
           :available available
           :by-slug by-slug
           :categories categories
           :cards-by-slug cards-by-slug)))

(defn create-materializer
  "Attach the HTML catalog & inventory materializer to `streams`."
  [streams]
  {:streams streams
   :state (atom {:by-eid {}
                 :inv-events {}
                 :stock {}
                 :products []
                 :available []
                 :by-slug {}
                 :categories []
                 :cards-by-slug {}
                 :version 0
                 :cursors {:catalog (oldest-cursor (:catalog streams))
                           :inventory (oldest-cursor (:inventory streams))}})})

(defn- tx-datoms
  [batch]
  (cond
    (and (map? batch) (contains? batch :dao.space/transaction))
    (get-in batch [:dao.space/transaction :datoms])
    (vector? batch) [batch]
    :else []))

(defn step!
  "Explicitly advance this interpreter's cursors over `catalog-stream` and
   `inventory-stream` and re-materialize the HTML catalog & stock view when
   new facts arrive. Returns true if the materialized view changed."
  [mat]
  (let [{:keys [streams state]} mat
        {:keys [cursors]} @state
        c-drain (drain-stream (:catalog streams) (:catalog cursors))
        i-drain (drain-stream (:inventory streams) (:inventory cursors))
        changed? (boolean (or (seq (:values c-drain)) (seq (:values i-drain))))]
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
                                 (:values i-drain))]
                 (-> st2
                     rebuild-derived
                     (update :version inc)
                     (assoc :cursors {:catalog (:cursor c-drain)
                                      :inventory (:cursor i-drain)}))))))
    changed?))

(defn snapshot
  [mat]
  @(:state mat))

(defn render-catalog-grid
  "Project the pre-materialized product cards matching `category` and `search`
   for session `token`."
  [mat token category search]
  (let [{:keys [available cards-by-slug]} (snapshot mat)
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
      "<div class=\"panel\"><p>No products or services match your current filter.</p></div>"
      (str "<section class=\"product-grid\">"
           (apply str
                  (map (fn [p]
                         (str/replace (get cards-by-slug (:slug p) "")
                                      "{{TOKEN}}"
                                      (esc token)))
                       shown))
           "</section>"))))
