(ns dao.commerce.streams
  "Append-only authoritative domain streams for dao.commerce on `dao.stream`.
   These complete-history logs are the sole source of truth; both `dao.space`
   (covered B-tree indexes in `dao.jing`) and the storefront HTML catalog &
   inventory view are independent materialized views observing these streams."
  (:require [clojure.string :as str]
            [dao.datom :as datom]
            [dao.space.transact :as transact]
            [dao.stream :as stream]
            [dao.stream.memory-log :as memory-log]))

(def schema-tx
  [{:db/id "attr_product_slug" :db/ident :product/slug :db/unique :db.unique/identity}
   {:db/id "attr_order_id" :db/ident :order/id :db/unique :db.unique/identity}
   {:db/id "attr_basket_id" :db/ident :basket/id :db/unique :db.unique/identity}
   {:db/id "attr_view_event_id" :db/ident :view.event/id :db/unique :db.unique/identity}])

(def seed-products
  [{:slug "highland-country-sourdough"
    :name "Highland Country Sourdough"
    :kind "bread"
    :category "Artisan Breads"
    :price-microalgo 12000000
    :price-vnd 155000
    :unit "750g boule"
    :initial-stock 12
    :description "Our signature 36-hour cold-fermented sourdough baked in stone deck ovens and dispatched overnight in chilled linen crates across Da Lat."
    :ingredients "Organic stone-milled wheat, whole dark rye, sea salt, 14-year family starter"
    :image "/images/highland-country-sourdough.jpg"
    :fulfillment "Da Lat Bake -> Local Cold-Chain"
    :available? true}
   {:slug "dalat-pine-honey-oat-miche"
    :name "Da Lat Pine-Honey & Oat Miche"
    :kind "bread"
    :category "Artisan Breads"
    :price-microalgo 14500000
    :price-vnd 185000
    :unit "900g miche"
    :initial-stock 8
    :description "Tender porridge-folded whole grain loaf sweetened gently with wildflower highland honey and rolled toasted oats."
    :ingredients "Whole wheat, toasted rolled oats, Lam Dong wildflower honey, malted barley"
    :image "/images/dalat-pine-honey-oat-miche.jpg"
    :fulfillment "Da Lat Bake -> Local Cold-Chain"
    :available? true}
   {:slug "heritage-seeded-multigrain"
    :name "Heritage Seeded Multigrain Loaf"
    :kind "bread"
    :category "Artisan Breads"
    :price-microalgo 13000000
    :price-vnd 168000
    :unit "700g tin loaf"
    :initial-stock 10
    :description "Deeply nutty, crusted in golden flax, roasted pumpkin, sunflower, and black sesame seeds for misty highland mornings."
    :ingredients "Whole spelt, heritage red wheat, flaxseed, pumpkin seeds, sunflower, black sesame"
    :image "/images/heritage-seeded-multigrain.jpg"
    :fulfillment "Da Lat Bake -> Local Cold-Chain"
    :available? true}
   {:slug "cardamom-brown-butter-brioche"
    :name "Cardamom Brown-Butter Morning Knots"
    :kind "pastry"
    :category "Morning Pastries"
    :price-microalgo 9500000
    :price-vnd 125000
    :unit "box of 4"
    :initial-stock 15
    :description "Hand-twisted sourdough brioche knots brushed with browned cultured butter, freshly cracked green cardamom, and raw cane sugar."
    :ingredients "Unbleached bread flour, cultured butter, free-range eggs, green cardamom, cane sugar"
    :image "/images/cardamom-brown-butter-brioche.jpg"
    :fulfillment "Da Lat Bake -> Local Cold-Chain"
    :available? true}
   {:slug "stone-milled-grain-trio"
    :name "Stone-Milled Khorasan & Rye Flour Trio"
    :kind "grain"
    :category "Wholesome Grains"
    :price-microalgo 18000000
    :price-vnd 230000
    :unit "3 x 500g bags"
    :initial-stock 20
    :description "Freshly stone-milled whole grain flours packed immediately after milling to preserve natural oils and sweet wheat aroma."
    :ingredients "100% whole Khorasan wheat, dark rye, and heirloom red fife grain"
    :image "/images/stone-milled-grain-trio.jpg"
    :fulfillment "Highland Mill -> Da Lat Express"
    :available? true}
   {:slug "weekly-dalat-bread-box"
    :name "Weekly Da Lat Highland Bread Subscription"
    :kind "service"
    :category "Services & Subscriptions"
    :price-microalgo 45000000
    :price-vnd 580000
    :unit "4 weekly deliveries"
    :initial-stock 6
    :description "Two freshly baked seasonal loaves delivered every Saturday morning to your Da Lat home, cafe, or homestay."
    :ingredients "Includes 8 artisan loaves/month + priority seasonal pastry add-ons"
    :image "/images/weekly-dalat-bread-box.jpg"
    :fulfillment "Recurring Weekly Da Lat Delivery"
    :available? true}
   {:slug "sourdough-mentorship-session"
    :name "Private Sourdough & Grain Workshop"
    :kind "service"
    :category "Services & Subscriptions"
    :price-microalgo 35000000
    :price-vnd 450000
    :unit "90-min 1-on-1 session"
    :initial-stock 4
    :description "Hands-on baking consultation covering wild fermentation, highland humidity adjustments, and building a home grain mill routine."
    :ingredients "Live 1-on-1 session + dao.commerce dehydrated family starter mailed to your door"
    :image "/images/sourdough-mentorship-session.jpg"
    :fulfillment "Scheduled Online or Da Lat Kitchen Service"
    :available? true}])

(def valid-order-statuses
  ["paid" "baking" "in-transit" "delivered" "cancelled"])

(def delivery-areas
  ["Da Lat — Xuan Truong"
   "Da Lat — Ward 1 (Center)"
   "Da Lat — Ward 3 (Pine Hills)"
   "Da Lat — Tuyen Lam Lake"
   "Da Lat — Ward 8 & 9"
   "Da Lat — Bakery Pickup"])

(defn valid-algo-address?
  [addr]
  (boolean (and (string? addr)
                (re-matches #"[A-Z2-7]{58}" (str/trim addr)))))

(defn short-wallet
  [addr]
  (if (and (string? addr) (>= (count addr) 12))
    (str (subs addr 0 6) "..." (subs addr (- (count addr) 4)))
    (str addr)))

(defn format-algo
  [microalgo]
  (let [n (long (or microalgo 0))
        whole (quot n 1000000)
        frac (quot (mod (abs n) 1000000) 10000)
        frac-str (if (< frac 10) (str "0" frac) (str frac))]
    (str whole "." frac-str " ALGO")))

(defn format-price-vnd
  [vnd]
  (let [s (str (long (or vnd 0)))
        n (count s)
        parts (loop [i n acc ()]
                (if (<= i 3)
                  (cons (subs s 0 i) acc)
                  (recur (- i 3) (cons (subs s (- i 3) i) acc))))]
    (str (str/join "," parts) " VND")))

(defn slugify
  [s]
  (let [clean (-> (str s)
                  str/lower-case
                  (str/replace #"[^a-z0-9]+" "-")
                  (str/replace #"^-+|-+$" ""))]
    (if (str/blank? clean) "product" clean)))

(defn- new-log!
  []
  (:dao.stream/handle (memory-log/create! {:dao.stream/type :dao.stream/memory-log})))

(defn append-tx!
  "Append one atomic `{:dao.space/transaction {:t n :datoms [...]}}` record to
   `stream-handle`. Every datom carries the transaction's logical `t`."
  [stream-handle t datoms]
  (let [ds (vec datoms)]
    (when (seq ds)
      (let [res (stream/append! stream-handle {:dao.space/transaction {:t t :datoms ds}})]
        (when-not (= :dao.stream/ok (:dao.stream/outcome res))
          (throw (ex-info "Failed to append transaction to domain stream"
                          {:result res :t t})))
        res))))

(defn- seed-product-datoms
  [t start-eid products]
  (loop [ps products
         eid start-eid
         cat-datoms []
         inv-datoms []]
    (if-let [p (first ps)]
      (let [p-ds [[eid :product/slug (:slug p) t datom/default-op]
                  [eid :product/name (:name p) t datom/default-op]
                  [eid :product/kind (or (:kind p) "bread") t datom/default-op]
                  [eid :product/category (or (:category p) "Artisan Breads") t datom/default-op]
                  [eid :product/price-microalgo (long (or (:price-microalgo p) 0)) t datom/default-op]
                  [eid :product/price-vnd (long (or (:price-vnd p) 0)) t datom/default-op]
                  [eid :product/unit (or (:unit p) "1 item") t datom/default-op]
                  [eid :product/description (or (:description p) "") t datom/default-op]
                  [eid :product/ingredients (or (:ingredients p) "") t datom/default-op]
                  [eid :product/image (or (:image p) "/images/dao-commerce.jpg") t datom/default-op]
                  [eid :product/fulfillment (or (:fulfillment p) "Da Lat Bake -> Local Cold-Chain") t datom/default-op]
                  [eid :product/available? (if (some? (:available? p)) (boolean (:available? p)) true) t datom/default-op]]
            inv-eid (+ eid 10000)
            i-ds [[inv-eid :inventory/slug (:slug p) (inc t) datom/default-op]
                  [inv-eid :inventory/delta (long (or (:initial-stock p) 10)) (inc t) datom/default-op]
                  [inv-eid :inventory/reason "initial-bake-batch" (inc t) datom/default-op]]]
        (recur (rest ps) (inc eid) (into cat-datoms p-ds) (into inv-datoms i-ds)))
      {:catalog-datoms cat-datoms
       :inventory-datoms inv-datoms
       :next-eid eid})))

(defn create-empty-domain-streams
  "Create empty append-only domain streams (`:catalog`, `:inventory`, `:orders`,
   `:baskets`, `:views`, `:jing-intake`) with a fresh clock."
  []
  {:catalog (new-log!)
   :inventory (new-log!)
   :orders (new-log!)
   :baskets (new-log!)
   :views (new-log!)
   :jing-intake (new-log!)
   :clock (atom {:next-t 1 :next-eid datom/first-user-id :order-seq 0})})

(defn writer-for
  "Return the writer handle for domain stream `k`.
   For flow-managed stream maps (`:flow-managed? true` or `:writers` present),
   strictly requires the Flow-minted fenceable `:boundary` writer and throws if
   missing—never falling back to a raw writable handle."
  [streams k]
  (if (or (:flow-managed? streams) (contains? streams :writers))
    (or (get-in streams [:writers k])
        (throw (ex-info "Missing Flow-minted boundary writer for domain stream"
                        {:stream k :available (keys (:writers streams))})))
    (get streams k)))

(defn seed-domain-streams!
  "Seed initial schema, catalog products, and initial inventory batches into `streams`."
  [streams {:keys [products] :or {products seed-products}}]
  (let [schema-res (transact/prepare-tx {:base-datoms []
                                         :tx-data schema-tx
                                         :next-t 1
                                         :next-eid datom/first-user-id})
        schema-ds (vec (filter #(integer? (first %)) (:datoms schema-res)))
        start-eid (+ datom/first-user-id 16)
        {:keys [catalog-datoms inventory-datoms next-eid]}
        (seed-product-datoms 1 start-eid products)]
    (append-tx! (writer-for streams :catalog) 1 (into schema-ds catalog-datoms))
    (append-tx! (writer-for streams :inventory) 2 inventory-datoms)
    (reset! (:clock streams) {:next-t 3 :next-eid (+ next-eid 100) :order-seq 0})
    streams))

(defn- datom->stream-key
  [[_e a _v _t _m]]
  (case (namespace a)
    "inventory" :inventory
    "order" :orders
    "basket" :baskets
    "view.event" :views
    :catalog))

(defn- parse-order-seq
  [order-id]
  (when-let [[_ digits] (re-matches #"FL-(\d+)" (str order-id))]
    (let [n (try (Long/parseLong digits) (catch Exception _ 0))]
      (max 0 (- n 1000)))))

(defn restore-domain-streams!
  "Replay recovered `dao.space` datoms from a durable store into `streams` in
   logical `t` order and restore the stream clock (`next-t`, `next-eid`, `order-seq`)."
  [streams datoms]
  (let [grouped (group-by (fn [d] [(datom->stream-key d) (nth d 3)]) datoms)
        ordered (sort-by (fn [[[_k t] _ds]] t) grouped)
        max-t (reduce max 0 (map #(nth % 3) datoms))
        max-eid (reduce max datom/first-user-id (map #(nth % 0) datoms))
        max-order-seq (reduce max 0
                              (keep (fn [[_e a v _t _m]]
                                      (when (= a :order/id)
                                        (parse-order-seq v)))
                                    datoms))]
    (doseq [[[k t] ds] ordered]
      (append-tx! (writer-for streams k) t (vec ds)))
    (reset! (:clock streams)
            {:next-t (inc max-t)
             :next-eid (+ max-eid 10)
             :order-seq max-order-seq})
    streams))

(defn create-domain-streams
  "Create the append-only domain streams (`:catalog`, `:inventory`, `:orders`,
   `:baskets`, `:jing-intake`) and seed initial catalog + inventory transactions."
  [{:keys [products] :or {products seed-products}}]
  (seed-domain-streams! (create-empty-domain-streams) {:products products}))

(defn next-t!
  [streams]
  (:next-t (swap! (:clock streams) update :next-t inc)))

(defn next-eid!
  [streams]
  (:next-eid (swap! (:clock streams) update :next-eid inc)))

(defn next-order-id!
  [streams]
  (let [n (:order-seq (swap! (:clock streams) update :order-seq inc))]
    (str "FL-" (+ 1000 n))))
