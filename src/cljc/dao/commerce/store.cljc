(ns dao.commerce.store
  "dao.commerce stream-native composition facade & transactor.
   Authoritative state lives ONLY in append-only `dao.stream` logs wired
   declaratively via `dao.commerce.flow` (`dao.stream.flow` v1).
   Two independent peer interpreter pipelines materialize views from `:commerce/tx-log`:
   1. `:commerce/space-indexer` -> `:commerce/jing-materializer` (`dao.space` + `dao.jing` + `verify-candidate` + `HEAD`)
   2. `:commerce/view-materializer` (pure Hiccup/`ikota` catalog, stock, orders & baskets projection)

   Every mutation validates invariants and appends canonical
   `{:dao.space/transaction {:t n :datoms [...]}}` records onto the flow's ingress writers."
  (:require [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.chp :as chp]
            [dao.commerce.flow :as commerce-flow]
            [dao.commerce.indexer :as indexer]
            [dao.commerce.streams :as streams]
            [clojure.string :as str]
            [dao.datom :as datom]
            [dao.jing :as jing]))

(def seed-products streams/seed-products)
(def valid-order-statuses streams/valid-order-statuses)
(def delivery-areas streams/delivery-areas)
(def valid-algo-address? streams/valid-algo-address?)
(def short-wallet streams/short-wallet)
(def format-algo streams/format-algo)
(def format-price-vnd streams/format-price-vnd)
(def slugify streams/slugify)

(defn- resolve-event-eid!
  "Return a deterministic local entity ID for `:view.event/id` so duplicate
   deliveries of the same immutable event before or after indexing resolve to
   one logical entity and audit row."
  [store event-id]
  (let [eids-atom (:chp-event-eids store)]
    (or (get @eids-atom event-id)
        (let [existing (some #(when (= event-id (:id %)) (:eid %))
                             (indexer/query-all-view-events (:indexer store)))
              eid (or existing (streams/next-eid! (:streams store)))]
          (get (swap! eids-atom (fn [m] (if (contains? m event-id) m (assoc m event-id eid))))
               event-id)))))

(defn sync-chp-state!
  "Synchronize owner-local `.chp` render readiness, immutable prepared snapshot,
   and observed Lamport clock floor from the materialized catalog-view snapshot."
  [store]
  (let [snap (catalog-view/snapshot (:catalog-view store))
        winners (or (:view-winners snap) {})
        max-w (reduce (fn [acc w] (max acc (long (or (:clock w) 0)))) 0 (vals winners))
        prepared (chp/sync-render-env! (:render-env store)
                                       (:jing-store (:indexer store))
                                       #(catalog-view/snapshot (:catalog-view store)))]
    (swap! (:chp-clock-floor store) max max-w)
    (reset! (:prepared-render-env store) prepared)
    prepared))

(defn prepared-render-env
  "Return the latest immutable prepared `.chp` render environment snapshot
   captured on the owner turn."
  [store]
  @(:prepared-render-env store))

(defn record-chp-diagnostics!
  "Record owner-side `.chp` render/overflow diagnostics on `store`."
  [store diags]
  (chp/record-diagnostics! (:render-env store) diags))

(defn chp-diagnostics
  "Return accumulated owner-side `.chp` preparation, render, and overflow diagnostics."
  [store]
  @(:diagnostics (:render-env store)))

(defn- seed-chp-baselines!
  "Seed missing packaged `:tier 0` baseline `.chp` views from `manifest` against
   the verified recovered DB basis. Emits zero new transactions when all
   baseline event IDs are already present."
  [store manifest existing-ids]
  (let [entries (when (seq (:views manifest))
                  (chp/baseline-entries-for-manifest manifest))
        jing-store (:jing-store (:indexer store))
        st-streams (:streams store)
        writer (streams/writer-for st-streams :views)]
    (reduce (fn [seeded? {:keys [event blob]}]
              (if (contains? existing-ids (:id event))
                seeded?
                (do
                  (jing/materialize! jing-store blob)
                  (let [eid (resolve-event-eid! store (:id event))
                        t (streams/next-t! st-streams)]
                    (streams/append-tx! writer t (chp/event->datoms eid event t))
                    (swap! (:chp-clock-floor store) max (:clock event))
                    true))))
            false
            entries)))

(defn create-store
  "Construct the dao.commerce `dao.stream.flow` v1 store composition:
   - validated `#dao/stream` flow graph (`dao.commerce.flow/commerce-topology`)
   - `dao.space` + `dao.jing` indexer & verified `HEAD` pipeline (`:mem` or `:dht`)
   - stream-native Hiccup/`ikota` view materializer pipeline
   - content-addressed `.chp` render environment & packaged baseline seeding"
  [{:keys [app-name mode dht-opts seed-products merchant-wallet admin-wallets admin-emails
           network google-client-id facebook-app-id
           chp-defaults-manifest chp-bounds chp-auth-token chp-auth-origin
           chp-principals chp-max-cache-entries chp-enabled?]
    :or {app-name "Flourish"
         mode :mem
         seed-products streams/seed-products
         network "testnet"
         merchant-wallet "DAOCOMMERCE7777777777777777777777777777777777777777777777A"
         admin-wallets #{}
         admin-emails #{"admin@dao.commerce"}
         chp-defaults-manifest #?(:clj chp/pilot-defaults-manifest :default {:version 1 :views []})
         chp-bounds chp/default-bounds
         chp-max-cache-entries 64
         chp-enabled? #?(:clj true :default false)}}]
  (let [flow-ctx (commerce-flow/boot-commerce-flow! {:mode mode :dht-opts dht-opts})
        s (:streams flow-ctx)
        idx (:indexer flow-ctx)
        mat (:catalog-view flow-ctx)
        _ (if-let [recovered (indexer/recovered-datoms idx)]
            (streams/restore-domain-streams! s recovered)
            (streams/seed-domain-streams! s {:products seed-products}))
        norm-app-name (let [n (some-> app-name str str/trim)]
                        (if (str/blank? n) "Flourish" n))
        norm-emails (->> admin-emails
                         (map #(str/lower-case (str/trim (str %))))
                         (remove str/blank?)
                         set)
        render-env (chp/create-render-env {:bounds chp-bounds
                                           :max-entries chp-max-cache-entries})
        store {:mode mode
               :flow flow-ctx
               :streams s
               :indexer idx
               :catalog-view mat
               :render-env render-env
               :prepared-render-env (atom (chp/snapshot-render-env render-env))
               :chp-clock-floor (atom 0)
               :chp-event-eids (atom {})
               :config {:app-name norm-app-name
                        :network network
                        :merchant-wallet merchant-wallet
                        :admin-wallets (set admin-wallets)
                        :admin-emails norm-emails
                        :google-client-id (str (or google-client-id ""))
                        :facebook-app-id (str (or facebook-app-id ""))
                        :chp-auth-token chp-auth-token
                        :chp-auth-origin chp-auth-origin
                        :chp-principals chp-principals
                        :chp-enabled? (boolean chp-enabled?)}}]
    ;; Initial flow pass over seeded or recovered ingress streams
    (commerce-flow/step-flow! flow-ctx 1)
    ;; Recover existing view events from verified DB basis before seeding baselines
    (let [basis-db (or (indexer/published-db idx) (indexer/db-value idx))
          existing (indexer/query-all-view-events idx basis-db)
          existing-ids (set (map :id existing))
          recovered-floor (reduce (fn [acc ev] (max acc (long (or (:clock ev) 0)))) 0 existing)]
      (reset! (:chp-event-eids store) (into {} (map (juxt :id :eid)) existing))
      (swap! (:chp-clock-floor store) max recovered-floor)
      (when (seed-chp-baselines! store chp-defaults-manifest existing-ids)
        (commerce-flow/step-flow! flow-ctx 2)))
    (sync-chp-state! store)
    store))

(defn step-store-detailed!
  "Explicitly step the `dao.stream.flow` runtime over the domain streams on the
   owner's turn and return the detailed step summary (`:changed?`, `:busy?`,
   `:budget-exhausted?`, `:steps`, `:diagnostics`, `:faults`, `:manifests`)."
  ([store now-ms]
   (let [res (commerce-flow/step-flow-detailed! (:flow store) now-ms)]
     (sync-chp-state! store)
     res))
  ([store now-ms opts]
   (let [res (commerce-flow/step-flow-detailed! (:flow store) now-ms opts)]
     (sync-chp-state! store)
     res)))

(defn step-store!
  "Explicitly step the `dao.stream.flow` runtime over the domain streams on the
   owner's turn. Returns true when the materialized catalog/inventory view changed."
  ([store now-ms]
   (boolean (:changed? (step-store-detailed! store now-ms))))
  ([store now-ms opts]
   (boolean (:changed? (step-store-detailed! store now-ms opts)))))

(defn diagnostics
  "Return accumulated flow diagnostics and faults recorded on `store`."
  [store]
  (commerce-flow/flow-diagnostics (:flow store)))

(defn close!
  ([store]
   (commerce-flow/close-flow! (:flow store)))
  ([store opts]
   (commerce-flow/close-flow! (:flow store) opts)))

(defn manifest-address
  "Latest BLAKE3 `dao.space` manifest address materialized in `dao.jing`."
  [store]
  (indexer/manifest-address (:indexer store)))

(defn published-db
  "Durable `dao.space.query/published-db` read directly from `dao.jing`."
  [store]
  (indexer/published-db (:indexer store)))

(defn admin-authorized?
  [store wallet]
  (let [allow (get-in store [:config :admin-wallets])]
    (and (valid-algo-address? wallet)
         (or (empty? allow) (contains? allow wallet)))))

(defn admin-user?
  "Returns true when the logged-in user (via Pera wallet or social login email)
   matches the store's configured admin wallets or admin emails."
  [store wallet auth]
  (let [allow-wallets (get-in store [:config :admin-wallets])
        allow-emails (get-in store [:config :admin-emails])
        email (some-> (:email auth) str str/trim str/lower-case)]
    (boolean
      (or (and (valid-algo-address? wallet)
               (seq allow-wallets)
               (contains? allow-wallets wallet))
          (and (not (str/blank? email))
               (seq allow-emails)
               (contains? allow-emails email))))))

(defn user-role
  "Classify the active session as `:admin`, `:customer`, or `:guest`."
  [store wallet auth]
  (cond
    (admin-user? store wallet auth) :admin
    (or (valid-algo-address? wallet) (and (map? auth) (some? (:provider auth)))) :customer
    :else :guest))

;; ---------------------------------------------------------------------------
;; Reads (from the Materialized Views)
;; ---------------------------------------------------------------------------

(defn list-products
  "Products with live stock from the materialized catalog/inventory view."
  [store]
  (:products (catalog-view/snapshot (:catalog-view store))))

(defn list-available-products
  [store]
  (:available (catalog-view/snapshot (:catalog-view store))))

(defn get-product
  [store slug]
  (get-in (catalog-view/snapshot (:catalog-view store)) [:by-slug slug]))

(defn list-categories
  [store]
  (:categories (catalog-view/snapshot (:catalog-view store))))

(defn stock-for
  [store slug]
  (long (or (:stock (get-product store slug)) 0)))

(defn list-orders
  "Orders queried via Datalog over the `dao.space` indexer materialized view."
  [store]
  (indexer/query-orders (:indexer store)))

(defn list-orders-by-wallet
  [store wallet]
  (indexer/query-orders-by-wallet (:indexer store) wallet))

(defn get-order
  [store order-id]
  (indexer/query-order (:indexer store) order-id))

(defn customer-key
  "Derive the canonical authenticated customer identity for orders:
   Algorand wallet address when connected, otherwise `email:<email>` or `user:<provider>:<name>`."
  [wallet auth]
  (let [email (some-> (:email auth) str str/trim str/lower-case)
        provider (some-> (:provider auth) str str/trim str/lower-case)
        uname (some-> (:name auth) str str/trim)]
    (cond
      (valid-algo-address? wallet) (str/trim wallet)
      (not (str/blank? email)) (str "email:" email)
      (not (str/blank? provider)) (str "user:" provider ":" (if (str/blank? uname) "anon" uname))
      :else nil)))

(defn list-orders-for-user
  "Orders queried via `dao.space` matching the logged-in user's wallet and/or social login identity."
  [store wallet auth]
  (let [ids (set (remove str/blank?
                         [(when (valid-algo-address? wallet) (str/trim wallet))
                          (customer-key nil auth)]))] 
    (if (empty? ids)
      []
      (vec (filter #(contains? ids (:wallet %)) (list-orders store))))))

(defn basket-key
  "Derive the canonical persistent basket key for a session in `dao.space`:
   authenticated Algorand wallet > authenticated email > authenticated user > guest basket id."
  [wallet auth guest-basket-id]
  (let [email (some-> (:email auth) str str/trim str/lower-case)
        provider (some-> (:provider auth) str str/trim str/lower-case)
        uname (some-> (:name auth) str str/trim)
        guest (some-> guest-basket-id str str/trim)]
    (cond
      (valid-algo-address? wallet) (str "wallet:" (str/trim wallet))
      (not (str/blank? email)) (str "email:" email)
      (not (str/blank? provider)) (str "user:" provider ":" (if (str/blank? uname) "anon" uname))
      (not (str/blank? guest)) guest
      :else nil)))

(defn get-basket
  "Read a persistent basket map `{slug qty}` from `dao.space`."
  [store basket-id]
  (or (:items (indexer/query-basket (:indexer store) basket-id)) {}))

;; ---------------------------------------------------------------------------
;; Writes (Append Atomic Datom Transactions to Authoritative Domain Streams)
;; ---------------------------------------------------------------------------

(defn- unique-slug
  [store base]
  (let [taken (set (map :slug (list-products store)))]
    (if-not (contains? taken base)
      base
      (loop [n 2]
        (let [cand (str base "-" n)]
          (if (contains? taken cand)
            (recur (inc n))
            cand))))))

(defn add-product!
  "Validate a new product/service and append its datoms to `catalog-stream`
   and initial batch stock to `inventory-stream`."
  [store {:keys [name kind category price-algo price-vnd unit stock description ingredients image fulfillment]}]
  (let [name' (str/trim (str name))
        _ (when (str/blank? name')
            (throw (ex-info "Product name is required" {:reason "Product name is required"})))
        algo-num (try (Double/parseDouble (str/trim (str price-algo)))
                      (catch Exception _ -1.0))
        _ (when (or (neg? algo-num) (zero? algo-num))
            (throw (ex-info "Price in ALGO must be greater than 0"
                            {:reason "Price in ALGO must be greater than 0"})))
        microalgo (long (Math/round (* algo-num 1000000.0)))
        vnd-num (try (Long/parseLong (str/replace (str (or price-vnd "0")) #"[^0-9]" ""))
                     (catch Exception _ 0))
        init-stock (let [raw (str/trim (str (or stock "10")))]
                     (try (max 0 (Long/parseLong raw))
                          (catch Exception _ 10)))
        kind' (let [k (str/trim (str (or kind "bread")))]
                (if (str/blank? k) "product" (str/lower-case k)))
        cat' (let [c (str/trim (str (or category "Artisan Breads")))]
               (if (str/blank? c) "General" c))
        unit' (let [u (str/trim (str (or unit "1 item")))]
                (if (str/blank? u) "1 item" u))
        img' (let [i (str/trim (str (or image "")))]
               (if (str/blank? i) "/images/dao-commerce.jpg" i))
        fulf' (let [f (str/trim (str (or fulfillment "")))]
                (if (str/blank? f) "Da Lat Bake -> Local Cold-Chain" f))
        s (unique-slug store (slugify name'))
        st-streams (:streams store)
        eid (streams/next-eid! st-streams)
        t-cat (streams/next-t! st-streams)
        cat-datoms [[eid :product/slug s t-cat datom/default-op]
                    [eid :product/name name' t-cat datom/default-op]
                    [eid :product/kind kind' t-cat datom/default-op]
                    [eid :product/category cat' t-cat datom/default-op]
                    [eid :product/price-microalgo microalgo t-cat datom/default-op]
                    [eid :product/price-vnd vnd-num t-cat datom/default-op]
                    [eid :product/unit unit' t-cat datom/default-op]
                    [eid :product/description (str/trim (str (or description ""))) t-cat datom/default-op]
                    [eid :product/ingredients (str/trim (str (or ingredients ""))) t-cat datom/default-op]
                    [eid :product/image img' t-cat datom/default-op]
                    [eid :product/fulfillment fulf' t-cat datom/default-op]
                    [eid :product/available? true t-cat datom/default-op]]]
    (streams/append-tx! (streams/writer-for st-streams :catalog) t-cat cat-datoms)
    (when (pos? init-stock)
      (let [inv-eid (streams/next-eid! st-streams)
            t-inv (streams/next-t! st-streams)]
        (streams/append-tx! (streams/writer-for st-streams :inventory) t-inv
                            [[inv-eid :inventory/slug s t-inv datom/default-op]
                             [inv-eid :inventory/delta init-stock t-inv datom/default-op]
                             [inv-eid :inventory/reason "new-offering-batch" t-inv datom/default-op]])))
    ;; Advance peer interpreters so immediate callers observe the new stream facts
    (step-store! store t-cat)
    s))

(defn toggle-product-availability!
  "Append retraction + new `:product/available?` assertion to `catalog-stream`."
  [store slug]
  (let [prod (get-product store slug)]
    (when-not prod
      (throw (ex-info "Product not found" {:reason "Product not found"})))
    (let [cur-val (boolean (:available? prod))
          next-val (not cur-val)
          st-streams (:streams store)
          t (streams/next-t! st-streams)]
      (streams/append-tx! (streams/writer-for st-streams :catalog) t
                          [[(:eid prod) :product/available? cur-val t (:db/retract datom/reserved)]
                           [(:eid prod) :product/available? next-val t datom/default-op]])
      (step-store! store t)
      next-val)))

(defn add-inventory-batch!
  "Append a positive bake-batch replenishment transaction to `inventory-stream`."
  [store slug delta reason]
  (let [prod (get-product store slug)
        n (long (or delta 0))]
    (when-not prod
      (throw (ex-info "Product not found" {:reason "Product not found"})))
    (when-not (pos? n)
      (throw (ex-info "Batch quantity must be positive" {:reason "Batch quantity must be positive"})))
    (let [st-streams (:streams store)
          inv-eid (streams/next-eid! st-streams)
          t (streams/next-t! st-streams)]
      (streams/append-tx! (streams/writer-for st-streams :inventory) t
                          [[inv-eid :inventory/slug slug t datom/default-op]
                           [inv-eid :inventory/delta n t datom/default-op]
                           [inv-eid :inventory/reason (or reason "bake-batch") t datom/default-op]])
      (step-store! store t)
      (stock-for store slug))))

(defn create-order!
  "Validate Algorand wallet, tx-id, delivery details, and live inventory;
   append the order datoms to `order-stream` and stock deductions to
   `inventory-stream`."
  [store {:keys [wallet cart recipient phone delivery-area delivery-address notes tx-id now-ms]}]
  (let [wallet' (str/trim (str wallet))
        _ (when-not (valid-algo-address? wallet')
            (throw (ex-info "Connect a valid Algorand Pera Wallet address first"
                            {:reason "Connect a valid Algorand Pera Wallet address first"})))
        tx-id' (str/trim (str tx-id))
        _ (when (< (count tx-id') 10)
            (throw (ex-info "Missing Algorand payment transaction ID"
                            {:reason "Missing Algorand payment transaction ID"})))
        recip' (str/trim (str recipient))
        phone' (str/trim (str phone))
        addr' (str/trim (str delivery-address))
        _ (when (or (str/blank? recip') (str/blank? phone') (str/blank? addr'))
            (throw (ex-info "Recipient name, phone, and delivery address are required"
                            {:reason "Recipient name, phone, and delivery address are required"})))
        line-items (->> cart
                        (keep (fn [[slug qty]]
                                (let [q-num (long (or qty 0))
                                      s (name slug)
                                      prod (get-product store s)]
                                  (when (and prod (:available? prod) (pos? q-num))
                                    (when (> q-num (long (or (:stock prod) 0)))
                                      (throw (ex-info (str "Only " (:stock prod) " left for " (:name prod))
                                                      {:reason (str "Only " (:stock prod) " left for " (:name prod))})))
                                    {:slug (:slug prod)
                                     :name (:name prod)
                                     :unit (:unit prod)
                                     :qty q-num
                                     :price-microalgo (:price-microalgo prod)
                                     :price-vnd (:price-vnd prod)}))))
                        vec)
        _ (when (empty? line-items)
            (throw (ex-info "Your cart is empty" {:reason "Your cart is empty"})))
        total-algo (reduce + 0 (map #(* (:qty %) (:price-microalgo %)) line-items))
        total-vnd (reduce + 0 (map #(* (:qty %) (:price-vnd %)) line-items))
        st-streams (:streams store)
        order-id (streams/next-order-id! st-streams)
        order-eid (streams/next-eid! st-streams)
        t-ord (streams/next-t! st-streams)
        ts (long (or now-ms 1))
        order-datoms [[order-eid :order/id order-id t-ord datom/default-op]
                      [order-eid :order/wallet wallet' t-ord datom/default-op]
                      [order-eid :order/items-edn (pr-str line-items) t-ord datom/default-op]
                      [order-eid :order/total-microalgo total-algo t-ord datom/default-op]
                      [order-eid :order/total-vnd total-vnd t-ord datom/default-op]
                      [order-eid :order/recipient recip' t-ord datom/default-op]
                      [order-eid :order/phone phone' t-ord datom/default-op]
                      [order-eid :order/delivery-area (let [a (str/trim (str delivery-area))]
                                                        (if (str/blank? a) "Da Lat — Xuan Truong" a)) t-ord datom/default-op]
                      [order-eid :order/delivery-address addr' t-ord datom/default-op]
                      [order-eid :order/notes (str/trim (str (or notes ""))) t-ord datom/default-op]
                      [order-eid :order/tx-id tx-id' t-ord datom/default-op]
                      [order-eid :order/status "paid" t-ord datom/default-op]
                      [order-eid :order/created-ms ts t-ord datom/default-op]]
        t-inv (streams/next-t! st-streams)
        inv-datoms (vec
                     (mapcat (fn [{:keys [slug qty]}]
                               (let [ieid (streams/next-eid! st-streams)]
                                 [[ieid :inventory/slug slug t-inv datom/default-op]
                                  [ieid :inventory/delta (- (long qty)) t-inv datom/default-op]
                                  [ieid :inventory/reason (str "order:" order-id) t-inv datom/default-op]]))
                             line-items))]
    (streams/append-tx! (streams/writer-for st-streams :orders) t-ord order-datoms)
    (streams/append-tx! (streams/writer-for st-streams :inventory) t-inv inv-datoms)
    (step-store! store ts)
    order-id))

(defn buy-order!
  "Record a one-click basket Buy order in `dao.space` for any authenticated user
   (Google, Facebook, or Pera Wallet) and deduct purchased stock from inventory."
  [store {:keys [wallet auth cart now-ms]}]
  (let [cust-id (customer-key wallet auth)
        _ (when (str/blank? (str cust-id))
            (throw (ex-info "Please sign in to complete your purchase."
                            {:reason "Please sign in to complete your purchase."})))
        line-items (->> cart
                        (keep (fn [[slug qty]]
                                (let [q-num (long (or qty 0))
                                      s (name slug)
                                      prod (get-product store s)]
                                  (when (and prod (:available? prod) (pos? q-num))
                                    (when (> q-num (long (or (:stock prod) 0)))
                                      (throw (ex-info (str "Only " (:stock prod) " left for " (:name prod))
                                                      {:reason (str "Only " (:stock prod) " left for " (:name prod))})))
                                    {:slug (:slug prod)
                                     :name (:name prod)
                                     :unit (:unit prod)
                                     :qty q-num
                                     :price-microalgo (:price-microalgo prod)
                                     :price-vnd (:price-vnd prod)}))))
                        vec)
        _ (when (empty? line-items)
            (throw (ex-info "Your basket is empty" {:reason "Your basket is empty"})))
        total-algo (reduce + 0 (map #(* (:qty %) (:price-microalgo %)) line-items))
        total-vnd (reduce + 0 (map #(* (:qty %) (:price-vnd %)) line-items))
        st-streams (:streams store)
        order-id (streams/next-order-id! st-streams)
        order-eid (streams/next-eid! st-streams)
        t-ord (streams/next-t! st-streams)
        ts (long (or now-ms 1))
        recip (or (not-empty (str/trim (str (:name auth))))
                  (not-empty (str/trim (str (:email auth))))
                  (when (valid-algo-address? wallet) (short-wallet wallet))
                  "Customer")
        order-datoms [[order-eid :order/id order-id t-ord datom/default-op]
                      [order-eid :order/wallet cust-id t-ord datom/default-op]
                      [order-eid :order/items-edn (pr-str line-items) t-ord datom/default-op]
                      [order-eid :order/total-microalgo total-algo t-ord datom/default-op]
                      [order-eid :order/total-vnd total-vnd t-ord datom/default-op]
                      [order-eid :order/recipient recip t-ord datom/default-op]
                      [order-eid :order/phone "" t-ord datom/default-op]
                      [order-eid :order/delivery-area "Da Lat — Local Delivery" t-ord datom/default-op]
                      [order-eid :order/delivery-address "" t-ord datom/default-op]
                      [order-eid :order/notes "" t-ord datom/default-op]
                      [order-eid :order/tx-id (str "BUY-" order-id) t-ord datom/default-op]
                      [order-eid :order/status "paid" t-ord datom/default-op]
                      [order-eid :order/created-ms ts t-ord datom/default-op]]
        t-inv (streams/next-t! st-streams)
        inv-datoms (vec
                     (mapcat (fn [{:keys [slug qty]}]
                               (let [ieid (streams/next-eid! st-streams)]
                                 [[ieid :inventory/slug slug t-inv datom/default-op]
                                  [ieid :inventory/delta (- (long qty)) t-inv datom/default-op]
                                  [ieid :inventory/reason (str "order:" order-id) t-inv datom/default-op]]))
                             line-items))]
    (streams/append-tx! (streams/writer-for st-streams :orders) t-ord order-datoms)
    (streams/append-tx! (streams/writer-for st-streams :inventory) t-inv inv-datoms)
    (step-store! store ts)
    order-id))

(defn update-order-status!
  "Append retraction + new `:order/status` assertion to `order-stream`."
  [store order-id next-status]
  (when-not (some #{next-status} valid-order-statuses)
    (throw (ex-info "Invalid order status" {:reason "Invalid order status"})))
  (let [order (get-order store order-id)]
    (when-not order
      (throw (ex-info "Order not found" {:reason "Order not found"})))
    (let [st-streams (:streams store)
          t (streams/next-t! st-streams)]
      (streams/append-tx! (streams/writer-for st-streams :orders) t
                          [[(:eid order) :order/status (:status order) t (:db/retract datom/reserved)]
                           [(:eid order) :order/status next-status t datom/default-op]])
      (step-store! store t)
      next-status)))

(defn- normalize-cart
  [cart]
  (into {} (keep (fn [[k v]]
                   (let [q (long (or v 0))]
                     (when (pos? q) [(name k) q])))
                 (or cart {}))))

(defn save-basket!
  "Persist `cart` for `basket-id` as immutable datoms on `:baskets` stream and
   materialize immediately into `dao.space` + `dao.jing`."
  [store basket-id cart now-ms]
  (let [bid (some-> basket-id str str/trim)]
    (when-not (str/blank? bid)
      (let [clean (normalize-cart cart)
            edn-str (pr-str clean)
            ts (long (or now-ms 1))
            existing (indexer/query-basket (:indexer store) bid)
            st-streams (:streams store)
            t (streams/next-t! st-streams)
            datoms (if existing
                     [[(:eid existing) :basket/items-edn (:items-edn existing) t (:db/retract datom/reserved)]
                      [(:eid existing) :basket/updated-ms (:updated-ms existing) t (:db/retract datom/reserved)]
                      [(:eid existing) :basket/items-edn edn-str t datom/default-op]
                      [(:eid existing) :basket/updated-ms ts t datom/default-op]]
                     (let [eid (streams/next-eid! st-streams)]
                       [[eid :basket/id bid t datom/default-op]
                        [eid :basket/items-edn edn-str t datom/default-op]
                        [eid :basket/updated-ms ts t datom/default-op]]))]
        (streams/append-tx! (streams/writer-for st-streams :baskets) t datoms)
        (step-store! store t)
        clean))))

;; ---------------------------------------------------------------------------
;; Content-Addressed `.chp` View Admissions & Queries
;; ---------------------------------------------------------------------------

(defn query-all-view-events
  "Query all deduplicated `:view.event/*` audit records sorted by total order."
  ([store]
   (indexer/query-all-view-events (:indexer store)))
  ([store db]
   (indexer/query-all-view-events (:indexer store) db)))

(defn query-view-events
  "Query deduplicated `:view.event/*` audit records for `view-name`."
  ([store view-name]
   (indexer/query-view-events (:indexer store) view-name))
  ([store view-name db]
   (indexer/query-view-events (:indexer store) view-name db)))

(defn chp-clock-floor
  "Observed maximum Lamport clock across all origins on this peer."
  [store]
  (let [ev-max (reduce (fn [acc ev] (max acc (long (or (:clock ev) 0))))
                       0
                       (query-all-view-events store))]
    (max (long @(:chp-clock-floor store)) ev-max)))

(defn chp-status
  "Snapshot of active `.chp` views, winning events, ready cache, and causal
   Lamport clock floor for `GET /admin/chp/status`."
  [store]
  (let [snap (catalog-view/snapshot (:catalog-view store))
        ready (into {} (map (fn [[k v]] [k (select-keys v [:event-id :address])]))
                    @(:ready (:render-env store)))]
    {:clock-floor (chp-clock-floor store)
     :views (or (:views snap) {})
     :view-winners (or (:view-winners snap) {})
     :ready-views ready}))

(defn admit-view-event!
  "Validate and admit a pre-minted normalized `.chp` event envelope onto
   `:commerce/views` without reminting or mutating its clock/id.
   - `:publish` requires a matching `.chp` blob, compiles it under bounds, and
     materializes the blob into `dao.jing`.
   - `:withdraw` accepts `:address :view/none` without a blob.
   Does not step the flow automatically; callers (or HTTP ingress) step on their
   owner turn."
  [store event blob]
  (let [ev (chp/validate-event event)
        jing-store (:jing-store (:indexer store))
        bounds (get-in store [:render-env :bounds] chp/default-bounds)]
    (when (= :publish (:op ev))
      (when-not (and (map? blob) (string? (:chp/source blob)))
        (throw (ex-info "Publish event requires a canonical .chp blob map"
                        {:reason :missing-blob :event-id (:id ev)})))
      (when-not (jing/segment-matches? (:address ev) blob)
        (throw (ex-info "Blob content does not match event :address"
                        {:reason :blob-address-mismatch :address (:address ev)})))
      (chp/compile-template (:view-name ev) (:chp/source blob) bounds)
      (jing/materialize! jing-store blob))
    (let [st-streams (:streams store)
          eid (resolve-event-eid! store (:id ev))
          t (streams/next-t! st-streams)]
      (streams/append-tx! (streams/writer-for st-streams :views)
                          t
                          (chp/event->datoms eid ev t))
      (swap! (:chp-clock-floor store) max (:clock ev))
      {:status :accepted
       :event-id (:id ev)
       :view-name (:view-name ev)
       :op (:op ev)
       :address (:address ev)
       :clock (:clock ev)})))
