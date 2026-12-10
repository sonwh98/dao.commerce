(ns dao.commerce.chp
  "Content-Addressed `.chp` Views in `dao.jing` & `dao.stream` (r6).

   Pure append-only architecture:
   - Immutable `.chp` template blobs in `dao.jing` (`:segment/blake3-...`).
   - Immutable assertion-only `:view.event/*` envelopes on `:commerce/views`.
   - Exact canonical event identity `(= id (jing/segment-key body))`.
   - Causal cross-origin Lamport clocks in `[0, 2^53 - 1]` (fail-closed on overflow).
   - Single-grammar, depth- and node-bounded cross-platform EDN parser & `.chp` interpreter.
   - Closed allowlist for pilot tags, attributes, and value types (enforced statically & dynamically).
   - Owner-scoped `[execution-abi view-name address]` LRU cache & immutable prepared snapshots.
   - Streaming UTF-8 byte-bounded HTML/SSE serializer and strictly pure `render-view`."
  (:require [clojure.string :as str]
            [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.streams :as streams]
            [dao.datom :as datom]
            [dao.host.bytes :as host-bytes]
            [dao.host.text :as host-text]
            [dao.jing :as jing])
  #?(:clj (:import [java.io ByteArrayOutputStream File InputStream]
                   [java.nio.charset StandardCharsets])))

;; ---------------------------------------------------------------------------
;; Constants, Bounds, Closed Allowlists, ABI & Packaged Baseline Manifest
;; ---------------------------------------------------------------------------

(def max-clock
  "Maximum portable exact integer clock across CLJ, CLJS, CLJD, and Jolt (2^53 - 1)."
  9007199254740991)

(def default-origin
  "Canonical origin identifier for packaged baseline defaults (`:tier 0`)."
  "dao.commerce/default")

(def default-bounds
  {:max-source-bytes  65536
   :max-nesting-depth 32
   :max-ast-nodes     4096
   :max-eval-steps    10000
   :max-output-bytes  262144})

(def view-schemas
  "Per-view declared typed action, input, and route schemas for `.chp` views."
  {"catalog"
   {:actions {:category {:act "category" :arg-key :category :arg-type :string}
              :search   {:act "search"}
              :item     {:act "item" :arg-key :slug :arg-type :string}
              :add      {:act "add" :arg-key :slug :arg-type :string}}
    :inputs  {:q {:bind "q" :type "search" :submit-act "search"}}
    :routes  #{:catalog :cart :orders}}
   "item-detail"
   {:actions {:add {:act "add" :arg-key :slug :arg-type :string}}
    :routes  #{:catalog :cart :orders}}
   "cart"
   {:actions {:item       {:act "item" :arg-key :slug :arg-type :string}
              :add        {:act "add" :arg-key :slug :arg-type :string}
              :dec        {:act "dec" :arg-key :slug :arg-type :string}
              :remove     {:act "remove" :arg-key :slug :arg-type :string}
              :buy        {:act "buy"}
              :open-login {:client-fn "window.DaoCommerceAuth?.openModal()"}}
    :routes  #{:catalog :cart :orders}}
   "orders"
   {:actions {:order {:act "order" :arg-key :order-id :arg-type :string}}
    :routes  #{:catalog :cart :orders}}
   "order-detail"
   {:actions {}
    :routes  #{:orders :catalog :cart}}
   "admin-orders"
   {:actions {:filter-status {:act "filter-status" :arg-key :status :arg-type :string}
              :update-status {:act "admin-update-order-status"
                              :arg-key :order-id
                              :arg-type :string
                              :extra-signal {:signal "status" :key :status :type :string}}}
    :routes  #{}}
   "admin-products"
   {:actions {:add-stock      {:act "admin-add-stock" :arg-key :slug :arg-type :string}
              :toggle-product {:act "admin-toggle-product" :arg-key :slug :arg-type :string}}
    :routes  #{:admin-add-product}}
   "admin-add-product"
   {:actions {:publish-product {:act "admin-add-product"}}
    :inputs  {:p-name        {:bind "pName" :type "text"}
              :p-kind        {:bind "pKind"
                              :tag :select
                              :options [["bread" "Bread"]
                                        ["pastry" "Pastry"]
                                        ["grain" "Wholesome Grain / Flour"]
                                        ["pantry" "Pantry / Coffee / Honey"]
                                        ["service" "Service / Workshop / Subscription"]
                                        ["merch" "Merchandise / Gift Box"]]}
              :p-category    {:bind "pCategory" :type "text"}
              :p-unit        {:bind "pUnit" :type "text"}
              :p-algo        {:bind "pAlgo" :type "number" :step "0.1" :min "0.1"}
              :p-vnd         {:bind "pVnd" :type "number" :step "1000" :min "0"}
              :p-stock       {:bind "pStock" :type "number" :step "1" :min "0"}
              :p-fulfillment {:bind "pFulfillment" :type "text"}
              :p-image       {:bind "pImage" :type "text"}
              :p-ingredients {:bind "pIngredients" :type "text"}
              :p-desc        {:bind "pDesc" :tag :textarea :rows "3"}}
    :routes  #{:admin-products}}})

(def allowed-tags
  "Closed allowlist of HTML tags permitted directly in `.chp` templates.
   Interactive elements (`:button`, `:input`, `:select`, `:option`, `:textarea`)
   are produced exclusively by host-lowered `:chp/action`, `:chp/route`, and
   `:chp/input` directives."
  #{:div :span :p :h1 :h2 :h3 :h4 :strong :em :small :br :hr :label
    :table :thead :tbody :tfoot :tr :th :td :ul :ol :li
    :section :article :header :footer :img :code :pre})

(def allowed-attrs
  "Closed allowlist of HTML attributes permitted on template-authored elements.
   All `on*`, `data-*` (including every Datastar directive), and `:style`
   attributes are excluded; `:src` is permitted only on `:img` via local-path
   validation."
  #{:class :id :for :colspan :rowspan :scope :title :alt :role :aria-label :aria-hidden :aria-disabled})

(def allowed-helpers
  "Closed allowlist of pure template helper functions."
  {:format-algo      {:arity 1 :work 2}
   :format-price-vnd {:arity 1 :work 2}
   :blank?           {:arity 1 :work 1}
   :not-blank?       {:arity 1 :work 1}
   :empty?           {:arity 1 :work 1}
   :pos?             {:arity 1 :work 1}
   :count            {:arity 1 :work 1}
   :long             {:arity 1 :work 1}
   :mul              {:arity 2 :work 1}
   :eq               {:arity 2 :work 1}
   :str              {:arity :vararg :work 2}})

(def min-sse-frame-bytes
  "Minimum supported UTF-8 byte budget for a bounded Datastar SSE patch frame
   preserving the token-bearing `#dao-commerce-app` root."
  256)

(def execution-abi
  "Versioned ABI key for compiled `.chp` template cache isolation."
  {:engine-version        4
   :helper-table-version  3
   :renderer-version      4
   :action-schema-version 3
   :program-actions       #{"nav" "order" "category" "search" "item" "add" "dec" "remove" "buy"
                            "tab" "filter-status" "update-order-status" "add-stock" "toggle-product" "add-product"
                            "admin-update-order-status" "admin-add-stock" "admin-toggle-product" "admin-add-product"}
   :allowed-tags          allowed-tags
   :allowed-attrs         allowed-attrs
   :view-schemas          view-schemas})

(def pilot-defaults-manifest
  "Static packaged baseline manifest for `.chp` storefront and admin views."
  {:version 1
   :views [{:name "catalog"           :resource "views/catalog.chp"}
           {:name "item-detail"       :resource "views/item-detail.chp"}
           {:name "cart"              :resource "views/cart.chp"}
           {:name "orders"            :resource "views/orders.chp"}
           {:name "order-detail"      :resource "views/order-detail.chp"}
           {:name "admin-orders"      :resource "views/admin-orders.chp"}
           {:name "admin-products"    :resource "views/admin-products.chp"}
           {:name "admin-add-product" :resource "views/admin-add-product.chp"}]})

;; ---------------------------------------------------------------------------
;; Portable UTF-8 Byte Accounting
;; ---------------------------------------------------------------------------

(defn utf8-byte-length
  "Exact UTF-8 byte length across CLJ, CLJS, CLJD, and Jolt without allocating
   an intermediate byte array on JVM."
  [s]
  #?(:clj
     (let [^String raw (if (string? s) s (str s))
           n (.length raw)]
       (loop [i 0, acc 0]
         (if (< i n)
           (let [cp (.codePointAt raw i)
                 b (cond
                     (<= cp 0x7F) 1
                     (<= cp 0x7FF) 2
                     (<= cp 0xFFFF) 3
                     :else 4)]
             (recur (+ i (Character/charCount cp)) (+ acc b)))
           acc)))
     :default
     (host-bytes/length (host-text/utf8-encode (str s)))))

;; ---------------------------------------------------------------------------
;; Canonical Blobs, Event Envelopes & Causal Lamport Clocks
;; ---------------------------------------------------------------------------

(defn make-chp-blob
  "Construct the canonical immutable `.chp` blob stored in `dao.jing`."
  [source]
  {:chp/version    1
   :chp/media-type "application/vnd.dao.chp+edn"
   :chp/source     (str source)})

(defn blob-address
  "Pure BLAKE3 content address for a `.chp` blob (zero I/O)."
  [blob]
  (jing/segment-key blob))

(defn valid-clock?
  "True when `c` is an exact non-negative integer within `[0, 2^53 - 1]`."
  [c]
  (and (integer? c)
       (>= c 0)
       (<= c max-clock)))

(defn next-causal-clock
  "Compute the next Lamport clock strictly above both `own-last-clock` and
   `observed-max-clock` across all origins. Fails closed on overflow past 2^53 - 1."
  [own-last-clock observed-max-clock]
  (let [own (or own-last-clock 0)
        obs (or observed-max-clock 0)]
    (when-not (and (valid-clock? own) (valid-clock? obs))
      (throw (ex-info "Invalid logical clock value"
                      {:reason :invalid-clock :own own :observed obs})))
    (let [floor (max own obs)]
      (when (>= floor max-clock)
        (throw (ex-info "Causal logical clock exhausted (2^53 - 1)"
                        {:reason :clock-overflow :floor floor :max-clock max-clock})))
      (inc floor))))

(defn canonical-event-body
  "Normalize an event map into the exact 8-key versioned canonical body hashed
   to derive `:view.event/id`. Absence is always normalized to `:view/none`."
  [{:keys [schema-version view-name op tier clock origin address observed-prev]}]
  {:schema-version (or schema-version 1)
   :view-name      view-name
   :op             op
   :tier           tier
   :clock          clock
   :origin         origin
   :address        (if (= op :withdraw)
                     (if (nil? address) :view/none address)
                     address)
   :observed-prev  (if (nil? observed-prev) :view/none observed-prev)})

(defn validate-event-body
  "Validate the 8 required normalized fields of a canonical `.chp` event body.
   Throws `ex-info` with `:reason` on any violation."
  [body]
  (when-not (map? body)
    (throw (ex-info "Event body must be a map" {:reason :invalid-event})))
  (let [{:keys [schema-version view-name op tier clock origin address observed-prev]} body]
    (when-not (= 1 schema-version)
      (throw (ex-info "Unsupported event schema-version"
                      {:reason :invalid-schema-version :schema-version schema-version})))
    (when-not (and (string? view-name) (not (str/blank? view-name)))
      (throw (ex-info "Invalid view-name" {:reason :invalid-view-name :view-name view-name})))
    (when-not (contains? #{:publish :withdraw} op)
      (throw (ex-info "Invalid event op" {:reason :invalid-op :op op})))
    (when-not (contains? #{0 1} tier)
      (throw (ex-info "Invalid event tier" {:reason :invalid-tier :tier tier})))
    (when-not (valid-clock? clock)
      (throw (ex-info "Invalid event clock (must be integer in [0, 2^53 - 1])"
                      {:reason :invalid-clock :clock clock})))
    (when-not (and (string? origin) (not (str/blank? origin)))
      (throw (ex-info "Invalid event origin" {:reason :invalid-origin :origin origin})))
    (if (= op :publish)
      (when-not (jing/segment-address? address)
        (throw (ex-info "Publish event requires a valid :segment/... address"
                        {:reason :invalid-address :address address})))
      (when-not (= :view/none address)
        (throw (ex-info "Withdraw event must normalize :address to :view/none"
                        {:reason :invalid-withdraw-address :address address}))))
    (when-not (or (= :view/none observed-prev) (jing/segment-address? observed-prev))
      (throw (ex-info "Invalid observed-prev (must be :view/none or :segment/...)"
                      {:reason :invalid-observed-prev :observed-prev observed-prev})))
    body))

(defn mint-event
  "Mint an immutable normalized `.chp` event envelope once before delivery."
  [params]
  (let [body (validate-event-body (canonical-event-body params))
        id (jing/segment-key body)]
    (assoc body :id id)))

(defn validate-event
  "Validate a complete normalized `.chp` event envelope, verifying all 8 fields
   and requiring exact equality `(= id (jing/segment-key body))`.
   Strips any transport/delivery-only keys, returning the pure 9-key semantic event."
  [event]
  (when-not (map? event)
    (throw (ex-info "Event envelope must be a map" {:reason :invalid-event})))
  (let [id (:id event)]
    (when-not (jing/segment-address? id)
      (throw (ex-info "Event :id must be a valid segment address"
                      {:reason :invalid-event-id :id id})))
    (let [raw-body (select-keys event [:schema-version :view-name :op :tier
                                       :clock :origin :address :observed-prev])
          _ (when-not (= 8 (count raw-body))
              (throw (ex-info "Event envelope missing required normalized fields"
                              {:reason :missing-event-fields :keys (keys raw-body)})))
          body (validate-event-body raw-body)
          expected-id (jing/segment-key body)]
      (when-not (= id expected-id)
        (throw (ex-info "Event :id does not equal canonical (jing/segment-key body)"
                        {:reason :event-id-mismatch :id id :expected expected-id})))
      (assoc body :id id))))

(defn event->datoms
  "Encode a validated immutable `.chp` event into assertion-only `:view.event/*`
   datoms at transaction `t`. Zero retractions."
  [eid event t]
  (let [ev (validate-event event)]
    [[eid :view.event/id (:id ev) t datom/default-op]
     [eid :view.event/schema-version (:schema-version ev) t datom/default-op]
     [eid :view.event/view-name (:view-name ev) t datom/default-op]
     [eid :view.event/op (:op ev) t datom/default-op]
     [eid :view.event/tier (:tier ev) t datom/default-op]
     [eid :view.event/clock (:clock ev) t datom/default-op]
     [eid :view.event/origin (:origin ev) t datom/default-op]
     [eid :view.event/address (:address ev) t datom/default-op]
     [eid :view.event/observed-prev (:observed-prev ev) t datom/default-op]]))

;; ---------------------------------------------------------------------------
;; Single-Grammar Depth- & Node-Bounded EDN Parser
;; ---------------------------------------------------------------------------

(defn- edn-ws?
  [ch]
  (or (= ch \space) (= ch \tab) (= ch \newline) (= ch \return) (= ch \,)))

(defn- edn-delim?
  [ch]
  (or (edn-ws? ch)
      (= ch \[) (= ch \])
      (= ch \{) (= ch \})
      (= ch \() (= ch \))
      (= ch \") (= ch \;)))

(defn- hex-val
  [ch]
  (let [c (int ch)]
    (cond
      (and (>= c (int \0)) (<= c (int \9))) (- c (int \0))
      (and (>= c (int \a)) (<= c (int \f))) (+ 10 (- c (int \a)))
      (and (>= c (int \A)) (<= c (int \F))) (+ 10 (- c (int \A)))
      :else -1)))

(defn- parse-number-token
  [tok]
  (cond
    (re-matches #"[+-]?[0-9]+" tok)
    #?(:clj (Long/parseLong tok)
       :cljs (js/parseInt tok 10)
       :default (parse-long tok))

    (re-matches #"[+-]?[0-9]+\.[0-9]+([eE][+-]?[0-9]+)?" tok)
    #?(:clj (Double/parseDouble tok)
       :cljs (js/parseFloat tok)
       :default (parse-double tok))

    :else nil))

(defn read-bounded-edn
  "Single-grammar recursive-descent EDN parser enforcing upfront UTF-8 byte
   limit, nesting depth limit, and parsed node limit simultaneously.
   Accepts maps, vectors, lists, sets, strings, keywords, symbols, numbers,
   booleans, `nil`, and `;` comments; rejects reader tags/macros cleanly."
  ([source]
   (read-bounded-edn source default-bounds))
  ([source bounds]
   (let [{:keys [max-source-bytes max-nesting-depth max-ast-nodes]} (merge default-bounds bounds)
         max-nodes (long (or (* 4 max-ast-nodes) 16384))]
     (when-not (string? source)
       (throw (ex-info "EDN source must be a string" {:reason :invalid-source})))
     (let [nbytes (utf8-byte-length source)]
       (when (> nbytes max-source-bytes)
         (throw (ex-info "EDN source exceeds max-source-bytes"
                         {:reason :source-bytes-exceeded
                          :bytes nbytes
                          :max-source-bytes max-source-bytes}))))
     (let [n (count source)
           pos (volatile! 0)
           nodes (volatile! 0)
           bump-node! (fn []
                        (let [cnt (vswap! nodes inc)]
                          (when (> cnt max-nodes)
                            (throw (ex-info "EDN input exceeds node limit"
                                            {:reason :ast-nodes-exceeded
                                             :max-nodes max-nodes})))))
           peek-ch (fn [] (when (< @pos n) (.charAt ^String source @pos)))
           next-ch! (fn []
                      (when (< @pos n)
                        (let [c (.charAt ^String source @pos)]
                          (vswap! pos inc)
                          c)))
           skip-ws! (fn []
                      (loop []
                        (when-let [c (peek-ch)]
                          (cond
                            (edn-ws? c) (do (vswap! pos inc) (recur))
                            (= c \;) (do
                                       (loop []
                                         (when-let [cc (next-ch!)]
                                           (when-not (= cc \newline)
                                             (recur))))
                                       (recur))
                            :else nil))))
           read-string-lit!
           (fn []
             (next-ch!) ;; consume opening \"
             (let [sb #?(:clj (StringBuilder.) :default (atom ""))]
               (loop []
                 (let [c (next-ch!)]
                   (when (nil? c)
                     (throw (ex-info "Unterminated string literal in EDN"
                                     {:reason :edn-parse-error})))
                   (cond
                     (= c \")
                     #?(:clj (.toString sb) :default @sb)

                     (= c \\)
                     (let [e (next-ch!)]
                       (when (nil? e)
                         (throw (ex-info "Unterminated string escape in EDN"
                                         {:reason :edn-parse-error})))
                       (let [decoded
                             (case e
                               \" \"
                               \\ \\
                               \n \newline
                               \r \return
                               \t \tab
                               \u (let [h1 (some-> (next-ch!) hex-val)
                                        h2 (some-> (next-ch!) hex-val)
                                        h3 (some-> (next-ch!) hex-val)
                                        h4 (some-> (next-ch!) hex-val)]
                                    (when (or (nil? h1) (nil? h2) (nil? h3) (nil? h4)
                                              (neg? h1) (neg? h2) (neg? h3) (neg? h4))
                                      (throw (ex-info "Invalid \\u escape in EDN string"
                                                      {:reason :edn-parse-error})))
                                    (char (+ (* h1 4096) (* h2 256) (* h3 16) h4)))
                               (throw (ex-info (str "Unsupported escape \\" e " in EDN string")
                                               {:reason :edn-parse-error})))]
                         #?(:clj (.append sb decoded)
                            :default (swap! sb str decoded))
                         (recur)))

                     :else
                     (do
                       #?(:clj (.append sb c)
                          :default (swap! sb str c))
                       (recur)))))))
           read-token!
           (fn []
             (let [start @pos]
               (loop []
                 (when-let [c (peek-ch)]
                   (when-not (edn-delim? c)
                     (vswap! pos inc)
                     (recur))))
               (subs source start @pos)))]
       (letfn [(read-form! [depth]
                 (skip-ws!)
                 (let [c (peek-ch)]
                   (when (nil? c)
                     (throw (ex-info "Unexpected EOF in EDN" {:reason :edn-parse-error})))
                   (bump-node!)
                   (cond
                     (= c \") (read-string-lit!)

                     (= c \[)
                     (let [d (inc depth)]
                       (when (> d max-nesting-depth)
                         (throw (ex-info "Template nesting depth exceeded"
                                         {:reason :nesting-depth-exceeded
                                          :max-nesting-depth max-nesting-depth})))
                       (next-ch!)
                       (loop [acc (transient [])]
                         (skip-ws!)
                         (let [nc (peek-ch)]
                           (cond
                             (nil? nc) (throw (ex-info "Unterminated vector in EDN" {:reason :edn-parse-error}))
                             (= nc \]) (do (next-ch!) (persistent! acc))
                             :else (recur (conj! acc (read-form! d)))))))

                     (= c \{)
                     (let [d (inc depth)]
                       (when (> d max-nesting-depth)
                         (throw (ex-info "Template nesting depth exceeded"
                                         {:reason :nesting-depth-exceeded
                                          :max-nesting-depth max-nesting-depth})))
                       (next-ch!)
                       (loop [acc (transient {})]
                         (skip-ws!)
                         (let [nc (peek-ch)]
                           (cond
                             (nil? nc) (throw (ex-info "Unterminated map in EDN" {:reason :edn-parse-error}))
                             (= nc \}) (do (next-ch!) (persistent! acc))
                             :else
                             (let [k (read-form! d)]
                               (skip-ws!)
                               (when (or (nil? (peek-ch)) (= (peek-ch) \}))
                                 (throw (ex-info "Odd number of forms in EDN map" {:reason :edn-parse-error})))
                               (let [v (read-form! d)]
                                 (recur (assoc! acc k v))))))))

                     (= c \()
                     (let [d (inc depth)]
                       (when (> d max-nesting-depth)
                         (throw (ex-info "Template nesting depth exceeded"
                                         {:reason :nesting-depth-exceeded
                                          :max-nesting-depth max-nesting-depth})))
                       (next-ch!)
                       (loop [acc []]
                         (skip-ws!)
                         (let [nc (peek-ch)]
                           (cond
                             (nil? nc) (throw (ex-info "Unterminated list in EDN" {:reason :edn-parse-error}))
                             (= nc \)) (do (next-ch!) (apply list acc))
                             :else (recur (conj acc (read-form! d)))))))

                     (= c \#)
                     (do
                       (next-ch!)
                       (cond
                         (= (peek-ch) \{)
                         (let [d (inc depth)]
                           (when (> d max-nesting-depth)
                             (throw (ex-info "Template nesting depth exceeded"
                                             {:reason :nesting-depth-exceeded
                                              :max-nesting-depth max-nesting-depth})))
                           (next-ch!)
                           (loop [acc (transient #{})]
                             (skip-ws!)
                             (let [nc (peek-ch)]
                               (cond
                                 (nil? nc) (throw (ex-info "Unterminated set in EDN" {:reason :edn-parse-error}))
                                 (= nc \}) (do (next-ch!) (persistent! acc))
                                 :else (recur (conj! acc (read-form! d)))))))

                         (= (peek-ch) \:)
                         (let [ns-tok (read-token!)
                               ns-name (subs ns-tok 1)]
                           (when (or (str/blank? ns-name) (str/starts-with? ns-name ":") (str/includes? ns-name "/"))
                             (throw (ex-info (str "Invalid namespace map prefix in EDN: #" ns-tok)
                                             {:reason :edn-parse-error})))
                           (skip-ws!)
                           (when-not (= (peek-ch) \{)
                             (throw (ex-info (str "Expected { after namespace map prefix #" ns-tok)
                                             {:reason :edn-parse-error})))
                           (let [d (inc depth)]
                             (when (> d max-nesting-depth)
                               (throw (ex-info "Template nesting depth exceeded"
                                               {:reason :nesting-depth-exceeded
                                                :max-nesting-depth max-nesting-depth})))
                             (next-ch!)
                             (loop [acc (transient {})]
                               (skip-ws!)
                               (let [nc (peek-ch)]
                                 (cond
                                   (nil? nc) (throw (ex-info "Unterminated namespace map in EDN" {:reason :edn-parse-error}))
                                   (= nc \}) (do (next-ch!) (persistent! acc))
                                   :else
                                   (let [raw-k (read-form! d)
                                         k (cond
                                             (and (keyword? raw-k) (nil? (namespace raw-k)))
                                             (keyword ns-name (name raw-k))
                                             (and (symbol? raw-k) (nil? (namespace raw-k)))
                                             (symbol ns-name (name raw-k))
                                             :else raw-k)]
                                     (skip-ws!)
                                     (when (or (nil? (peek-ch)) (= (peek-ch) \}))
                                       (throw (ex-info "Odd number of forms in EDN namespace map" {:reason :edn-parse-error})))
                                     (let [v (read-form! d)]
                                       (recur (assoc! acc k v)))))))))

                         :else
                         (throw (ex-info "Unsupported EDN dispatch/reader macro"
                                         {:reason :edn-parse-error}))))

                     (or (= c \]) (= c \}) (= c \)))
                     (throw (ex-info (str "Unmatched delimiter in EDN: " c)
                                     {:reason :edn-parse-error}))

                     :else
                     (let [tok (read-token!)]
                       (cond
                         (= tok "nil") nil
                         (= tok "true") true
                         (= tok "false") false

                         (str/starts-with? tok ":")
                         (let [body (subs tok 1)]
                           (when (or (str/blank? body) (str/starts-with? body ":"))
                             (throw (ex-info (str "Invalid keyword in EDN: " tok)
                                             {:reason :edn-parse-error})))
                           (let [slash (str/index-of body "/")]
                             (if slash
                               (let [ns-part (subs body 0 slash)
                                     name-part (subs body (inc slash))]
                                 (when (or (str/blank? ns-part) (str/blank? name-part)
                                           (str/includes? name-part "/"))
                                   (throw (ex-info (str "Invalid namespaced keyword: " tok)
                                                   {:reason :edn-parse-error})))
                                 (keyword ns-part name-part))
                               (keyword body))))

                         :else
                         (if-let [num (parse-number-token tok)]
                           num
                           (if (re-matches #"[A-Za-z*+!\-_?'<>=][A-Za-z0-9*+!\-_?'<>=./]*" tok)
                             (let [slash (str/index-of tok "/")]
                               (if slash
                                 (let [ns-part (subs tok 0 slash)
                                       name-part (subs tok (inc slash))]
                                   (when (or (str/blank? ns-part) (str/blank? name-part)
                                             (str/includes? name-part "/"))
                                     (throw (ex-info (str "Invalid symbol: " tok)
                                                     {:reason :edn-parse-error})))
                                   (symbol ns-part name-part))
                                 (symbol tok)))
                             (throw (ex-info (str "Invalid EDN token: " tok)
                                             {:reason :edn-parse-error})))))))))]
         (let [result (read-form! 0)]
           (skip-ws!)
           (when (< @pos n)
             (throw (ex-info "Trailing tokens after EDN form" {:reason :edn-parse-error})))
           result))))))

;; ---------------------------------------------------------------------------
;; Closed-Allowlist Static & Dynamic Template Validation
;; ---------------------------------------------------------------------------

(defn valid-local-url?
  "True only for safe local `/images/...` paths without traversal or control chars."
  [v]
  (and (string? v)
       (let [s (str/trim v)
             low (str/lower-case s)]
         (and (str/starts-with? low "/images/")
              (not (str/includes? low ".."))
              (not (str/includes? low "\\"))
              (not (str/includes? s "\u0000"))
              (not (re-find #"[\r\n]" s))))))

(defn- special-form?
  [x]
  (and (vector? x) (keyword? (first x)) (= "chp" (namespace (first x)))))

(defn- normalize-attr-key
  [k]
  (cond
    (and (keyword? k) (nil? (namespace k)))
    (keyword (str/lower-case (name k)))

    (string? k)
    (let [low (str/lower-case k)]
      (when-not (str/includes? low "/")
        (keyword low)))

    :else nil))

(defn- scalar-attr-val?
  [v]
  (or (nil? v) (string? v) (number? v) (boolean? v)))

(defn- validate-attr-entry!
  "Enforce closed attribute allowlist, value-type restrictions, and local-image
   `:src` validation for element `tag`."
  [tag k v dynamic-eval?]
  (let [nk (normalize-attr-key k)]
    (when-not nk
      (throw (ex-info (str "Disallowed attribute key: " (pr-str k))
                      {:reason :disallowed-attribute :attr (str k)})))
    (cond
      (= nk :src)
      (do
        (when-not (= tag :img)
          (throw (ex-info (str "Attribute :src is only permitted on :img, not " tag)
                          {:reason :disallowed-attribute :attr :src :tag tag})))
        (when (or dynamic-eval? (not (special-form? v)))
          (when-not (valid-local-url? v)
            (throw (ex-info (str "Disallowed :img :src URL: " (pr-str v))
                            {:reason :disallowed-url :attr :src :value (str v)})))))

      (contains? allowed-attrs nk)
      (when (or dynamic-eval? (not (special-form? v)))
        (when-not (scalar-attr-val? v)
          (throw (ex-info (str "Disallowed non-scalar value for attribute " nk)
                          {:reason :disallowed-attr-value :attr nk}))))

      :else
      (throw (ex-info (str "Disallowed HTML attribute: " nk)
                      {:reason :disallowed-attribute :attr nk :tag tag})))))

(defn- validate-ast!
  "Walk the parsed template AST enforcing `max-ast-nodes`, closed tag/attribute
   allowlists, helper allowlists, and per-view action/route schemas."
  [view-name ast bounds]
  (let [max-nodes (:max-ast-nodes (merge default-bounds bounds))
        schema (get view-schemas view-name {:actions {} :routes #{}})
        counter (volatile! 0)
        bump! (fn []
                (let [n (vswap! counter inc)]
                  (when (> n max-nodes)
                    (throw (ex-info "Template AST exceeds max-ast-nodes"
                                    {:reason :ast-nodes-exceeded
                                     :max-ast-nodes max-nodes})))))]
    (letfn [(walk-expr [node]
              (bump!)
              (cond
                (or (nil? node) (string? node) (number? node) (boolean? node) (keyword? node))
                nil

                (special-form? node)
                (let [[op & args] node]
                  (case op
                    :chp/get
                    (when (empty? args)
                      (throw (ex-info ":chp/get requires a path" {:reason :invalid-ast})))

                    :chp/call
                    (let [[hid & hargs] args]
                      (when-not (contains? allowed-helpers hid)
                        (throw (ex-info (str "Disallowed helper: " hid)
                                        {:reason :disallowed-helper :helper hid})))
                      (let [arity (:arity (get allowed-helpers hid))]
                        (when (and (integer? arity) (not= arity (count hargs)))
                          (throw (ex-info (str "Wrong arity for helper " hid)
                                          {:reason :helper-arity :helper hid}))))
                      (doseq [a hargs] (walk-expr a)))

                    :chp/if
                    (do
                      (when-not (#{2 3} (count args))
                        (throw (ex-info ":chp/if requires 2 or 3 arguments" {:reason :invalid-ast})))
                      (walk-expr (first args))
                      (walk-node (second args))
                      (when (= 3 (count args)) (walk-node (nth args 2))))

                    :chp/when
                    (do
                      (when (< (count args) 2)
                        (throw (ex-info ":chp/when requires test and body" {:reason :invalid-ast})))
                      (walk-expr (first args))
                      (doseq [b (rest args)] (walk-node b)))

                    :chp/for
                    (let [[binding & body] args]
                      (when-not (and (vector? binding) (= 2 (count binding)) (symbol? (first binding)))
                        (throw (ex-info ":chp/for requires [sym coll-expr]" {:reason :invalid-ast})))
                      (walk-expr (second binding))
                      (doseq [b body] (walk-node b)))

                    :chp/let
                    (let [[bindings & body] args]
                      (when-not (and (vector? bindings) (even? (count bindings)))
                        (throw (ex-info ":chp/let requires even binding vector" {:reason :invalid-ast})))
                      (doseq [[sym expr] (partition 2 bindings)]
                        (when-not (symbol? sym)
                          (throw (ex-info ":chp/let binding name must be a symbol" {:reason :invalid-ast})))
                        (walk-expr expr))
                      (doseq [b body] (walk-node b)))

                    (throw (ex-info (str "Unknown :chp form in expression: " op)
                                    {:reason :unknown-form :form op}))))

                :else
                (throw (ex-info "Unsupported expression node in .chp template"
                                {:reason :invalid-expr :node node}))))

            (walk-node [node]
              (bump!)
              (cond
                (or (nil? node) (string? node) (number? node) (boolean? node))
                nil

                (special-form? node)
                (let [[op & args] node]
                  (case op
                    (:chp/get :chp/call :chp/if :chp/when :chp/for :chp/let)
                    (walk-expr node)

                    :chp/action
                    (let [[opts & body] args
                          act-k (:act opts)
                          spec (get-in schema [:actions act-k])
                          arg-key (:arg-key spec)
                          extra-key (get-in spec [:extra-signal :key])]
                      (when-not (and (map? opts) spec)
                        (throw (ex-info (str "Undeclared action for view " view-name ": " act-k)
                                        {:reason :undeclared-action :view view-name :act act-k})))
                      (when arg-key
                        (let [arg-expr (get opts arg-key)]
                          (when (nil? arg-expr)
                            (throw (ex-info (str "Missing action argument " arg-key)
                                            {:reason :missing-action-arg :arg-key arg-key})))
                          (walk-expr arg-expr)))
                      (when extra-key
                        (let [extra-expr (get opts extra-key)]
                          (when (nil? extra-expr)
                            (throw (ex-info (str "Missing action argument " extra-key)
                                            {:reason :missing-action-arg :arg-key extra-key})))
                          (walk-expr extra-expr)))
                      (doseq [[k v] (apply dissoc opts (remove nil? [:act arg-key extra-key]))]
                        (validate-attr-entry! :button k v false)
                        (when (special-form? v) (walk-expr v)))
                      (doseq [b body] (walk-node b)))

                    :chp/route
                    (let [[opts & body] args
                          to (:to opts)]
                      (when-not (and (map? opts) (contains? (:routes schema) to))
                        (throw (ex-info (str "Disallowed route target for view " view-name ": " to)
                                        {:reason :disallowed-route :view view-name :to to})))
                      (doseq [[k v] (dissoc opts :to)]
                        (validate-attr-entry! :button k v false)
                        (when (special-form? v) (walk-expr v)))
                      (doseq [b body] (walk-node b)))

                    :chp/input
                    (let [[opts & body] args
                          field-k (:field opts)
                          spec (get-in schema [:inputs field-k])]
                      (when-not (and (map? opts) spec (empty? body))
                        (throw (ex-info (str "Undeclared or invalid input for view " view-name ": " field-k)
                                        {:reason :undeclared-input :view view-name :field field-k})))
                      (doseq [[k v] (dissoc opts :field)]
                        (if (contains? #{:placeholder :value} k)
                          (do
                            (when-not (or (special-form? v) (scalar-attr-val? v))
                              (throw (ex-info (str "Disallowed non-scalar value for input attribute " k)
                                              {:reason :disallowed-attr-value :attr k})))
                            (when (special-form? v) (walk-expr v)))
                          (do
                            (validate-attr-entry! :input k v false)
                            (when (special-form? v) (walk-expr v))))))

                    (throw (ex-info (str "Unknown :chp directive: " op)
                                    {:reason :unknown-form :form op}))))

                (vector? node)
                (let [tag (first node)]
                  (when-not (and (keyword? tag) (nil? (namespace tag)))
                    (throw (ex-info "Hiccup element tag must be an unqualified keyword"
                                    {:reason :invalid-tag :tag tag})))
                  (let [ntag (keyword (str/lower-case (name tag)))]
                    (when-not (contains? allowed-tags ntag)
                      (throw (ex-info (str "Disallowed HTML tag: " tag)
                                      {:reason :disallowed-tag :tag tag})))
                    (let [maybe-attrs (second node)
                          has-attrs? (map? maybe-attrs)
                          children (if has-attrs? (drop 2 node) (rest node))]
                      (when has-attrs?
                        (doseq [[k v] maybe-attrs]
                          (validate-attr-entry! ntag k v false)
                          (when (special-form? v) (walk-expr v))))
                      (doseq [c children] (walk-node c)))))

                :else
                (throw (ex-info "Unsupported node in .chp template"
                                {:reason :invalid-node :node node}))))]
      (walk-node ast)
      {:view-name view-name
       :ast ast
       :node-count @counter})))

(defn compile-template
  "Parse and statically validate `.chp` EDN source for `view-name` under `bounds`."
  ([view-name source]
   (compile-template view-name source default-bounds))
  ([view-name source bounds]
   (let [ast (read-bounded-edn source bounds)]
     (validate-ast! view-name ast bounds))))

;; ---------------------------------------------------------------------------
;; Safe Action Lowering & Bounded Pure Evaluator
;; ---------------------------------------------------------------------------

(defn js-string-literal
  "Encode `s` as a JS single-quoted string literal safe for embedding inside an
   HTML attribute (escapes backslashes, quotes, angle brackets, ampersands,
   newlines, and Unicode line separators)."
  [s]
  (let [raw (str s)
        sb #?(:clj (StringBuilder. "'") :default (atom "'"))]
    #?(:clj
       (do
         (dotimes [i (count raw)]
           (let [ch (.charAt raw i)]
             (case ch
               \\ (.append sb "\\\\")
               \' (.append sb "\\'")
               \" (.append sb "\\\"")
               \< (.append sb "\\u003c")
               \> (.append sb "\\u003e")
               \& (.append sb "\\u0026")
               \newline (.append sb "\\n")
               \return (.append sb "\\r")
               \u2028 (.append sb "\\u2028")
               \u2029 (.append sb "\\u2029")
               (.append sb ch))))
         (.append sb \')
         (.toString sb))
       :default
       (str "'" (str/escape raw {\\ "\\\\" \' "\\'" \" "\\\"" \< "\\u003c"
                                 \> "\\u003e" \& "\\u0026" \newline "\\n" \return "\\r"
                                 \u2028 "\\u2028" \u2029 "\\u2029"}) "'"))))

(defn- esc-double-quoted-attr
  "Escape characters that could break out of a double-quoted HTML attribute
   (`&`, `\"`, `<`, `>`) while preserving single quotes inside JS string literals."
  [s]
  (-> (str s)
      (str/replace "&" "&amp;")
      (str/replace "\"" "&quot;")
      (str/replace "<" "&lt;")
      (str/replace ">" "&gt;")))

(defn- emit-js-attr-lit-bounded!
  "Stream a JS single-quoted string literal encoded for a double-quoted HTML
   attribute directly into `sb`, charging exact escaped UTF-8 bytes via
   `charge-bytes!` and `step!` before allocating past budget."
  [sb ^String raw charge-bytes! step!]
  (let [append-lit! (fn [^String s]
                      (charge-bytes! (utf8-byte-length s))
                      #?(:clj (.append ^StringBuilder sb s)
                         :default (swap! sb str s)))]
    (append-lit! "'")
    #?(:clj
       (let [n (.length raw)]
         (loop [i 0]
           (when (< i n)
             (when (zero? (bit-and i 63)) (step! 1))
             (let [cp (.codePointAt raw i)
                   step-i (Character/charCount cp)]
               (case cp
                 92 (append-lit! "\\\\")           ;; \
                 39 (append-lit! "\\'")            ;; '
                 34 (append-lit! "\\&quot;")       ;; " -> \" -> \&quot;
                 60 (append-lit! "\\u003c")        ;; <
                 62 (append-lit! "\\u003e")        ;; >
                 38 (append-lit! "\\u0026")        ;; &
                 10 (append-lit! "\\n")            ;; \n
                 13 (append-lit! "\\r")            ;; \r
                 8232 (append-lit! "\\u2028")      ;; \u2028
                 8233 (append-lit! "\\u2029")      ;; \u2029
                 (let [b (cond
                           (<= cp 0x7F) 1
                           (<= cp 0x7FF) 2
                           (<= cp 0xFFFF) 3
                           :else 4)]
                   (charge-bytes! b)
                   (.appendCodePoint ^StringBuilder sb cp)))
               (recur (+ i step-i))))))
       :default
       (let [encoded (esc-double-quoted-attr (js-string-literal raw))]
         (append-lit! (subs encoded 1 (dec (count encoded))))))
    (append-lit! "'")))

(defn- lower-action-attrs-bounded!
  "Incrementally build and budget-charge the lowered Datastar click attribute
   so oversized dynamic arguments abort before allocating the full attribute."
  ([base-path token act arg charge-bytes! step!]
   (lower-action-attrs-bounded! base-path token act arg nil nil charge-bytes! step!))
  ([base-path token act arg extra-sig extra-val charge-bytes! step!]
   (let [sb #?(:clj (StringBuilder. 96) :default (atom ""))
         append-raw! (fn [^String s]
                       (charge-bytes! (utf8-byte-length s))
                       #?(:clj (.append ^StringBuilder sb s)
                          :default (swap! sb str s)))]
     (append-raw! "$act=")
     (emit-js-attr-lit-bounded! sb (str act) charge-bytes! step!)
     (when (some? arg)
       (append-raw! "; $arg=")
       (emit-js-attr-lit-bounded! sb (str arg) charge-bytes! step!))
     (when (and extra-sig (some? extra-val))
       (append-raw! (str "; $" extra-sig "="))
       (emit-js-attr-lit-bounded! sb (str extra-val) charge-bytes! step!))
     (append-raw! "; @post(")
     (emit-js-attr-lit-bounded! sb (str base-path "/k/" token) charge-bytes! step!)
     (append-raw! ")")
     {"data-on:click" #?(:clj (.toString ^StringBuilder sb) :default @sb)})))

(defn- lower-enter-action-attrs-bounded!
  "Incrementally build and budget-charge a lowered Datastar Enter-key submission
   handler for a host-lowered `:chp/input`."
  [base-path token act charge-bytes! step!]
  (let [sb #?(:clj (StringBuilder. 96) :default (atom ""))
        append-raw! (fn [^String s]
                      (charge-bytes! (utf8-byte-length s))
                      #?(:clj (.append ^StringBuilder sb s)
                         :default (swap! sb str s)))]
    (append-raw! "evt.key==='Enter' && ($act=")
    (emit-js-attr-lit-bounded! sb (str act) charge-bytes! step!)
    (append-raw! ", @post(")
    (emit-js-attr-lit-bounded! sb (str base-path "/k/" token) charge-bytes! step!)
    (append-raw! "))")
    {"data-on:keydown" #?(:clj (.toString ^StringBuilder sb) :default @sb)}))

(defn lower-action-attrs
  "Host-side lowering of a validated typed action/route into a Datastar click
   attribute using JS-string-literal encoding + double-quoted HTML attribute escaping."
  [base-path token act arg]
  (lower-action-attrs-bounded! base-path token act arg (fn [_] nil) (fn [_] nil)))

(defn- scalar-str-arg?
  [v]
  (or (nil? v) (string? v) (number? v) (boolean? v) (keyword? v)))

(defn- scalar-utf8-bytes
  [v]
  (cond
    (nil? v) 0
    (string? v) (utf8-byte-length v)
    (keyword? v) (+ 1 (if-let [ns-s (namespace v)] (+ 1 (utf8-byte-length ns-s)) 0)
                    (utf8-byte-length (name v)))
    (boolean? v) (if v 4 5)
    (number? v) (utf8-byte-length (str v))
    :else (throw (ex-info "Disallowed non-scalar value in template string conversion"
                          {:reason :disallowed-text-value}))))

(defn- escape-html-bounded!
  "Single HTML text/attribute escaping boundary for all CHP text (literals,
   context values, and helper outputs). Charges exact escaped UTF-8 bytes
   incrementally while emitting so expansion bombs abort before allocating
   the full escaped string."
  [s charge-bytes! step!]
  (when-not (string? s)
    (throw (ex-info "Expected string for HTML escaping"
                    {:reason :disallowed-text-value})))
  #?(:clj
     (let [^String raw s
           n (.length raw)
           sb (StringBuilder. (min n 256))]
       (loop [i 0]
         (when (< i n)
           (let [cp (.codePointAt raw i)
                 step-i (Character/charCount cp)]
             (when (zero? (bit-and i 63))
               (step! 1))
             (case cp
               38 (do (charge-bytes! 5) (.append sb "&amp;"))   ;; &
               60 (do (charge-bytes! 4) (.append sb "&lt;"))    ;; <
               62 (do (charge-bytes! 4) (.append sb "&gt;"))    ;; >
               34 (do (charge-bytes! 6) (.append sb "&quot;"))  ;; \"
               39 (do (charge-bytes! 5) (.append sb "&#39;"))   ;; '
               (let [b (cond
                         (<= cp 0x7F) 1
                         (<= cp 0x7FF) 2
                         (<= cp 0xFFFF) 3
                         :else 4)]
                 (charge-bytes! b)
                 (.appendCodePoint sb cp)))
             (recur (+ i step-i)))))
       (.toString sb))
     :default
     (let [parts (atom [])]
       (doseq [ch s]
         (case ch
           \& (do (charge-bytes! 5) (swap! parts conj "&amp;"))
           \< (do (charge-bytes! 4) (swap! parts conj "&lt;"))
           \> (do (charge-bytes! 4) (swap! parts conj "&gt;"))
           \" (do (charge-bytes! 6) (swap! parts conj "&quot;"))
           \' (do (charge-bytes! 5) (swap! parts conj "&#39;"))
           (let [cs (str ch)]
             (charge-bytes! (utf8-byte-length cs))
             (swap! parts conj cs))))
       (apply str @parts))))

(defn- call-helper
  [hid args charge-bytes! step!]
  (case hid
    :format-algo
    (let [n (first args)]
      (when-not (or (nil? n) (number? n))
        (throw (ex-info ":format-algo requires a number or nil"
                        {:reason :disallowed-helper-arg :helper hid})))
      (streams/format-algo n))

    :format-price-vnd
    (let [n (first args)]
      (when-not (or (nil? n) (number? n))
        (throw (ex-info ":format-price-vnd requires a number or nil"
                        {:reason :disallowed-helper-arg :helper hid})))
      (streams/format-price-vnd n))

    :blank?
    (let [a (first args)]
      (when-not (or (nil? a) (string? a))
        (throw (ex-info ":blank? requires a string or nil"
                        {:reason :disallowed-helper-arg :helper hid})))
      (str/blank? a))

    :not-blank?
    (let [a (first args)]
      (when-not (or (nil? a) (string? a))
        (throw (ex-info ":not-blank? requires a string or nil"
                        {:reason :disallowed-helper-arg :helper hid})))
      (not (str/blank? a)))

    :empty?
    (let [a (first args)]
      (when-not (or (nil? a) (coll? a) (string? a))
        (throw (ex-info ":empty? requires a collection, string, or nil"
                        {:reason :disallowed-helper-arg :helper hid})))
      (empty? a))

    :pos?
    (let [n (first args)]
      (and (number? n) (pos? n)))

    :count
    (let [a (first args)]
      (when-not (or (nil? a) (coll? a) (string? a))
        (throw (ex-info ":count requires a collection, string, or nil"
                        {:reason :disallowed-helper-arg :helper hid})))
      (count a))

    :long
    (let [a (first args)]
      (when-not (or (nil? a) (number? a))
        (throw (ex-info ":long requires a number or nil"
                        {:reason :disallowed-helper-arg :helper hid})))
      (long (or a 0)))

    :mul
    (let [[a b] args]
      (when-not (and (or (nil? a) (number? a))
                     (or (nil? b) (number? b)))
        (throw (ex-info ":mul requires numbers or nil"
                        {:reason :disallowed-helper-arg :helper hid})))
      (* (long (or a 0)) (long (or b 0))))

    :eq
    (let [[a b] args]
      (when-not (and (scalar-str-arg? a) (scalar-str-arg? b))
        (throw (ex-info ":eq requires scalar arguments"
                        {:reason :disallowed-helper-arg :helper hid})))
      (= a b))

    :str
    (do
      (doseq [a args]
        (when-not (scalar-str-arg? a)
          (throw (ex-info ":str requires scalar arguments"
                          {:reason :disallowed-helper-arg :helper hid})))
        (let [b (scalar-utf8-bytes a)]
          (charge-bytes! b)
          (step! (quot b 64))))
      (apply str args))

    (throw (ex-info (str "Unknown helper: " hid) {:reason :disallowed-helper :helper hid}))))

(defn- eval-get
  [env path]
  (let [[head & more] path
        root (if (contains? env head)
               (get env head)
               (get env (if (keyword? head) (symbol (name head)) (keyword (name head)))))]
    (if (seq more)
      (get-in root more)
      root)))

(defn- validate-evaluated-hiccup!
  "Enforce the exact same closed tag/attribute/value-type allowlist on evaluated
   template output. Host-lowered interactive nodes (`:button`, `:input`,
   `:select`, `:option`, `:textarea`) carry `:chp/host-lowered?` metadata so
   templates can never forge raw interactive tags or `data-*`/`on*` attributes."
  [node]
  (cond
    (or (nil? node) (string? node) (number? node) (boolean? node))
    nil

    (vector? node)
    (let [tag (first node)
          host-lowered? (true? (:chp/host-lowered? (meta node)))
          host-btn? (and (= :button tag) host-lowered?)
          host-input? (and (= :input tag) host-lowered?)
          host-select? (and (= :select tag) host-lowered?)
          host-option? (and (= :option tag) host-lowered?)
          host-textarea? (and (= :textarea tag) host-lowered?)
          maybe-attrs (second node)
          has-attrs? (map? maybe-attrs)
          children (if has-attrs? (drop 2 node) (rest node))]
      (when-not (or host-btn? host-input? host-select? host-option? host-textarea?
                    (contains? allowed-tags tag))
        (throw (ex-info (str "Disallowed tag in evaluated output: " tag)
                        {:reason :disallowed-tag :tag tag})))
      (when has-attrs?
        (doseq [[k v] maybe-attrs]
          (cond
            (and host-btn? (or (= k :type) (= k "data-on:click") (= k :onclick)))
            (when-not (string? v)
              (throw (ex-info "Invalid host-lowered button attribute value"
                              {:reason :disallowed-attr-value :attr k})))

            (and host-input? (or (= k :type)
                                 (= k :placeholder)
                                 (= k :value)
                                 (= k :step)
                                 (= k :min)
                                 (= k "data-on:keydown")
                                 (and (string? k) (str/starts-with? k "data-bind:"))))
            (when-not (scalar-attr-val? v)
              (throw (ex-info "Invalid host-lowered input attribute value"
                              {:reason :disallowed-attr-value :attr k})))

            (and host-select? (and (string? k) (str/starts-with? k "data-bind:")))
            (when-not (scalar-attr-val? v)
              (throw (ex-info "Invalid host-lowered select attribute value"
                              {:reason :disallowed-attr-value :attr k})))

            (and host-option? (= k :value))
            (when-not (scalar-attr-val? v)
              (throw (ex-info "Invalid host-lowered option attribute value"
                              {:reason :disallowed-attr-value :attr k})))

            (and host-textarea? (or (= k :rows)
                                    (= k :placeholder)
                                    (and (string? k) (str/starts-with? k "data-bind:"))))
            (when-not (scalar-attr-val? v)
              (throw (ex-info "Invalid host-lowered textarea attribute value"
                              {:reason :disallowed-attr-value :attr k})))

            :else
            (validate-attr-entry! tag k v true))))
      (doseq [c children] (validate-evaluated-hiccup! c)))

    :else
    (throw (ex-info "Unsupported node in evaluated Hiccup" {:reason :invalid-node}))))

(defn eval-template
  "Pure, bounded evaluator for a compiled `.chp` template.
   Charges both step budget (`:max-eval-steps`) and produced UTF-8 byte budget
   (`:max-output-bytes`) incrementally during helper calls, scalar validation,
   and streaming HTML escaping (for all literals, context values, and helper
   results), then verifies evaluated output against the closed allowlist."
  ([compiled token context]
   (eval-template compiled token context default-bounds {}))
  ([compiled token context bounds]
   (eval-template compiled token context bounds {}))
  ([{:keys [view-name ast]} token context bounds render-opts]
   (let [eff-bounds (merge default-bounds bounds)
         max-steps (long (:max-eval-steps eff-bounds))
         max-out (long (:max-output-bytes eff-bounds))
         schema (get view-schemas view-name {:actions {} :routes #{}})
         base-path (or (:base-path render-opts) "")
         steps (volatile! 0)
         produced-bytes (volatile! 0)
         step! (fn [n]
                 (let [s (vswap! steps + (long n))]
                   (when (> s max-steps)
                     (throw (ex-info "Template evaluation exceeded max-eval-steps"
                                     {:reason :eval-steps-exceeded
                                      :max-eval-steps max-steps})))))
         charge-bytes! (fn [n]
                         (let [b (vswap! produced-bytes + (long n))]
                           (when (> b max-out)
                             (throw (ex-info "Template evaluation exceeded max-output-bytes"
                                             {:reason :output-budget-exhausted
                                              :max-output-bytes max-out})))))
         check-typed-arg! (fn [act-k arg-key arg-type v]
                            (case arg-type
                              :string (when-not (string? v)
                                        (throw (ex-info (str "Action " act-k " requires a string " arg-key)
                                                        {:reason :disallowed-action-arg
                                                         :act act-k
                                                         :arg-key arg-key})))
                              :integer (when-not (integer? v)
                                         (throw (ex-info (str "Action " act-k " requires an integer " arg-key)
                                                         {:reason :disallowed-action-arg
                                                          :act act-k
                                                          :arg-key arg-key})))
                              (when-not (scalar-str-arg? v)
                                (throw (ex-info (str "Action " act-k " requires a scalar " arg-key)
                                                {:reason :disallowed-action-arg
                                                 :act act-k
                                                 :arg-key arg-key}))))
                            v)]
     (letfn [(eval-expr [node env]
               (step! 1)
               (cond
                 (or (nil? node) (string? node) (number? node) (boolean? node) (keyword? node))
                 node

                 (special-form? node)
                 (let [[op & args] node]
                   (case op
                     :chp/get (eval-get env args)
                     :chp/call
                     (let [[hid & hargs] args
                           spec (get allowed-helpers hid)
                           _ (step! (or (:work spec) 1))
                           vargs (mapv #(eval-expr % env) hargs)
                           res (call-helper hid vargs charge-bytes! step!)]
                       (when (and (not= hid :str) (string? res))
                         (let [rb (utf8-byte-length res)]
                           (charge-bytes! rb)
                           (step! (quot rb 64))))
                       res)
                     :chp/if
                     (let [[test then else] args]
                       (if (eval-expr test env)
                         (eval-expr then env)
                         (when else (eval-expr else env))))
                     (throw (ex-info (str "Unsupported expr form: " op)
                                     {:reason :invalid-expr :form op}))))

                 :else node))

             (eval-attr-val [tag k v env]
               (let [ev (if (special-form? v) (eval-expr v env) v)]
                 (validate-attr-entry! tag k ev true)
                 (when (some? ev)
                   (charge-bytes! (+ (utf8-byte-length (name (normalize-attr-key k))) 4))
                   (if (string? ev)
                     (escape-html-bounded! ev charge-bytes! step!)
                     (do
                       (charge-bytes! (scalar-utf8-bytes ev))
                       ev)))))

             (emit-text-leaf [v]
               (cond
                 (nil? v) []
                 (string? v) [(escape-html-bounded! v charge-bytes! step!)]
                 (or (number? v) (boolean? v))
                 (do
                   (charge-bytes! (scalar-utf8-bytes v))
                   [v])
                 :else
                 (throw (ex-info "Disallowed non-scalar text value in template"
                                 {:reason :disallowed-text-value}))))

             ;; Returns a vector of Hiccup fragments (to support splicing :chp/when & :chp/for)
             (eval-node [node env]
               (step! 1)
               (cond
                 (nil? node) []
                 (or (string? node) (number? node) (boolean? node))
                 (emit-text-leaf node)

                 (special-form? node)
                 (let [[op & args] node]
                   (case op
                     (:chp/get :chp/call)
                     (emit-text-leaf (eval-expr node env))

                     :chp/if
                     (let [[test then else] args]
                       (if (eval-expr test env)
                         (eval-node then env)
                         (if else (eval-node else env) [])))

                     :chp/when
                     (let [[test & body] args]
                       (if (eval-expr test env)
                         (vec (mapcat #(eval-node % env) body))
                         []))

                     :chp/for
                     (let [[[sym coll-expr] & body] args
                           coll (eval-expr coll-expr env)]
                       (if (sequential? coll)
                         (vec (mapcat (fn [item]
                                        (step! 1)
                                        (let [env' (assoc env (keyword (name sym)) item sym item)]
                                          (mapcat #(eval-node % env') body)))
                                      coll))
                         []))

                     :chp/let
                     (let [[bindings & body] args
                           env' (reduce (fn [e [sym expr]]
                                          (let [v (eval-expr expr e)]
                                            (assoc e (keyword (name sym)) v sym v)))
                                        env
                                        (partition 2 bindings))]
                       (vec (mapcat #(eval-node % env') body)))

                     :chp/action
                     (let [[opts & body] args
                           act-k (:act opts)
                           spec (get-in schema [:actions act-k])
                           arg-key (:arg-key spec)
                           extra-sig (:extra-signal spec)
                           extra-key (:key extra-sig)
                           raw-arg (when arg-key
                                     (check-typed-arg! act-k arg-key (:arg-type spec)
                                                       (eval-expr (get opts arg-key) env)))
                           extra-val (when extra-key
                                       (check-typed-arg! act-k extra-key (:type extra-sig)
                                                         (eval-expr (get opts extra-key) env)))
                           extra-attrs (into {}
                                             (map (fn [[k v]] [k (eval-attr-val :button k v env)]))
                                             (apply dissoc opts (remove nil? [:act arg-key extra-key])))
                           eff-act (get-in render-opts [:action-overrides act-k] (:act spec))
                           _ (charge-bytes! 24)
                           lowered (if-let [client-fn (:client-fn spec)]
                                     (do (charge-bytes! (utf8-byte-length client-fn))
                                         {:onclick client-fn})
                                     (lower-action-attrs-bounded! base-path token eff-act raw-arg
                                                                  (:signal extra-sig) extra-val
                                                                  charge-bytes! step!))
                           attrs (merge {:type "button"} extra-attrs lowered)
                           children (vec (mapcat #(eval-node % env) body))]
                       [(with-meta (into [:button attrs] children) {:chp/host-lowered? true})])

                     :chp/route
                     (let [[opts & body] args
                           to (:to opts)
                           extra-attrs (into {}
                                             (map (fn [[k v]] [k (eval-attr-val :button k v env)]))
                                             (dissoc opts :to))
                           eff-act (or (:route-act render-opts) "nav")
                           eff-target (get-in render-opts [:route-overrides to] (name to))
                           _ (charge-bytes! 24)
                           lowered (lower-action-attrs-bounded! base-path token eff-act eff-target charge-bytes! step!)
                           attrs (merge {:type "button"} extra-attrs lowered)
                           children (vec (mapcat #(eval-node % env) body))]
                       [(with-meta (into [:button attrs] children) {:chp/host-lowered? true})])

                     :chp/input
                     (let [[opts] args
                           field-k (:field opts)
                           spec (get-in schema [:inputs field-k])
                           control-tag (or (:tag spec) :input)
                           extra-attrs (into {}
                                             (map (fn [[k v]]
                                                    (if (contains? #{:placeholder :value} k)
                                                      (let [ev (if (special-form? v) (eval-expr v env) v)]
                                                        (when-not (scalar-attr-val? ev)
                                                          (throw (ex-info (str "Disallowed non-scalar value for input attribute " k)
                                                                          {:reason :disallowed-attr-value :attr k})))
                                                        [k (when (some? ev)
                                                             (charge-bytes! (+ (utf8-byte-length (name k)) 4))
                                                             (if (string? ev)
                                                               (escape-html-bounded! ev charge-bytes! step!)
                                                               (do (charge-bytes! (scalar-utf8-bytes ev)) ev)))])
                                                      [k (eval-attr-val control-tag k v env)])))
                                             (dissoc opts :field))
                           _ (charge-bytes! 32)
                           bind-attr {(str "data-bind:" (:bind spec)) ""}]
                       (case control-tag
                         :select
                         (let [attrs (merge extra-attrs bind-attr)
                               opt-nodes (mapv (fn [[val-s label-s]]
                                                 (charge-bytes! (+ 24 (utf8-byte-length val-s) (utf8-byte-length label-s)))
                                                 (with-meta [:option {:value (escape-html-bounded! val-s charge-bytes! step!)}
                                                             (escape-html-bounded! label-s charge-bytes! step!)]
                                                   {:chp/host-lowered? true}))
                                               (:options spec))]
                           [(with-meta (into [:select attrs] opt-nodes) {:chp/host-lowered? true})])

                         :textarea
                         (let [attrs (merge (when-let [r (:rows spec)] {:rows r})
                                            extra-attrs
                                            bind-attr)]
                           [(with-meta [:textarea attrs] {:chp/host-lowered? true})])

                         (let [submit-attr (when-let [s-act (:submit-act spec)]
                                             (lower-enter-action-attrs-bounded! base-path token s-act charge-bytes! step!))
                               attrs (merge {:type (:type spec)}
                                            (select-keys spec [:step :min])
                                            extra-attrs
                                            bind-attr
                                            submit-attr)]
                           [(with-meta [:input attrs] {:chp/host-lowered? true})])))

                     (throw (ex-info (str "Unknown :chp form: " op)
                                     {:reason :unknown-form :form op}))))

                 (vector? node)
                 (let [tag (first node)
                       maybe-attrs (second node)
                       has-attrs? (map? maybe-attrs)
                       attrs (when has-attrs?
                               (into {} (map (fn [[k v]] [k (eval-attr-val tag k v env)])) maybe-attrs))
                       children (if has-attrs? (drop 2 node) (rest node))
                       _ (charge-bytes! (+ 5 (* 2 (utf8-byte-length (name tag)))))
                       eval-children (vec (mapcat #(eval-node % env) children))]
                   [(into (if has-attrs? [tag attrs] [tag]) eval-children)])

                 :else
                 (throw (ex-info "Unsupported evaluated node" {:reason :invalid-node}))))]
       (let [out (eval-node ast (or context {}))
             root (if (= 1 (count out))
                    (first out)
                    (into [:div] out))]
         (validate-evaluated-hiccup! root)
         root)))))

;; ---------------------------------------------------------------------------
;; Streaming UTF-8 Byte-Bounded HTML & SSE Serialization
;; ---------------------------------------------------------------------------

(def ^:private void-tags
  #{:area :base :br :col :embed :hr :img :input :link :meta :param :source :track :wbr})

(defn- style-map->css
  [m]
  (str/join ";"
            (for [[k v] m
                  :when (some? v)]
              (str (name k) ":" v))))

(defn- write-hiccup-to-sink!
  [hiccup emit!]
  (letfn [(walk [node]
            (cond
              (nil? node) nil
              (string? node) (emit! node)
              (or (number? node) (boolean? node)) (emit! (str node))
              (vector? node)
              (let [tag (first node)
                    tname (name tag)
                    maybe-attrs (second node)
                    has-attrs? (map? maybe-attrs)
                    children (if has-attrs? (drop 2 node) (rest node))]
                (emit! "<")
                (emit! tname)
                (when has-attrs?
                  (doseq [[k v] maybe-attrs
                          :when (and (some? v) (not (false? v)))]
                    (let [aname (if (keyword? k) (name k) (str k))]
                      (cond
                        (true? v)
                        (do (emit! " ") (emit! aname))

                        (and (= aname "style") (map? v))
                        (do (emit! " style=\"")
                            (emit! (style-map->css v))
                            (emit! "\""))

                        :else
                        (do (emit! " ")
                            (emit! aname)
                            (emit! "=\"")
                            (emit! (str v))
                            (emit! "\""))))))
                (emit! ">")
                (when-not (contains? void-tags (keyword (str/lower-case tname)))
                  (doseq [c children] (walk c))
                  (emit! "</")
                  (emit! tname)
                  (emit! ">")))
              (sequential? node) (doseq [c node] (walk c))
              :else (emit! (str node))))]
    (walk hiccup)))

(defn render-hiccup-bounded
  "Serialize Hiccup directly to HTML through a genuinely UTF-8 byte-bounded sink,
   aborting immediately without allocating the full output if `max-output-bytes`
   is exceeded."
  ([hiccup]
   (render-hiccup-bounded hiccup (:max-output-bytes default-bounds)))
  ([hiccup max-output-bytes]
   (let [limit (long (or max-output-bytes (:max-output-bytes default-bounds)))
         bytes-used (volatile! 0)
         sink #?(:clj (StringBuilder.) :default (atom []))
         emit! (fn [^String chunk]
                 (when (pos? (count chunk))
                   (let [next-b (+ @bytes-used (utf8-byte-length chunk))]
                     (when (> next-b limit)
                       (throw (ex-info "Rendered HTML exceeded max-output-bytes"
                                       {:reason :output-budget-exhausted
                                        :max-output-bytes limit})))
                     (vreset! bytes-used next-b)
                     #?(:clj (.append sink chunk)
                        :default (swap! sink conj chunk)))))]
     (write-hiccup-to-sink! hiccup emit!)
     #?(:clj (.toString sink)
        :default (apply str @sink)))))

(defn- compact-sse-fallback-hiccup
  [token]
  [:div (cond-> {:id "dao-commerce-app"}
          (and (string? token) (not (str/blank? token)))
          (assoc :data-token (catalog-view/esc token)))
   "View Temporarily Unavailable"])

(defn render-sse-patch-bounded
  "Serialize a complete Datastar SSE patch frame through the UTF-8 byte-bounded
   sink, committing the frame only after bounded encoding succeeds.
   Enforces `limit >= min-sse-frame-bytes` (and enough budget for the
   token-bearing compact unavailable root), encoding any overflow fallback
   strictly within the caller's `limit` while preserving `data-token`."
  ([hiccup max-output-bytes fallback-hiccup]
   (render-sse-patch-bounded hiccup max-output-bytes fallback-hiccup nil))
  ([hiccup max-output-bytes fallback-hiccup token]
   (let [limit (long (or max-output-bytes (:max-output-bytes default-bounds)))
         _ (when (< limit min-sse-frame-bytes)
             (throw (ex-info (str "SSE frame budget below minimum supported " min-sse-frame-bytes " bytes")
                             {:reason :invalid-frame-budget
                              :max-output-bytes limit
                              :min-sse-frame-bytes min-sse-frame-bytes})))
         prefix "event: datastar-patch-elements\ndata: elements "
         suffix "\n\n"
         encode-frame (fn [h]
                        (let [bytes-used (volatile! 0)
                              sink #?(:clj (StringBuilder.) :default (atom []))
                              emit! (fn [^String chunk]
                                      (when (pos? (count chunk))
                                        (let [clean (str/replace chunk #"\r?\n" " ")
                                              next-b (+ @bytes-used (utf8-byte-length clean))]
                                          (when (> next-b limit)
                                            (throw (ex-info "SSE frame exceeded max-output-bytes"
                                                            {:reason :output-budget-exhausted
                                                             :max-output-bytes limit})))
                                          (vreset! bytes-used next-b)
                                          #?(:clj (.append sink clean)
                                             :default (swap! sink conj clean)))))]
                          (let [overhead (+ (utf8-byte-length prefix) (utf8-byte-length suffix))]
                            (when (> overhead limit)
                              (throw (ex-info "SSE overhead exceeds max-output-bytes"
                                              {:reason :output-budget-exhausted
                                               :max-output-bytes limit})))
                            (vreset! bytes-used overhead))
                          (write-hiccup-to-sink! h emit!)
                          (str prefix #?(:clj (.toString sink) :default (apply str @sink)) suffix)))
         compact-fallback (compact-sse-fallback-hiccup token)]
     (try
       {:sse (encode-frame hiccup) :overflow? false :diagnostics []}
       (catch #?(:clj Throwable :default :default) t
         (let [fallback-sse (try
                              (encode-frame fallback-hiccup)
                              (catch #?(:clj Throwable :default :default) _
                                (try
                                  (encode-frame compact-fallback)
                                  (catch #?(:clj Throwable :default :default) _
                                    (throw (ex-info "SSE frame budget too small for token-preserving compact fallback"
                                                    {:reason :invalid-frame-budget
                                                     :max-output-bytes limit}))))))
               ]
           {:sse fallback-sse
            :overflow? true
            :diagnostics [{:kind :chp/output-budget-exhausted
                           :reason (or (:reason (ex-data t)) :output-budget-exhausted)
                           :max-output-bytes limit
                           :message (.getMessage t)}]}))))))

;; ---------------------------------------------------------------------------
;; Owner-Scoped Bounded LRU Cache, Immutable Prepared Env & Pure `render-view`
;; ---------------------------------------------------------------------------

(defn view-error-hiccup
  "Fixed, pure deterministic fallback Hiccup rendered when a view is missing,
   unavailable in `dao.jing`, fails ABI/bounds checks, or overflows output budget."
  [view-name]
  [:div {:class "panel" :data-chp-fallback (catalog-view/esc (str view-name))}
   [:h2 "View Temporarily Unavailable"]
   [:p "This view is currently unavailable. Please try again shortly."]])

(defn create-render-env
  "Create an owner-scoped local render environment with a bounded
   `[abi view-name addr]` LRU compilation cache and `:view-winners`-driven
   readiness table."
  ([]
   (create-render-env {}))
  ([{:keys [abi max-entries bounds]
     :or {abi execution-abi
          max-entries 64
          bounds default-bounds}}]
   {:abi abi
    :max-entries max-entries
    :bounds (merge default-bounds bounds)
    ;; {:order [[abi view-name addr] ...] :entries {[abi view-name addr] compiled}}
    :lru (atom {:order [] :entries {}})
    ;; {view-name {:event-id :address :abi :compiled}}
    :ready (atom {})
    ;; Owner-emitted diagnostics log (preparation + render diagnostics)
    :diagnostics (atom [])}))

(defn snapshot-render-env
  "Capture an immutable prepared render environment snapshot on the owner turn
   so `render-view` is strictly pure and never dereferences mutable atoms."
  [render-env]
  (when render-env
    {:abi (:abi render-env)
     :bounds (:bounds render-env)
     :ready (if (map? (:ready render-env))
              (:ready render-env)
              @(:ready render-env))}))

(defn record-diagnostics!
  "Append owner-captured diagnostics to `render-env`'s diagnostic log."
  [render-env diags]
  (when (and render-env (seq diags))
    (swap! (:diagnostics render-env) into diags))
  diags)

(defn- lru-get
  [lru-atom k]
  (let [entry (get-in @lru-atom [:entries k])]
    (when entry
      (swap! lru-atom update :order (fn [ord] (conj (vec (remove #{k} ord)) k)))
      entry)))

(defn- lru-put!
  [lru-atom max-entries k v]
  (swap! lru-atom
         (fn [{:keys [order entries]}]
           (let [order' (conj (vec (remove #{k} order)) k)
                 entries' (assoc entries k v)]
             (if (> (count order') max-entries)
               (let [evict-k (first order')]
                 {:order (subvec order' 1)
                  :entries (dissoc entries' evict-k)})
               {:order order'
                :entries entries'}))))
  v)

(defn sync-render-env!
  "Synchronize local render readiness from `(:view-winners snap)` on the owner's
   turn (outside `shop-begin`/`shop-project`).

   - Winning `:withdraw` removes `view-name` from `:ready`.
   - Winning `:publish` compiles/reuses `[abi view-name addr]` from `jing-store`,
     isolating compilation by view contract, then rechecks that both current
     winning `:event-id` AND `abi` match before installing into `:ready`.
   Returns an immutable prepared snapshot."
  [render-env jing-store snap-or-fn]
  (let [get-snap (if (fn? snap-or-fn) snap-or-fn (constantly snap-or-fn))
        snap (get-snap)
        winners (or (:view-winners snap) {})
        abi (:abi render-env)
        bounds (:bounds render-env)
        lru (:lru render-env)
        ready (:ready render-env)
        diags (:diagnostics render-env)]
    ;; Remove views no longer present in winners
    (doseq [vn (keys @ready)]
      (when-not (contains? winners vn)
        (swap! ready dissoc vn)))
    (doseq [[view-name winner] winners]
      (if (= :withdraw (:op winner))
        (swap! ready dissoc view-name)
        (let [event-id (:id winner)
              addr (:address winner)
              cur (get @ready view-name)]
          (when-not (and cur
                         (= event-id (:event-id cur))
                         (= abi (:abi cur)))
            (let [cache-k [abi view-name addr]
                  cached (lru-get lru cache-k)]
              (if cached
                ;; Recheck current winner :event-id AND :abi before installing
                (let [latest-winner (get-in (get-snap) [:view-winners view-name])]
                  (when (and (= :publish (:op latest-winner))
                             (= event-id (:id latest-winner))
                             (= abi (:abi render-env)))
                    (swap! ready assoc view-name {:event-id event-id
                                                  :address addr
                                                  :abi abi
                                                  :compiled cached})))
                (let [blob (try (jing/get jing-store addr ::missing)
                                (catch #?(:clj Throwable :default :default) t
                                  (swap! diags conj {:kind :chp/blob-read-error
                                                     :view view-name
                                                     :event-id event-id
                                                     :address addr
                                                     :message (.getMessage t)})
                                  ::error))]
                  (cond
                    (or (= ::missing blob) (= ::error blob))
                    (do
                      (swap! ready dissoc view-name)
                      (when (= ::missing blob)
                        (swap! diags conj {:kind :chp/blob-missing
                                           :view view-name
                                           :event-id event-id
                                           :address addr})))

                    (not (and (map? blob) (string? (:chp/source blob))))
                    (do
                      (swap! ready dissoc view-name)
                      (swap! diags conj {:kind :chp/invalid-blob
                                         :view view-name
                                         :event-id event-id
                                         :address addr}))

                    :else
                    (try
                      (let [compiled (compile-template view-name (:chp/source blob) bounds)
                            _ (lru-put! lru (:max-entries render-env) cache-k compiled)
                            ;; Recheck current winner :event-id AND :abi before installing
                            latest-winner (get-in (get-snap) [:view-winners view-name])]
                        (if (and (= :publish (:op latest-winner))
                                 (= event-id (:id latest-winner))
                                 (= abi (:abi render-env)))
                          (swap! ready assoc view-name {:event-id event-id
                                                        :address addr
                                                        :abi abi
                                                        :compiled compiled})
                          (swap! ready dissoc view-name)))
                      (catch #?(:clj Throwable :default :default) t
                        (swap! ready dissoc view-name)
                        (swap! diags conj {:kind :chp/compile-error
                                           :view view-name
                                           :event-id event-id
                                           :address addr
                                           :reason (:reason (ex-data t))
                                           :message (.getMessage t)})))))))))))
    (snapshot-render-env render-env)))

(defn render-view
  "Strictly pure view renderer (zero I/O, zero atom derefs, zero stream writes).
   Expects an immutable `prepared-env` captured via `snapshot-render-env` on the
   owner turn. Returns `{:hiccup <hiccup> :diagnostics [<diag> ...]}`."
  ([prepared-env snap view-name token context]
   (render-view prepared-env snap view-name token context {}))
  ([prepared-env snap view-name token context render-opts]
   (when (and prepared-env (not (map? (:ready prepared-env))))
     (throw (ex-info "render-view requires an immutable prepared-env snapshot (not a live mutable render-env)"
                     {:reason :mutable-render-env})))
   (let [winner (get-in snap [:view-winners view-name])
         ready-entry (get-in prepared-env [:ready view-name])
         abi (:abi prepared-env)
         bounds (or (:bounds prepared-env) default-bounds)]
     (cond
       (or (nil? winner) (= :withdraw (:op winner)))
       {:hiccup (view-error-hiccup view-name)
        :diagnostics [{:kind :chp/view-not-active :view view-name}]}

       (not (and ready-entry
                 (= (:id winner) (:event-id ready-entry))
                 (= abi (:abi ready-entry))))
       {:hiccup (view-error-hiccup view-name)
        :diagnostics [{:kind :chp/view-not-ready
                       :view view-name
                       :event-id (:id winner)
                       :address (:address winner)}]}

       :else
       (try
         (let [hiccup (eval-template (:compiled ready-entry) token context bounds render-opts)
               _ (render-hiccup-bounded hiccup (:max-output-bytes bounds))]
           {:hiccup hiccup :diagnostics []})
         (catch #?(:clj Throwable :default :default) t
           {:hiccup (view-error-hiccup view-name)
            :diagnostics [{:kind :chp/render-error
                           :view view-name
                           :event-id (:id winner)
                           :reason (:reason (ex-data t))
                           :message (.getMessage t)}]}))))))

;; ---------------------------------------------------------------------------
;; Packaged Baseline Defaults Loader
;; ---------------------------------------------------------------------------

#?(:clj
   (defn load-packaged-default
     "Read a packaged `.chp` resource from classpath or fallback `resources/<path>`."
     [resource-path]
     (or (when-let [url (clojure.java.io/resource resource-path)]
           (slurp url))
         (let [f (File. (str "resources/" resource-path))]
           (when (.isFile f)
             (slurp f)))
         (throw (ex-info (str "Packaged .chp resource not found: " resource-path)
                         {:reason :missing-packaged-resource :resource resource-path})))))

(defn baseline-entries-for-manifest
  "Construct `[{:event ... :blob ...}]` for all views in `manifest` (`:tier 0`,
   `:clock (:version manifest)`, `:origin dao.commerce/default`)."
  ([]
   (baseline-entries-for-manifest pilot-defaults-manifest))
  ([manifest]
   (let [ver (long (:version manifest))]
     (mapv (fn [{:keys [name resource source]}]
             (let [src (or source
                           #?(:clj (load-packaged-default resource)
                              :default (throw (ex-info "Inline :source required for non-JVM manifest"
                                                       {:reason :missing-packaged-resource
                                                        :resource resource}))))
                   blob (make-chp-blob src)
                   addr (blob-address blob)
                   ev (mint-event {:schema-version 1
                                   :view-name name
                                   :op :publish
                                   :tier 0
                                   :clock ver
                                   :origin default-origin
                                   :address addr
                                   :observed-prev :view/none})]
               {:event ev :blob blob}))
           (:views manifest)))))

;; ---------------------------------------------------------------------------
;; Bounded Request Parsing & Owner-Turn HTTP Handler (GET /status, POST /publish)
;; ---------------------------------------------------------------------------

(defn edn-response
  [status body]
  {:status status
   :headers {"content-type" "application/edn; charset=utf-8"
             "cache-control" "no-store"}
   :body (pr-str body)})

#?(:clj
   (defn read-body-bounded
     "Read request body with a hard byte cap BEFORE allocating/decoding.
      Never calls unbounded `slurp` on an `InputStream`."
     [body max-bytes]
     (let [limit (long max-bytes)]
       (cond
         (nil? body) ""

         (string? body)
         (do
           (when (> (utf8-byte-length body) limit)
             (throw (ex-info "Request body exceeds max-body-bytes"
                             {:reason :body-too-large :max-bytes limit})))
           body)

         (bytes? body)
         (let [^bytes bs body]
           (when (> (alength bs) limit)
             (throw (ex-info "Request body exceeds max-body-bytes"
                             {:reason :body-too-large :max-bytes limit})))
           (String. bs StandardCharsets/UTF_8))

         (instance? InputStream body)
         (let [^InputStream in body
               buf (byte-array 4096)
               out (ByteArrayOutputStream.)]
           (loop [total 0]
             (let [n (.read in buf)]
               (if (neg? n)
                 (String. (.toByteArray out) StandardCharsets/UTF_8)
                 (let [next-total (+ total n)]
                   (when (> next-total limit)
                     (throw (ex-info "Request body exceeds max-body-bytes"
                                     {:reason :body-too-large :max-bytes limit})))
                   (.write out buf 0 n)
                   (recur next-total))))))

         :else
         (throw (ex-info "Unsupported request body type"
                         {:reason :invalid-body}))))))

(defn- normalize-headers
  [hdrs]
  (into {} (map (fn [[k v]] [(str/lower-case (str k)) v])) (or hdrs {})))

(defn- resolve-permitted-origins
  [principal]
  (cond
    (set? (:permitted-origins principal)) (:permitted-origins principal)
    (string? (:origin principal)) #{(:origin principal)}
    :else #{}))

(defn handle-chp-request
  "Owner-turn handler for `/admin/chp/status` and `/admin/chp/publish`.
   Never spawns threads; enforces fail-closed authentication, credential-owned
   origin authorization, bounded body + depth-limited EDN parsing, and shutdown
   fencing."
  [{:keys [status-fn admit-fn auth-fn fenced? bounds]} req]
  (let [eff-bounds (merge default-bounds bounds)
        max-body (+ 8192 (long (:max-source-bytes eff-bounds)))
        uri (or (:uri req) (:http/path req))
        method (or (:request-method req) (:http/method req))
        headers (normalize-headers (or (:headers req) (:http/headers req)))
        norm-req {:request-method method
                  :uri uri
                  :headers headers
                  :body (or (:body req) (:http/body req))}]
    (cond
      (and (= method :get) (= uri "/admin/chp/status"))
      (if-not (and auth-fn (auth-fn norm-req))
        (edn-response 401 {:status :unauthorized})
        (edn-response 200 (status-fn)))

      (and (= method :post) (= uri "/admin/chp/publish"))
      (if fenced?
        (edn-response 503 {:status :shutting-down})
        (if-let [principal (when auth-fn (auth-fn norm-req))]
          (try
            (let [raw #?(:clj (read-body-bounded (:body norm-req) max-body)
                         :default (let [s (str (or (:body norm-req) ""))]
                                    (when (> (utf8-byte-length s) max-body)
                                      (throw (ex-info "Request body exceeds max-body-bytes"
                                                      {:reason :body-too-large :max-bytes max-body})))
                                    s))
                  payload (read-bounded-edn raw (assoc eff-bounds :max-source-bytes max-body))
                  _ (when-not (map? payload)
                      (throw (ex-info "Publish payload must be an EDN map"
                                      {:reason :invalid-request})))
                  event (validate-event (:event payload))
                  blob (:blob payload)
                  permitted-origins (resolve-permitted-origins principal)
                  permitted-tiers (or (:permitted-tiers principal) #{1})
                  hdr-origin (get headers "x-chp-origin")]
              (cond
                (not (contains? permitted-origins (:origin event)))
                (edn-response 403 {:status :forbidden
                                   :reason :origin-not-permitted
                                   :event-origin (:origin event)})

                (and (not (str/blank? (str hdr-origin)))
                     (not= hdr-origin (:origin event)))
                (edn-response 403 {:status :forbidden
                                   :reason :origin-mismatch
                                   :header-origin hdr-origin
                                   :event-origin (:origin event)})

                (not (contains? permitted-tiers (:tier event)))
                (edn-response 403 {:status :forbidden
                                   :reason :tier-not-permitted
                                   :tier (:tier event)})

                :else
                (edn-response 200 (admit-fn event blob))))
            (catch #?(:clj clojure.lang.ExceptionInfo :default Exception) ex
              (let [data (ex-data ex)
                    reason (:reason data)
                    code (case reason
                           (:body-too-large :source-bytes-exceeded) 413
                           (:origin-mismatch :origin-not-permitted :tier-not-permitted) 403
                           (:clock-overflow) 409
                           400)]
                (edn-response code {:status :rejected
                                    :reason (or reason :invalid-request)
                                    :message (.getMessage ex)})))
            (catch #?(:clj Throwable :default :default) t
              (edn-response 500 {:status :error :message (.getMessage t)})))
          (edn-response 401 {:status :unauthorized})))

      :else (edn-response 404 {:status :not-found}))))
