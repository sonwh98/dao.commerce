(ns dao.commerce.view
  "Pure HTML and Datastar SSE projections for Flourish.
   The catalog & live inventory HTML is pre-materialized by the independent
   `dao.commerce.catalog-view` stream interpreter; `dao.space` order queries come from
   the peer `dao.commerce.indexer` interpreter."
  (:require [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.store :as store]
            [clojure.string :as str]))

(defn esc
  "Escape HTML text and attribute values."
  [s]
  (-> (str s)
      (str/replace "&" "&amp;")
      (str/replace "<" "&lt;")
      (str/replace ">" "&gt;")
      (str/replace "\"" "&quot;")
      (str/replace "'" "&#39;")))

(defn- sse-patch
  [html-fragment]
  (let [one-line (str/replace (str html-fragment) #"\r?\n" " ")]
    (str "event: datastar-patch-elements\ndata: elements " one-line "\n\n")))

(defn expired-sse
  [app-id reload-href]
  (sse-patch
    (str "<div id=\"" (esc app-id) "\" class=\"container\">"
         "<div class=\"panel\"><h2>Session refreshed</h2>"
         "<p>Your Flourish session has timed out. Reload to reconnect with the bakery.</p>"
         "<a class=\"btn btn-primary\" href=\"" (esc reload-href) "\">Return to Flourish</a>"
         "</div></div>")))

(defn- importmap-html
  [{:keys [pera-sdk-url algosdk-url]}]
  (str "<script type=\"importmap\">"
       "{\"imports\":{"
       "\"@perawallet/connect\":\"" (esc pera-sdk-url) "\","
       "\"algosdk\":\"" (esc algosdk-url) "\""
       "}}"
       "</script>"))

(defn- page-shell
  [{:keys [title token base-path network merchant-wallet pera-sdk-url algosdk-url initial-html]}]
  (let [sub-url (str base-path "/s/" token)]
    (str "<!doctype html>"
         "<html lang=\"en\">"
         "<head>"
         "<meta charset=\"utf-8\">"
         "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">"
         "<title>" (esc title) "</title>"
         "<link rel=\"preconnect\" href=\"https://fonts.googleapis.com\">"
         "<link rel=\"preconnect\" href=\"https://fonts.gstatic.com\" crossorigin>"
         "<link href=\"https://fonts.googleapis.com/css2?family=Cormorant+Garamond:ital,wght@0,600;0,700;1,600&family=Plus+Jakarta+Sans:wght@400;500;600;700&display=swap\" rel=\"stylesheet\">"
         "<link rel=\"stylesheet\" href=\"/css/flourish.css\">"
         (importmap-html {:pera-sdk-url pera-sdk-url :algosdk-url algosdk-url})
         "<script type=\"module\" src=\"/js/datastar.js\"></script>"
         "<script type=\"module\" src=\"/js/pera-bridge.js\"></script>"
         "</head>"
         "<body data-init=\"@get('" (esc sub-url) "', {retry: 'always'})\">"
         "<div id=\"flourish-config\" data-network=\"" (esc network)
         "\" data-merchant-wallet=\"" (esc merchant-wallet)
         "\" data-base-path=\"" (esc base-path) "\"></div>"
         initial-html
         "</body></html>")))

(defn- logo-img
  [cls alt]
  (str "<img class=\"" cls "\" src=\"/images/flourish.jpg\" alt=\"" (esc alt)
       "\" onerror=\"this.onerror=null;this.src='/images/flourish-emblem.svg';\">"))

(defn- post-action-attr
  "Datastar click handler posting a static JSON act/arg payload."
  ([base-path token act]
   (post-action-attr base-path token act nil))
  ([base-path token act arg]
   (str "data-on:click=\"$act='" (esc act) "'"
        (when (some? arg) (str "; $arg='" (esc arg) "'"))
        "; @post('" base-path "/k/" token "')\"")))

;; ---------------------------------------------------------------------------
;; Customer Storefront Projection (/)
;; ---------------------------------------------------------------------------

(defn- cart-summary
  [st cart]
  (let [catalog (into {} (map (juxt :slug identity) (store/list-available-products st)))
        lines (->> cart
                   (keep (fn [[slug qty]]
                           (let [q (long (or qty 0))
                                 p (get catalog (name slug))]
                             (when (and p (pos? q))
                               (assoc p :qty q
                                        :line-algo (* q (:price-microalgo p))
                                        :line-vnd (* q (:price-vnd p)))))))
                   vec)]
    {:lines lines
     :count (reduce + 0 (map :qty lines))
     :total-algo (reduce + 0 (map :line-algo lines))
     :total-vnd (reduce + 0 (map :line-vnd lines))}))

(defn- filter-products
  [products category search]
  (let [q-low (str/lower-case (str/trim (str search)))]
    (->> products
         (filter (fn [p]
                   (and (or (str/blank? (str category)) (= category (:category p)))
                        (or (str/blank? q-low)
                            (str/includes? (str/lower-case (:name p)) q-low)
                            (str/includes? (str/lower-case (:description p)) q-low)
                            (str/includes? (str/lower-case (:ingredients p)) q-low)
                            (str/includes? (str/lower-case (:kind p)) q-low)))))
         vec)))

(defn- shop-header
  [token {:keys [page wallet]} cart-count]
  (str "<div class=\"ribbon\">"
       "<strong>Flourish Online Bakery</strong> · Stone-milled in Saigon, delivered chilled to misty <strong>Da Lat, VN</strong> · Pay with <strong>Algorand Pera Wallet</strong>"
       "</div>"
       "<header class=\"site-header\">"
       "<div class=\"header-inner\">"
       "<button type=\"button\" class=\"brand\" " (post-action-attr "" token "nav" "catalog") ">"
       (logo-img "brand-logo" "Flourish Baked by Generations")
       "<div><div class=\"brand-title\">Flourish</div>"
       "<div class=\"brand-sub\">Baked by Generations · Saigon &rarr; Da Lat</div></div>"
       "</button>"
       "<nav class=\"nav-links\" aria-label=\"Store navigation\">"
       "<button type=\"button\" class=\"nav-btn" (when (= page "catalog") " active") "\" "
       (post-action-attr "" token "nav" "catalog") ">Shop</button>"
       "<button type=\"button\" class=\"nav-btn" (when (= page "cart") " active") "\" "
       (post-action-attr "" token "nav" "cart") ">Basket "
       (when (pos? cart-count) (str "<span class=\"cart-badge\">" cart-count "</span>"))
       "</button>"
       "<button type=\"button\" class=\"nav-btn" (when (= page "orders") " active") "\" "
       (post-action-attr "" token "nav" "orders") ">My Orders</button>"
       "<a class=\"nav-btn\" href=\"/admin\">Merchant</a>"
       "</nav>"
       "<div class=\"wallet-bar\">"
       (if (store/valid-algo-address? wallet)
         (str "<span class=\"wallet-pill\" title=\"" (esc wallet) "\">&#9679; "
              (esc (store/short-wallet wallet)) "</span>"
              "<button type=\"button\" class=\"btn btn-outline btn-sm\" onclick=\"window.FlourishPera?.disconnect()\">Disconnect</button>")
         "<button type=\"button\" class=\"btn btn-pera\" onclick=\"window.FlourishPera?.connect()\">Connect Pera Wallet</button>")
       "</div>"
       "</div></header>"))

(defn- render-product-card
  [token p]
  (str "<article class=\"product-card\">"
       "<div class=\"product-media\">"
       "<img src=\"" (esc (:image p)) "\" alt=\"" (esc (:name p))
       "\" onerror=\"this.onerror=null;this.src='/images/" (esc (:slug p)) ".svg';\">"
       "<span class=\"kind-badge\">" (esc (:kind p)) "</span>"
       "</div>"
       "<div class=\"product-body\">"
       "<div class=\"product-category\">" (esc (:category p)) " &middot; " (esc (:unit p)) "</div>"
       "<h3 class=\"product-title\">" (esc (:name p)) "</h3>"
       "<p class=\"product-desc\">" (esc (:description p)) "</p>"
       "<div class=\"product-meta\">" (esc (:fulfillment p)) "</div>"
       "<div class=\"product-footer\">"
       "<div>"
       "<div class=\"price-algo\">" (esc (store/format-algo (:price-microalgo p))) "</div>"
       (when (pos? (long (or (:price-vnd p) 0)))
         (str "<div class=\"price-vnd\">~" (esc (store/format-price-vnd (:price-vnd p))) "</div>"))
       "</div>"
       "<div style=\"display:flex;gap:0.4rem;\">"
       "<button type=\"button\" class=\"btn btn-outline btn-sm\" "
       (post-action-attr "" token "item" (:slug p)) ">Details</button>"
       "<button type=\"button\" class=\"btn btn-primary btn-sm\" "
       (post-action-attr "" token "add" (:slug p)) ">Add</button>"
       "</div>"
       "</div>"
       "</div></article>"))

(defn- render-catalog-page
  [st token {:keys [category search]}]
  (let [cats (store/list-categories st)]
    (str "<section class=\"hero\">"
         "<div>"
         "<span class=\"hero-eyebrow\">Online-Only Artisan Bakery &amp; Highland Pantry</span>"
         "<h1>Wholesome grains, slow-fermented in Saigon for misty Da Lat mornings.</h1>"
         "<p>Every loaf, heritage flour, and baking workshop is crafted in small batches and delivered straight to Da Lat. Your Algorand Pera Wallet is your account—no passwords, instant on-chain checkout.</p>"
         "<div class=\"hero-meta\">"
         "<span>&#127806; Stone-Milled Heritage Grains</span>"
         "<span>&#127794; Cold-Chain Saigon &rarr; Da Lat</span>"
         "<span>&#9889; Algorand Pera Wallet Checkout</span>"
         "</div>"
         "</div>"
         "<div class=\"hero-logo-card\">"
         (logo-img "" "Flourish — Baked by Generations")
         "</div>"
         "</section>"
         "<div class=\"catalog-toolbar\">"
         "<div class=\"category-pills\">"
         "<button type=\"button\" class=\"pill" (when (str/blank? (str category)) " active") "\" "
         (post-action-attr "" token "category" "") ">All Offerings</button>"
         (apply str
                (for [c cats]
                  (str "<button type=\"button\" class=\"pill" (when (= c category) " active") "\" "
                       (post-action-attr "" token "category" c) ">" (esc c) "</button>")))
         "</div>"
         "<div class=\"search-box\">"
         "<input class=\"input\" type=\"search\" placeholder=\"Search breads, grains, services...\" "
         "data-bind:q value=\"" (esc (or search "")) "\" "
         "data-on:keydown=\"evt.key==='Enter' && ($act='search', @post('/k/" token "'))\">"
         "<button type=\"button\" class=\"btn btn-pine btn-sm\" "
         "data-on:click=\"$act='search'; @post('/k/" token "')\">Search</button>"
         "</div>"
         "</div>"
         (catalog-view/render-catalog-grid (:catalog-view st) token category search))))

(defn- render-item-page
  [st token {:keys [selected]}]
  (if-let [p (store/get-product st selected)]
    (str "<div class=\"panel\">"
         "<button type=\"button\" class=\"btn btn-outline btn-sm\" style=\"margin-bottom:1rem;\" "
         (post-action-attr "" token "nav" "catalog") ">&larr; Back to Shop</button>"
         "<div class=\"checkout-grid\">"
         "<div class=\"product-media\" style=\"border-radius:16px;\">"
         "<img src=\"" (esc (:image p)) "\" alt=\"" (esc (:name p))
         "\" onerror=\"this.onerror=null;this.src='/images/" (esc (:slug p)) ".svg';\">"
         "<span class=\"kind-badge\">" (esc (:kind p)) "</span>"
         "</div>"
         "<div>"
         "<div class=\"product-category\">" (esc (:category p)) " &middot; " (esc (:unit p)) "</div>"
         "<h2 style=\"margin-top:0.3rem;\">" (esc (:name p)) "</h2>"
         "<p>" (esc (:description p)) "</p>"
         (when-not (str/blank? (:ingredients p))
           (str "<p><strong>Grains / Included:</strong> " (esc (:ingredients p)) "</p>"))
         "<p><strong>Fulfillment:</strong> " (esc (:fulfillment p)) "</p>"
         "<div style=\"margin:1.25rem 0;\">"
         "<div class=\"price-algo\" style=\"font-size:1.5rem;\">" (esc (store/format-algo (:price-microalgo p))) "</div>"
         (when (pos? (long (or (:price-vnd p) 0)))
           (str "<div class=\"price-vnd\">Approx. " (esc (store/format-price-vnd (:price-vnd p))) "</div>"))
         "</div>"
         "<div style=\"display:flex;gap:0.75rem;flex-wrap:wrap;\">"
         "<button type=\"button\" class=\"btn btn-primary\" "
         (post-action-attr "" token "add" (:slug p)) ">Add to Basket</button>"
         "<button type=\"button\" class=\"btn btn-pine\" "
         (post-action-attr "" token "nav" "cart") ">Go to Checkout</button>"
         "</div>"
         "</div></div></div>")
    (str "<div class=\"panel\"><p>Item not found.</p>"
         "<button type=\"button\" class=\"btn btn-primary\" "
         (post-action-attr "" token "nav" "catalog") ">Return to Shop</button></div>")))

(defn- render-cart-page
  [st token {:keys [wallet]} summary]
  (let [{:keys [lines total-algo total-vnd]} summary
        summary-text (str/join ", " (map #(str (:qty %) "x " (:name %)) lines))]
    (str "<div class=\"checkout-grid\">"
         "<div class=\"panel\">"
         "<h2>Your Basket</h2>"
         (if (empty? lines)
           (str "<p>Your basket is currently empty. Explore our Saigon-baked sourdoughs, heritage grains, and Da Lat subscriptions.</p>"
                "<button type=\"button\" class=\"btn btn-primary\" "
                (post-action-attr "" token "nav" "catalog") ">Browse Offerings</button>")
           (str (apply str
                       (for [item lines]
                         (str "<div class=\"cart-row\">"
                              "<div><strong>" (esc (:name item)) "</strong>"
                              "<div class=\"price-vnd\">" (esc (:unit item)) " &middot; "
                              (esc (store/format-algo (:price-microalgo item))) " each</div></div>"
                              "<div class=\"qty-controls\">"
                              "<button type=\"button\" class=\"btn btn-outline btn-sm\" "
                              (post-action-attr "" token "dec" (:slug item)) ">-</button>"
                              "<span>" (:qty item) "</span>"
                              "<button type=\"button\" class=\"btn btn-outline btn-sm\" "
                              (post-action-attr "" token "add" (:slug item)) ">+</button>"
                              "<button type=\"button\" class=\"btn btn-danger btn-sm\" "
                              (post-action-attr "" token "remove" (:slug item)) ">Remove</button>"
                              "</div></div>")))
                "<div style=\"display:flex;justify-content:space-between;align-items:center;padding-top:1rem;\">"
                "<strong>Total</strong>"
                "<div style=\"text-align:right;\">"
                "<div class=\"price-algo\" style=\"font-size:1.3rem;\">" (esc (store/format-algo total-algo)) "</div>"
                (when (pos? total-vnd)
                  (str "<div class=\"price-vnd\">~" (esc (store/format-price-vnd total-vnd)) "</div>"))
                "</div></div>"))
         "</div>"
         "<div class=\"panel\">"
         "<h2>Da Lat Delivery &amp; Pera Checkout</h2>"
         (if-not (store/valid-algo-address? wallet)
           (str "<div class=\"notice\">Connect your <strong>Algorand Pera Wallet</strong> to sign in and pay for your order. Your wallet address is your Flourish account.</div>"
                "<button type=\"button\" class=\"btn btn-pera\" onclick=\"window.FlourishPera?.connect()\">Connect Pera Wallet</button>")
           (str "<p style=\"font-size:0.86rem;color:var(--ink-soft);\">Account: <span class=\"mono\">"
                (esc (store/short-wallet wallet)) "</span></p>"
                "<div class=\"form-grid\">"
                "<div class=\"form-field\"><label for=\"order-recipient\">Recipient Name</label>"
                "<input id=\"order-recipient\" class=\"input\" type=\"text\" placeholder=\"Nguyen Minh\"></div>"
                "<div class=\"form-field\"><label for=\"order-phone\">Phone (VN)</label>"
                "<input id=\"order-phone\" class=\"input\" type=\"tel\" placeholder=\"090 123 4567\"></div>"
                "<div class=\"form-field full\"><label for=\"order-area\">Delivery Zone (Saigon &rarr; Da Lat)</label>"
                "<select id=\"order-area\" class=\"select\">"
                (apply str (for [area store/delivery-areas]
                             (str "<option value=\"" (esc area) "\">" (esc area) "</option>")))
                "</select></div>"
                "<div class=\"form-field full\"><label for=\"order-address\">Street Address / Homestay / Cafe</label>"
                "<input id=\"order-address\" class=\"input\" type=\"text\" placeholder=\"12 Xuan Truong, Da Lat, Lam Dong\"></div>"
                "<div class=\"form-field full\"><label for=\"order-notes\">Baking or Delivery Notes</label>"
                "<textarea id=\"order-notes\" class=\"textarea\" rows=\"2\" placeholder=\"Slice sourdough? Preferred morning delivery window?\"></textarea></div>"
                "</div>"
                "<div style=\"margin-top:1.1rem;\">"
                (if (empty? lines)
                  "<button type=\"button\" class=\"btn btn-outline\" disabled>Add items to pay</button>"
                  (str "<button type=\"button\" class=\"btn btn-pera\" "
                       "onclick=\"window.FlourishPera?.payAndSubmitOrder(" total-algo ", '"
                       (esc (str/replace summary-text "'" "")) "')\">"
                       "Pay " (esc (store/format-algo total-algo)) " with Pera Wallet</button>"))
                "</div>"))
         "</div></div>")))

(defn- render-orders-page
  [st token {:keys [wallet]}]
  (str "<div class=\"panel\">"
       "<h2>My Orders</h2>"
       (if-not (store/valid-algo-address? wallet)
         (str "<p>Connect your Algorand Pera Wallet to view orders linked to your account.</p>"
              "<button type=\"button\" class=\"btn btn-pera\" onclick=\"window.FlourishPera?.connect()\">Connect Pera Wallet</button>")
         (let [orders (store/list-orders-by-wallet st wallet)]
           (if (empty? orders)
             (str "<p>No orders yet for <span class=\"mono\">" (esc (store/short-wallet wallet)) "</span>.</p>"
                  "<button type=\"button\" class=\"btn btn-primary\" "
                  (post-action-attr "" token "nav" "catalog") ">Start Shopping</button>")
             (str "<p style=\"color:var(--ink-soft);font-size:0.88rem;\">Signed in as <span class=\"mono\">"
                  (esc wallet) "</span></p>"
                  "<div class=\"table-wrap\"><table>"
                  "<thead><tr><th>Order</th><th>Items</th><th>Delivery</th><th>Total</th><th>Algorand TX</th><th>Status</th></tr></thead>"
                  "<tbody>"
                  (apply str
                         (for [o orders]
                           (str "<tr>"
                                "<td><strong>" (esc (:id o)) "</strong></td>"
                                "<td>" (esc (str/join ", " (map #(str (:qty %) "x " (:name %)) (:items o)))) "</td>"
                                "<td>" (esc (:delivery-area o)) "<br><span class=\"price-vnd\">"
                                (esc (:delivery-address o)) "</span></td>"
                                "<td><strong>" (esc (store/format-algo (:total-microalgo o))) "</strong></td>"
                                "<td class=\"mono\">" (esc (store/short-wallet (:tx-id o))) "</td>"
                                "<td><span class=\"status-chip " (esc (:status o)) "\">" (esc (:status o)) "</span></td>"
                                "</tr>")))
                  "</tbody></table></div>"))))
       "</div>"))

(defn- shop-body-html
  [st token model]
  (let [summary (cart-summary st (:cart model))
        page (or (:page model) "catalog")]
    (str "<div id=\"flourish-app\" data-token=\"" (esc token)
         "\" data-signals=\"{act:'',arg:'',q:''}\">"
         (shop-header token model (:count summary))
         "<main class=\"container\">"
         "<div id=\"pera-status\" class=\"notice\" style=\"display:none;\"></div>"
         (when-not (str/blank? (str (:flash-msg model)))
           (str "<div class=\"notice " (esc (or (:flash-kind model) "")) "\">"
                (esc (:flash-msg model)) "</div>"))
         (case page
           "item" (render-item-page st token model)
           "cart" (render-cart-page st token model summary)
           "orders" (render-orders-page st token model)
           (render-catalog-page st token model))
         "</main>"
         "<footer class=\"site-footer\"><div class=\"footer-inner\">"
         "<div><strong>Flourish — Baked by Generations</strong> &middot; Online Bakery in Saigon delivering to Da Lat, Lam Dong, VN</div>"
         "<div>Powered by <strong>dao.star</strong> &middot; <strong>dao.space</strong> &middot; <strong>Algorand Pera Wallet</strong></div>"
         "</div></footer>"
         "</div>")))

(defn shop-begin
  [st token]
  (let [{:keys [network merchant-wallet pera-sdk-url algosdk-url]} (:config st)]
    (page-shell
      {:title "Flourish — Baked by Generations | Saigon to Da Lat Online Bakery"
       :token token
       :base-path ""
       :network network
       :merchant-wallet merchant-wallet
       :pera-sdk-url (or pera-sdk-url "https://cdn.jsdelivr.net/npm/@perawallet/connect@1.4.2/+esm")
       :algosdk-url (or algosdk-url "https://cdn.jsdelivr.net/npm/algosdk@2.9.0/+esm")
       :initial-html (shop-body-html st token {:page "catalog" :cart {}})})))

(defn shop-project
  [st token model]
  (sse-patch (shop-body-html st token model)))

;; ---------------------------------------------------------------------------
;; Merchant Backend Projection (/admin)
;; ---------------------------------------------------------------------------

(defn- admin-header
  [token {:keys [tab wallet]}]
  (str "<div class=\"ribbon\">"
       "<strong>Flourish Merchant Backend</strong> · Orders &amp; Catalog Management · Pera Wallet Authentication"
       "</div>"
       "<header class=\"site-header\">"
       "<div class=\"header-inner\">"
       "<div class=\"brand\">"
       (logo-img "brand-logo" "Flourish Merchant")
       "<div><div class=\"brand-title\">Flourish Studio</div>"
       "<div class=\"brand-sub\">Merchant Backend &amp; Catalog</div></div>"
       "</div>"
       "<nav class=\"nav-links\">"
       "<button type=\"button\" class=\"nav-btn" (when (= tab "orders") " active") "\" "
       (post-action-attr "/admin" token "tab" "orders") ">Orders</button>"
       "<button type=\"button\" class=\"nav-btn" (when (= tab "products") " active") "\" "
       (post-action-attr "/admin" token "tab" "products") ">Products &amp; Services</button>"
       "<button type=\"button\" class=\"nav-btn" (when (= tab "add-product") " active") "\" "
       (post-action-attr "/admin" token "tab" "add-product") ">+ Add Offering</button>"
       "<a class=\"nav-btn\" href=\"/\">&larr; Storefront</a>"
       "</nav>"
       "<div class=\"wallet-bar\">"
       (if (store/valid-algo-address? wallet)
         (str "<span class=\"wallet-pill\" title=\"" (esc wallet) "\">&#9679; "
              (esc (store/short-wallet wallet)) "</span>"
              "<button type=\"button\" class=\"btn btn-outline btn-sm\" onclick=\"window.FlourishPera?.disconnect()\">Sign Out</button>")
         "<button type=\"button\" class=\"btn btn-pera\" onclick=\"window.FlourishPera?.connect()\">Sign In with Pera Wallet</button>")
       "</div>"
       "</div></header>"))

(defn- render-admin-orders
  [st token {:keys [status-filter]}]
  (let [all-orders (store/list-orders st)
        orders (if (str/blank? (str status-filter))
                 all-orders
                 (vec (filter #(= status-filter (:status %)) all-orders)))]
    (str "<div class=\"panel\">"
         "<div style=\"display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:0.75rem;margin-bottom:1rem;\">"
         "<h2 style=\"margin:0;\">Customer Orders</h2>"
         "<div class=\"category-pills\">"
         "<button type=\"button\" class=\"pill" (when (str/blank? (str status-filter)) " active") "\" "
         (post-action-attr "/admin" token "filter-status" "") ">All (" (count all-orders) ")</button>"
         (apply str
                (for [s store/valid-order-statuses]
                  (str "<button type=\"button\" class=\"pill" (when (= s status-filter) " active") "\" "
                       (post-action-attr "/admin" token "filter-status" s) ">" (esc s) "</button>")))
         "</div></div>"
         (if (empty? orders)
           "<p>No orders match this status yet.</p>"
           (str "<div class=\"table-wrap\"><table>"
                "<thead><tr><th>Order</th><th>Customer Wallet</th><th>Recipient &amp; Da Lat Delivery</th><th>Items</th><th>Total</th><th>Status &amp; Actions</th></tr></thead>"
                "<tbody>"
                (apply str
                       (for [o orders]
                         (str "<tr>"
                              "<td><strong>" (esc (:id o)) "</strong><br><span class=\"mono price-vnd\">TX: "
                              (esc (store/short-wallet (:tx-id o))) "</span></td>"
                              "<td class=\"mono\">" (esc (store/short-wallet (:wallet o))) "</td>"
                              "<td><strong>" (esc (:recipient o)) "</strong> (" (esc (:phone o)) ")<br>"
                              (esc (:delivery-area o)) "<br><span class=\"price-vnd\">"
                              (esc (:delivery-address o)) "</span>"
                              (when-not (str/blank? (:notes o))
                                (str "<br><em>Note: " (esc (:notes o)) "</em>"))
                              "</td>"
                              "<td>" (esc (str/join ", " (map #(str (:qty %) "x " (:name %)) (:items o)))) "</td>"
                              "<td><strong>" (esc (store/format-algo (:total-microalgo o))) "</strong></td>"
                              "<td><span class=\"status-chip " (esc (:status o)) "\">" (esc (:status o)) "</span>"
                              "<div style=\"display:flex;gap:0.3rem;flex-wrap:wrap;margin-top:0.5rem;\">"
                              (apply str
                                     (for [nxt ["baking" "in-transit" "delivered"]]
                                       (when (not= nxt (:status o))
                                         (str "<button type=\"button\" class=\"btn btn-outline btn-sm\" "
                                              "data-on:click=\"$act='update-order-status'; $arg='" (esc (:id o))
                                              "'; $status='" nxt "'; @post('/admin/k/" token "')\">"
                                              (esc nxt) "</button>"))))
                              "</div></td>"
                              "</tr>")))
                "</tbody></table></div>"))
         "</div>")))

(defn- render-admin-products
  [st token]
  (let [prods (store/list-products st)]
    (str "<div class=\"panel\">"
         "<div style=\"display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:0.75rem;margin-bottom:1rem;\">"
         "<h2 style=\"margin:0;\">Catalog Products &amp; Services (" (count prods) ")</h2>"
         "<button type=\"button\" class=\"btn btn-primary btn-sm\" "
         (post-action-attr "/admin" token "tab" "add-product") ">+ Add New Offering</button>"
         "</div>"
         "<div class=\"table-wrap\"><table>"
         "<thead><tr><th>Offering</th><th>Type</th><th>Category</th><th>Price</th><th>Live Stock</th><th>Storefront</th></tr></thead>"
         "<tbody>"
         (apply str
                (for [p prods]
                  (str "<tr>"
                       "<td><strong>" (esc (:name p)) "</strong><br><span class=\"price-vnd\">"
                       (esc (:unit p)) " &middot; /" (esc (:slug p)) "</span></td>"
                       "<td><span class=\"status-chip\">" (esc (:kind p)) "</span></td>"
                       "<td>" (esc (:category p)) "</td>"
                       "<td><strong>" (esc (store/format-algo (:price-microalgo p))) "</strong>"
                       (when (pos? (long (or (:price-vnd p) 0)))
                         (str "<br><span class=\"price-vnd\">" (esc (store/format-price-vnd (:price-vnd p))) "</span>"))
                       "</td>"
                       "<td><strong>" (long (or (:stock p) 0)) "</strong> left "
                       "<button type=\"button\" class=\"btn btn-outline btn-sm\" style=\"margin-left:0.35rem;\" "
                       (post-action-attr "/admin" token "add-stock" (:slug p)) ">+5 Batch</button></td>"
                       "<td>"
                       "<button type=\"button\" class=\"btn btn-sm " (if (:available? p) "btn-pine" "btn-outline") "\" "
                       (post-action-attr "/admin" token "toggle-product" (:slug p)) ">"
                       (if (:available? p) "Visible" "Hidden") "</button>"
                       "</td></tr>")))
         "</tbody></table></div></div>")))

(defn- render-admin-add-product
  [token]
  (str "<div class=\"panel\">"
       "<h2>Add Product or Service</h2>"
       "<p style=\"color:var(--ink-soft);margin-top:-0.4rem;margin-bottom:1.25rem;\">New items transact directly into <strong>dao.space</strong> + <strong>dao.jing</strong> and appear immediately on the Flourish storefront. Supports breads, pastries, grains, pantry goods, merchandise, and services.</p>"
       "<div class=\"form-grid\">"
       "<div class=\"form-field\"><label for=\"p-name\">Name *</label>"
       "<input id=\"p-name\" class=\"input\" type=\"text\" data-bind:pName placeholder=\"Da Lat Artichoke &amp; Rosemary Focaccia\"></div>"
       "<div class=\"form-field\"><label for=\"p-kind\">Offering Kind</label>"
       "<select id=\"p-kind\" class=\"select\" data-bind:pKind>"
       "<option value=\"bread\">Bread</option>"
       "<option value=\"pastry\">Pastry</option>"
       "<option value=\"grain\">Wholesome Grain / Flour</option>"
       "<option value=\"pantry\">Pantry / Coffee / Honey</option>"
       "<option value=\"service\">Service / Workshop / Subscription</option>"
       "<option value=\"merch\">Merchandise / Gift Box</option>"
       "</select></div>"
       "<div class=\"form-field\"><label for=\"p-category\">Category</label>"
       "<input id=\"p-category\" class=\"input\" type=\"text\" data-bind:pCategory placeholder=\"Artisan Breads\"></div>"
       "<div class=\"form-field\"><label for=\"p-unit\">Unit / Portion</label>"
       "<input id=\"p-unit\" class=\"input\" type=\"text\" data-bind:pUnit placeholder=\"700g loaf or 1 session\"></div>"
       "<div class=\"form-field\"><label for=\"p-algo\">Price (ALGO) *</label>"
       "<input id=\"p-algo\" class=\"input\" type=\"number\" step=\"0.1\" min=\"0.1\" data-bind:pAlgo placeholder=\"12.5\"></div>"
       "<div class=\"form-field\"><label for=\"p-vnd\">Reference Price (VND)</label>"
       "<input id=\"p-vnd\" class=\"input\" type=\"number\" step=\"1000\" min=\"0\" data-bind:pVnd placeholder=\"165000\"></div>"
       "<div class=\"form-field\"><label for=\"p-stock\">Initial Bake Batch Stock</label>"
       "<input id=\"p-stock\" class=\"input\" type=\"number\" step=\"1\" min=\"0\" data-bind:pStock placeholder=\"10\"></div>"
       "<div class=\"form-field\"><label for=\"p-fulfillment\">Fulfillment Method</label>"
       "<input id=\"p-fulfillment\" class=\"input\" type=\"text\" data-bind:pFulfillment placeholder=\"Saigon Bake -> Da Lat Cold-Chain\"></div>"
       "<div class=\"form-field full\"><label for=\"p-image\">Image Path</label>"
       "<input id=\"p-image\" class=\"input\" type=\"text\" data-bind:pImage placeholder=\"/images/flourish.jpg\"></div>"
       "<div class=\"form-field full\"><label for=\"p-ingredients\">Ingredients / Deliverables</label>"
       "<input id=\"p-ingredients\" class=\"input\" type=\"text\" data-bind:pIngredients placeholder=\"Organic wheat, Da Lat rosemary, olive oil, sea salt\"></div>"
       "<div class=\"form-field full\"><label for=\"p-desc\">Description</label>"
       "<textarea id=\"p-desc\" class=\"textarea\" rows=\"3\" data-bind:pDesc placeholder=\"Describe the flavor, grain provenance, or service details...\"></textarea></div>"
       "</div>"
       "<div style=\"margin-top:1.25rem;display:flex;gap:0.75rem;\">"
       "<button type=\"button\" class=\"btn btn-primary\" "
       "data-on:click=\"$act='add-product'; @post('/admin/k/" token "')\">Publish to Storefront</button>"
       "<button type=\"button\" class=\"btn btn-outline\" "
       (post-action-attr "/admin" token "tab" "products") ">Cancel</button>"
       "</div></div>"))

(defn- admin-body-html
  [st token model]
  (let [wallet (:wallet model)
        authed? (store/admin-authorized? st wallet)
        tab (or (:tab model) "orders")
        orders (store/list-orders st)
        prods (store/list-products st)
        total-rev (reduce + 0 (map :total-microalgo orders))
        pending-count (count (remove #(#{"delivered" "cancelled"} (:status %)) orders))
        manifest (some-> (store/manifest-address st) name)]
    (str "<div id=\"flourish-admin\" data-token=\"" (esc token)
         "\" data-signals=\"{act:'',arg:'',status:'',pName:'',pKind:'bread',pCategory:'Artisan Breads',pAlgo:'',pVnd:'',pUnit:'750g loaf',pStock:'10',pDesc:'',pIngredients:'',pImage:'/images/flourish.jpg',pFulfillment:'Saigon Bake -> Da Lat Cold-Chain'}\">"
         (admin-header token model)
         "<main class=\"container\">"
         "<div id=\"pera-status\" class=\"notice\" style=\"display:none;\"></div>"
         (when-not (str/blank? (str (:flash-msg model)))
           (str "<div class=\"notice " (esc (or (:flash-kind model) "")) "\">"
                (esc (:flash-msg model)) "</div>"))
         (if-not authed?
           (str "<div class=\"panel\" style=\"max-width:560px;margin:2rem auto;text-align:center;\">"
                "<h2>Merchant Sign-In</h2>"
                (if (store/valid-algo-address? wallet)
                  (str "<p class=\"notice error\">Wallet <span class=\"mono\">" (esc (store/short-wallet wallet))
                       "</span> is not in FLOURISH_ADMIN_WALLETS.</p>")
                  "<p>Connect your authorized <strong>Algorand Pera Wallet</strong> to view customer orders and publish products or services to the Flourish storefront.</p>")
                "<button type=\"button\" class=\"btn btn-pera\" onclick=\"window.FlourishPera?.connect()\">Sign In with Pera Wallet</button>"
                "</div>")
           (str (when (empty? (get-in st [:config :admin-wallets]))
                  "<div class=\"notice\">Dev mode: <code>FLOURISH_ADMIN_WALLETS</code> is unset, so any connected Pera Wallet can preview the merchant backend.</div>")
                "<div class=\"stats-row\">"
                "<div class=\"stat-card\"><div class=\"stat-label\">Total Orders</div><div class=\"stat-value\">" (count orders) "</div></div>"
                "<div class=\"stat-card\"><div class=\"stat-label\">Open Fulfillment</div><div class=\"stat-value\">" pending-count "</div></div>"
                "<div class=\"stat-card\"><div class=\"stat-label\">Catalog Offerings</div><div class=\"stat-value\">" (count prods) "</div></div>"
                "<div class=\"stat-card\"><div class=\"stat-label\">Algorand Volume</div><div class=\"stat-value\">" (esc (store/format-algo total-rev)) "</div></div>"
                (when manifest
                  (str "<div class=\"stat-card\"><div class=\"stat-label\">dao.jing Manifest</div><div class=\"mono\" style=\"margin-top:0.5rem;word-break:break-all;\">" (esc (subs manifest 0 (min 20 (count manifest)))) "...</div></div>"))
                "</div>"
                (case tab
                  "products" (render-admin-products st token)
                  "add-product" (render-admin-add-product token)
                  (render-admin-orders st token model))))
         "</main></div>")))

(defn admin-begin
  [st token]
  (let [{:keys [network merchant-wallet pera-sdk-url algosdk-url]} (:config st)]
    (page-shell
      {:title "Flourish Studio — Merchant Backend"
       :token token
       :base-path "/admin"
       :network network
       :merchant-wallet merchant-wallet
       :pera-sdk-url (or pera-sdk-url "https://cdn.jsdelivr.net/npm/@perawallet/connect@1.4.2/+esm")
       :algosdk-url (or algosdk-url "https://cdn.jsdelivr.net/npm/algosdk@2.9.0/+esm")
       :initial-html (admin-body-html st token {:tab "orders"})})))

(defn admin-project
  [st token model]
  (sse-patch (admin-body-html st token model)))
