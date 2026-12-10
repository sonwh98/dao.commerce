(ns dao.commerce.view
  "Pure Hiccup views (rendered via `stigmergy.ikota`) and Datastar SSE projections
   for dao.commerce.
   Aligned with Datom.world's second axiom: every domain projection (products, live
   stock, categories, orders, baskets) is read strictly from the independent
   `dao.commerce.catalog-view` stream interpreter snapshot—never querying `dao.space`
   or `dao.commerce.indexer` during HTML construction."
  (:require [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.chp :as chp]
            [dao.commerce.client-program :as client-program]
            [dao.commerce.streams :as streams]
            [clojure.string :as str]
            [stigmergy.ikota :as ikota]))

(def esc catalog-view/esc)

(defn render-hiccup
  "Render a Hiccup data structure to an HTML string via `stigmergy.ikota`."
  [hiccup]
  (ikota/hiccup->html-str hiccup))

(defn- sse-patch
  ([hiccup]
   (let [one-line (str/replace (render-hiccup hiccup) #"\r?\n" " ")]
     (str "event: datastar-patch-elements\ndata: elements " one-line "\n\n")))
  ([hiccup max-output-bytes fallback-hiccup]
   (let [html (try
                (chp/render-hiccup-bounded hiccup max-output-bytes)
                (catch #?(:clj Throwable :default :default) _
                  (render-hiccup fallback-hiccup)))
         one-line (str/replace html #"\r?\n" " ")]
     (str "event: datastar-patch-elements\ndata: elements " one-line "\n\n"))))

(defn- app-name
  [config]
  (let [n (some-> (:app-name config) str str/trim)]
    (if (str/blank? n) "Flourish" n)))

(defn expired-sse
  ([app-id reload-href]
   (expired-sse app-id reload-href "Flourish"))
  ([app-id reload-href store-name]
   (let [sname (let [n (some-> store-name str str/trim)]
                 (if (str/blank? n) "Flourish" n))]
     (sse-patch
       [:div {:id (esc app-id) :class "container"}
        [:div {:class "panel"}
         [:h2 "Session refreshed"]
         [:p (str "Your " (esc sname) " session has timed out. Reload to reconnect with the bakery.")]
         [:a {:class "btn btn-primary" :href (esc reload-href)} (str "Return to " (esc sname))]]]))))

;; ---------------------------------------------------------------------------
;; Pure Role & Identity Helpers (from config + vm-out model only)
;; ---------------------------------------------------------------------------

(defn- admin-authorized-config?
  [config wallet]
  (let [allow (:admin-wallets config)]
    (and (streams/valid-algo-address? wallet)
         (or (empty? allow) (contains? allow wallet)))))

(defn- admin-user-config?
  [config wallet auth]
  (let [allow-wallets (:admin-wallets config)
        allow-emails (:admin-emails config)
        email (some-> (:email auth) str str/trim str/lower-case)]
    (boolean
      (or (and (streams/valid-algo-address? wallet)
               (seq allow-wallets)
               (contains? allow-wallets wallet))
          (and (not (str/blank? email))
               (seq allow-emails)
               (contains? allow-emails email))))))

(defn- user-role-config
  [config wallet auth]
  (cond
    (admin-user-config? config wallet auth) :admin
    (or (streams/valid-algo-address? wallet) (and (map? auth) (some? (:provider auth)))) :customer
    :else :guest))

(defn- customer-keys
  [wallet auth]
  (let [email (some-> (:email auth) str str/trim str/lower-case)
        provider (some-> (:provider auth) str str/trim str/lower-case)
        uname (some-> (:name auth) str str/trim)
        auth-key (cond
                   (not (str/blank? email)) (str "email:" email)
                   (not (str/blank? provider)) (str "user:" provider ":" (if (str/blank? uname) "anon" uname))
                   :else nil)]
    (set (remove str/blank?
                 [(when (streams/valid-algo-address? wallet) (str/trim wallet))
                  auth-key]))))

(defn- orders-for-user
  [snap wallet auth]
  (let [ids (customer-keys wallet auth)]
    (if (empty? ids)
      []
      (vec (filter #(contains? ids (:wallet %)) (:orders snap))))))

;; ---------------------------------------------------------------------------
;; Shared Hiccup Components
;; ---------------------------------------------------------------------------

(defn- post-action-attrs
  "Datastar click handler attribute map posting a static JSON act/arg payload."
  ([base-path token act]
   (post-action-attrs base-path token act nil))
  ([base-path token act arg]
   {"data-on:click" (str "$act='" (esc act) "'"
                         (when (some? arg) (str "; $arg='" (esc arg) "'"))
                         "; @post('" base-path "/k/" (esc token) "')")}))

(defn- logo-img
  [cls alt]
  [:img (cond-> {:src "/images/dao-commerce.jpg"
                 :alt (esc alt)
                 :onerror "this.onerror=null;this.src='/images/dao-commerce-emblem.svg';"}
          (not (str/blank? cls)) (assoc :class cls))])

(defn- importmap-hiccup
  [{:keys [pera-sdk-url algosdk-url]}]
  [:script {:type "importmap"}
   (str "{\"imports\":{"
        "\"@perawallet/connect\":\"" (esc pera-sdk-url) "\","
        "\"algosdk\":\"" (esc algosdk-url) "\""
        "}}")])

(defn- login-modal-hiccup
  [store-name]
  [:div {:id "login-modal"
         :class "modal-backdrop"
         :style {:display "none"}
         :role "dialog"
         :aria-modal "true"
         :aria-labelledby "login-modal-title"
         :onclick "if(event.target===this){window.DaoCommerceAuth?.closeModal();}"}
   [:div {:class "modal-card"}
    [:div {:class "modal-header"}
     [:h2 {:id "login-modal-title"} (str "Sign in to " (esc store-name))]
     [:button {:type "button"
               :class "modal-close"
               :aria-label "Close login dialog"
               :onclick "window.DaoCommerceAuth?.closeModal()"}
      "&times;"]]
    [:p {:class "modal-sub"}
     "Choose how you would like to sign in. Inactive sessions automatically sign out after 15 minutes."]
    [:div {:id "login-modal-error" :class "notice error" :style {:display "none"}}]
    [:div {:id "login-providers" :class "login-stack"}
     [:button {:type "button" :class "btn btn-google" :onclick "window.DaoCommerceAuth?.loginGoogle()"}
      [:span {:class "provider-icon" :aria-hidden "true"} "G"]
      " Continue with Google"]
     [:button {:type "button" :class "btn btn-facebook" :onclick "window.DaoCommerceAuth?.loginFacebook()"}
      [:span {:class "provider-icon" :aria-hidden "true"} "f"]
      " Continue with Facebook"]
     [:div {:class "login-divider"} [:span "or Web3 wallet"]]
     [:button {:type "button" :class "btn btn-pera" :onclick "window.DaoCommerceAuth?.loginPera()"}
      [:span {:class "provider-icon" :aria-hidden "true"} "&#9670;"]
      " Pera Wallet Connect"]]]])

(defn- page-shell
  [{:keys [title app-name token base-path network merchant-wallet google-client-id facebook-app-id
           pera-sdk-url algosdk-url initial-hiccup]}]
  (let [sub-url (str base-path "/s/" token)
        sname (or app-name "Flourish")]
    (str "<!doctype html>"
         (render-hiccup
           [:html {:lang "en"}
            [:head
             [:meta {:charset "utf-8"}]
             [:meta {:name "viewport" :content "width=device-width, initial-scale=1"}]
             [:title (esc title)]
             [:link {:rel "preconnect" :href "https://fonts.googleapis.com"}]
             [:link {:rel "preconnect" :href "https://fonts.gstatic.com" :crossorigin "anonymous"}]
             [:link {:href "https://fonts.googleapis.com/css2?family=Cormorant+Garamond:ital,wght@0,600;0,700;1,600&family=Plus+Jakarta+Sans:wght@400;500;600;700&display=swap"
                     :rel "stylesheet"}]
             [:link {:rel "stylesheet" :href "/css/dao-commerce.css?v=3"}]
             (importmap-hiccup {:pera-sdk-url pera-sdk-url :algosdk-url algosdk-url})
             [:script {:type "module" :src "/js/datastar.js"}]
             [:script {:defer "defer" :src "/js/dao-commerce-client.js?v=3"}]]
            [:body {"data-init" (str "@get('" (esc sub-url) "', {retry: 'always'})")}
             [:div {:id "dao-commerce-config"
                    :data-network (esc network)
                    :data-merchant-wallet (esc merchant-wallet)
                    :data-google-client-id (esc (or google-client-id ""))
                    :data-facebook-app-id (esc (or facebook-app-id ""))
                    :data-idle-timeout-ms client-program/default-idle-timeout-ms
                    :data-base-path (esc base-path)}]
             initial-hiccup
             (login-modal-hiccup sname)]]))))

;; ---------------------------------------------------------------------------
;; Customer & Reactive Admin Storefront Projection (/)
;; ---------------------------------------------------------------------------

(defn- cart-summary
  [snap cart]
  (let [catalog (into {} (map (juxt :slug identity) (:available snap)))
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

(defn- user-identity-label
  [wallet auth]
  (let [provider (some-> (:provider auth) str str/lower-case)
        display-name (some-> (:name auth) str str/trim)
        email (some-> (:email auth) str str/trim)]
    (cond
      (and (not (str/blank? display-name)) (not (str/blank? provider)))
      (str (str/capitalize provider) " · " display-name)

      (and (not (str/blank? email)) (not (str/blank? provider)))
      (str (str/capitalize provider) " · " email)

      (streams/valid-algo-address? wallet)
      (str "Pera · " (streams/short-wallet wallet))

      (not (str/blank? provider))
      (str/capitalize provider)

      :else "Signed In")))

(defn- shop-header-hiccup
  [config token {:keys [page wallet auth]} cart-count]
  (let [sname (app-name config)
        role (user-role-config config wallet auth)
        logged-in? (not= :guest role)
        role-label (case role :admin "Admin" :customer "Customer" nil)]
    [[:div {:class "ribbon"}
      [:strong (str (esc sname) " Online Bakery")]
      " · Stone-milled heritage grains, baked fresh for misty "
      [:strong "Da Lat, VN"]
      " · Pay with "
      [:strong "Algorand Pera Wallet"]]
     [:header {:class "site-header"}
      [:div {:class "header-inner"}
       [:button (merge {:type "button" :class "brand"}
                       (post-action-attrs "" token "nav" "catalog"))
        (logo-img "brand-logo" (str sname " Baked by Generations"))
        [:div
         [:div {:class "brand-title"} (esc sname)]
         [:div {:class "brand-sub"} "Baked by Generations · Da Lat, VN"]]]
       (into [:nav {:class "nav-links" :aria-label "Store navigation"}
              [:button (merge {:type "button"
                               :class (str "nav-btn" (when (= page "catalog") " active"))}
                              (post-action-attrs "" token "nav" "catalog"))
               "Shop"]
              (into [:button (merge {:type "button"
                                     :class (str "nav-btn" (when (= page "cart") " active"))}
                                    (post-action-attrs "" token "nav" "cart"))
                     "Basket "]
                    (when (pos? cart-count)
                      [[:span {:class "cart-badge"} cart-count]]))]
             (cond
               (= role :customer)
               [[:button (merge {:type "button"
                                 :class (str "nav-btn" (when (or (= page "orders") (= page "order")) " active"))}
                                (post-action-attrs "" token "nav" "orders"))
                 "Order History"]]

               (= role :admin)
               [[:button (merge {:type "button"
                                 :class (str "nav-btn" (when (= page "admin-orders") " active"))}
                                (post-action-attrs "" token "nav" "admin-orders"))
                 "Manage Orders"]
                [:button (merge {:type "button"
                                 :class (str "nav-btn" (when (= page "admin-products") " active"))}
                                (post-action-attrs "" token "nav" "admin-products"))
                 "Manage Catalog"]
                [:button (merge {:type "button"
                                 :class (str "nav-btn" (when (= page "admin-add-product") " active"))}
                                (post-action-attrs "" token "nav" "admin-add-product"))
                 "+ Add Offering"]]

               :else []))
       (into [:div {:class "wallet-bar"}]
             (if logged-in?
               [[:span {:class (str "role-badge role-" (name role))} (esc role-label)]
                [:span {:class "wallet-pill" :title (esc (or wallet (:email auth) ""))}
                 (when-not (str/blank? (str (:photo auth)))
                   [:img {:class "avatar"
                          :src (esc (:photo auth))
                          :alt "Profile photo"
                          :referrerpolicy "no-referrer"
                          :onerror "this.style.display='none'"}])
                 (str "&#9679; " (esc (user-identity-label wallet auth)))]
                [:button {:type "button"
                          :class "btn btn-outline btn-sm"
                          :onclick "window.DaoCommerceAuth?.logout()"}
                 "Logout"]]
               [[:button {:type "button"
                          :class "btn btn-pine"
                          :onclick "window.DaoCommerceAuth?.openModal()"}
                 "Login"]]))]]]))

(defn- role-banner-hiccup
  [snap token role {:keys [wallet auth]}]
  (case role
    :admin
    (let [orders (:orders snap)
          prods (:products snap)
          pending-count (count (remove #(#{"delivered" "cancelled"} (:status %)) orders))]
      [:div {:class "role-banner role-banner-admin"}
       [:div
        [:strong "Admin Mode"]
        (str " · Signed in as " (esc (user-identity-label wallet auth))
             " · " (count orders) " orders (" pending-count " open) · "
             (count prods) " catalog offerings")]
       [:div {:style {:display "flex" :gap "0.45rem" :flex-wrap "wrap"}}
        [:button (merge {:type "button" :class "btn btn-outline btn-sm"}
                        (post-action-attrs "" token "nav" "admin-orders"))
         "Manage Orders"]
        [:button (merge {:type "button" :class "btn btn-outline btn-sm"}
                        (post-action-attrs "" token "nav" "admin-products"))
         "Manage Catalog"]
        [:button (merge {:type "button" :class "btn btn-primary btn-sm"}
                        (post-action-attrs "" token "nav" "admin-add-product"))
         "+ Add Offering"]]])

    :customer
    [:div {:class "role-banner role-banner-customer"}
     [:div
      [:strong (str "Welcome back, "
                    (esc (or (not-empty (str/trim (str (:name auth))))
                             (not-empty (str/trim (str (:email auth))))
                             (streams/short-wallet wallet)
                             "Customer")))]]]

    nil))

(defn- catalog-page-hiccup
  [config mat snap token {:keys [category search]}]
  (let [cats (:categories snap)
        tok (esc token)
        sname (app-name config)]
    [[:section {:class "hero"}
      [:div
       [:span {:class "hero-eyebrow"} "Online-Only Artisan Bakery &amp; Highland Pantry"]
       [:h1 "Wholesome grains, slow-fermented for misty Da Lat mornings."]
       [:p "Every loaf, heritage flour, and baking workshop is crafted in small batches and delivered straight to Da Lat. Sign in with Google, Facebook, or Pera Wallet for personalized ordering and instant Algorand checkout."]
       [:div {:class "hero-meta"}
        [:span "&#127806; Stone-Milled Heritage Grains"]
        [:span "&#127794; Fresh Da Lat Cold-Chain Delivery"]
        [:span "&#9889; Google, Facebook &amp; Pera Wallet"]]]
      [:div {:class "hero-logo-card"}
       (logo-img "" (str sname " — Baked by Generations"))]]
     [:div {:class "catalog-toolbar"}
      (into [:div {:class "category-pills"}
             [:button (merge {:type "button"
                              :class (str "pill" (when (str/blank? (str category)) " active"))}
                             (post-action-attrs "" token "category" ""))
              "All Offerings"]]
            (for [c cats]
              [:button (merge {:type "button"
                               :class (str "pill" (when (= c category) " active"))}
                              (post-action-attrs "" token "category" c))
               (esc c)]))
      [:div {:class "search-box"}
       [:input {:class "input"
                :type "search"
                :placeholder "Search breads, grains, services..."
                "data-bind:q" ""
                :value (esc (or search ""))
                "data-on:keydown" (str "evt.key==='Enter' && ($act='search', @post('/k/" tok "'))")}]
       [:button {:type "button"
                 :class "btn btn-pine btn-sm"
                 "data-on:click" (str "$act='search'; @post('/k/" tok "')")}
        "Search"]]]
     (catalog-view/catalog-grid-hiccup mat token category search)]))

(defn- item-page-hiccup
  [snap token {:keys [selected item-from]}]
  (let [back-page (if (= item-from "cart") "cart" "catalog")
        back-label (if (= back-page "cart") "&larr; Back to Basket" "&larr; Back to Shop")]
    (if-let [p (get-in snap [:by-slug selected])]
      (let [vnd (long (or (:price-vnd p) 0))]
        [:div {:class "panel"}
         [:button (merge {:type "button"
                          :class "btn btn-outline btn-sm"
                          :style {:margin-bottom "1rem"}}
                         (post-action-attrs "" token "nav" back-page))
          back-label]
         [:div {:class "checkout-grid"}
          [:div {:class "product-media" :style {:border-radius "16px"}}
           [:img {:src (esc (:image p))
                  :alt (esc (:name p))
                  :onerror (str "this.onerror=null;this.src='/images/" (esc (:slug p)) ".svg';")}]
           [:span {:class "kind-badge"} (esc (:kind p))]]
          (into [:div
                 [:div {:class "product-category"} (str (esc (:category p)) " &middot; " (esc (:unit p)))]
                 [:h2 {:style {:margin-top "0.3rem"}} (esc (:name p))]
                 [:p (esc (:description p))]]
                (remove nil?
                        [(when-not (str/blank? (:ingredients p))
                           [:p [:strong "Grains / Included:"] " " (esc (:ingredients p))])
                         [:p [:strong "Fulfillment:"] " " (esc (:fulfillment p))]
                         (into [:div {:style {:margin "1.25rem 0"}}
                                [:div {:class "price-algo" :style {:font-size "1.5rem"}}
                                 (esc (streams/format-algo (:price-microalgo p)))]]
                               (when (pos? vnd)
                                 [[:div {:class "price-vnd"}
                                   (str "Approx. " (esc (streams/format-price-vnd vnd)))]]))
                         [:div {:style {:display "flex" :gap "0.75rem" :flex-wrap "wrap"}}
                          [:button (merge {:type "button" :class "btn btn-primary"}
                                          (post-action-attrs "" token "add" (:slug p)))
                           "Add to Basket"]]]))]])
      [:div {:class "panel"}
       [:p "Item not found."]
       [:button (merge {:type "button" :class "btn btn-primary"}
                       (post-action-attrs "" token "nav" back-page))
        back-label]])))

(defn- cart-page-hiccup
  [config token {:keys [wallet auth]} summary]
  (let [{:keys [lines total-algo total-vnd]} summary
        logged-in? (not= :guest (user-role-config config wallet auth))]
    (into [:div {:class "panel" :style {:max-width "760px" :margin "0 auto"}}
           [:h2 "Your Basket"]]
          (if (empty? lines)
            [[:p "Your basket is currently empty. Explore our slow-fermented sourdoughs, heritage grains, and Da Lat subscriptions."]
             [:button (merge {:type "button" :class "btn btn-primary"}
                             (post-action-attrs "" token "nav" "catalog"))
              "Browse Offerings"]]
            (conj
              (vec (for [item lines]
                     [:div {:class "cart-row"}
                      [:div
                       [:button (merge {:type "button" :class "cart-item-link"}
                                       (post-action-attrs "" token "item" (:slug item)))
                        (esc (:name item))]
                       [:div {:class "price-vnd"}
                        (str (esc (:unit item)) " &middot; "
                             (esc (streams/format-algo (:price-microalgo item))) " each")]]
                      [:div {:class "qty-controls"}
                       [:button (merge {:type "button" :class "btn btn-outline btn-sm"}
                                       (post-action-attrs "" token "dec" (:slug item)))
                        "-"]
                       [:span (:qty item)]
                       [:button (merge {:type "button" :class "btn btn-outline btn-sm"}
                                       (post-action-attrs "" token "add" (:slug item)))
                        "+"]
                       [:button (merge {:type "button" :class "btn btn-danger btn-sm"}
                                       (post-action-attrs "" token "remove" (:slug item)))
                        "Remove"]]]))
              [:div {:style {:display "flex" :justify-content "space-between" :align-items "center" :padding-top "1rem"}}
               [:strong "Total"]
               (into [:div {:style {:text-align "right"}}
                      [:div {:class "price-algo" :style {:font-size "1.3rem"}}
                       (esc (streams/format-algo total-algo))]]
                     (when (pos? total-vnd)
                       [[:div {:class "price-vnd"}
                         (str "~" (esc (streams/format-price-vnd total-vnd)))]]))]
              [:div {:style {:margin-top "1.25rem" :display "flex" :justify-content "flex-end"}}
               (if logged-in?
                 [:button (merge {:type "button" :class "btn btn-primary"}
                                 (post-action-attrs "" token "buy"))
                  "Buy"]
                 [:button {:type "button"
                           :class "btn btn-primary"
                           :onclick "window.DaoCommerceAuth?.openModal()"}
                  "Buy"])])))))

(defn- orders-page-hiccup
  [config snap token {:keys [wallet auth]}]
  (let [logged-in? (not= :guest (user-role-config config wallet auth))
        identity-label (user-identity-label wallet auth)]
    (into [:div {:class "panel"}
           [:h2 "Order History"]]
          (if-not logged-in?
            [[:p "Sign in to view your order history."]
             [:button {:type "button"
                       :class "btn btn-pine"
                       :onclick "window.DaoCommerceAuth?.openModal()"}
              "Login"]]
            (let [orders (orders-for-user snap wallet auth)]
              (if (empty? orders)
                [[:p "No orders yet for " [:strong (esc identity-label)] "."]
                 [:button (merge {:type "button" :class "btn btn-primary"}
                                 (post-action-attrs "" token "nav" "catalog"))
                  "Start Shopping"]]
                [[:p {:style {:color "var(--ink-soft)" :font-size "0.88rem"}}
                  "Signed in as " [:strong (esc identity-label)]]
                 [:div {:class "table-wrap"}
                  [:table
                   [:thead
                    [:tr
                     [:th "Order"] [:th "Delivery"] [:th "Total"] [:th "Status"]]]
                   (into [:tbody]
                         (for [o orders]
                           [:tr
                            [:td
                             [:button (merge {:type "button" :class "cart-item-link"}
                                             (post-action-attrs "" token "order" (:id o)))
                              [:strong (esc (:id o))]]]
                            (into [:td (esc (:delivery-area o))]
                                  (when-not (str/blank? (:delivery-address o))
                                    [[:br] [:span {:class "price-vnd"} (esc (:delivery-address o))]]))
                            [:td [:strong (esc (streams/format-algo (:total-microalgo o)))]]
                            [:td [:span {:class (str "status-chip " (esc (:status o)))} (esc (:status o))]]]))]]]))))))

(defn- order-detail-page-hiccup
  [config snap token {:keys [wallet auth selected]}]
  (let [logged-in? (not= :guest (user-role-config config wallet auth))
        order (when logged-in?
                (some #(when (= (:id %) selected) %) (orders-for-user snap wallet auth)))]
    [:div {:class "panel"}
     [:button (merge {:type "button"
                      :class "btn btn-outline btn-sm"
                      :style {:margin-bottom "1rem"}}
                     (post-action-attrs "" token "nav" "orders"))
      "&larr; Back to Order History"]
     (if-not order
       [:p "Order not found."]
       (let [vnd (long (or (:total-vnd order) 0))]
         (into [:div
                [:div {:style {:display "flex" :justify-content "space-between" :align-items "center"
                               :flex-wrap "wrap" :gap "0.75rem" :margin-bottom "1rem"}}
                 [:h2 {:style {:margin "0"}} (str "Order " (esc (:id order)))]
                 [:span {:class (str "status-chip " (esc (:status order)))} (esc (:status order))]]
                [:p {:style {:color "var(--ink-soft)" :font-size "0.9rem" :margin-top "0"}}
                 [:strong "Delivery:"] " " (esc (:delivery-area order))
                 (when-not (str/blank? (:delivery-address order))
                   (str " · " (esc (:delivery-address order))))]
                [:div {:class "table-wrap"}
                 [:table
                  [:thead
                   [:tr
                    [:th "Item"] [:th "Unit"] [:th "Qty"] [:th "Unit Price"] [:th "Subtotal"]]]
                  (into [:tbody]
                        (for [item (:items order)]
                          (let [qty (long (or (:qty item) 0))
                                unit-price (long (or (:price-microalgo item) 0))
                                line-total (* qty unit-price)]
                            [:tr
                             [:td [:strong (esc (:name item))]]
                             [:td (esc (:unit item))]
                             [:td qty]
                             [:td (esc (streams/format-algo unit-price))]
                             [:td [:strong (esc (streams/format-algo line-total))]]])))]]]
               [(into [:div {:style {:display "flex" :justify-content "flex-end" :align-items "baseline"
                                     :gap "0.75rem" :margin-top "1rem"}}
                       [:strong "Total"]
                       [:span {:class "price-algo" :style {:font-size "1.25rem"}}
                        (esc (streams/format-algo (:total-microalgo order)))]]
                      (when (pos? vnd)
                        [[:span {:class "price-vnd"} (str "~" (esc (streams/format-price-vnd vnd)))]]))])))]))

;; ---------------------------------------------------------------------------
;; Shared Admin Views (from stream-folded snapshot only)
;; ---------------------------------------------------------------------------

(defn- admin-orders-panel-hiccup
  [snap base-path token status-filter update-act]
  (let [all-orders (:orders snap)
        orders (if (str/blank? (str status-filter))
                 all-orders
                 (vec (filter #(= status-filter (:status %)) all-orders)))]
    (into [:div {:class "panel"}
           (into [:div {:style {:display "flex" :justify-content "space-between" :align-items "center"
                                :flex-wrap "wrap" :gap "0.75rem" :margin-bottom "1rem"}}
                  [:h2 {:style {:margin "0"}} "Customer Orders"]]
                 (when (= base-path "/admin")
                   [(into [:div {:class "category-pills"}
                           [:button (merge {:type "button"
                                            :class (str "pill" (when (str/blank? (str status-filter)) " active"))}
                                           (post-action-attrs "/admin" token "filter-status" ""))
                            (str "All (" (count all-orders) ")")]]
                          (for [s streams/valid-order-statuses]
                            [:button (merge {:type "button"
                                             :class (str "pill" (when (= s status-filter) " active"))}
                                            (post-action-attrs "/admin" token "filter-status" s))
                             (esc s)]))]))]
          (if (empty? orders)
            [[:p "No orders yet."]]
            [[:div {:class "table-wrap"}
              [:table
               [:thead
                [:tr
                 [:th "Order"] [:th "Customer Wallet"] [:th "Recipient &amp; Da Lat Delivery"]
                 [:th "Items"] [:th "Total"] [:th "Status &amp; Actions"]]]
               (into [:tbody]
                     (for [o orders]
                       [:tr
                        [:td [:strong (esc (:id o))] [:br]
                         [:span {:class "mono price-vnd"} (str "TX: " (esc (streams/short-wallet (:tx-id o))))]]
                        [:td {:class "mono"} (esc (streams/short-wallet (:wallet o)))]
                        (into [:td [:strong (esc (:recipient o))] (str " (" (esc (:phone o)) ")") [:br]
                               (esc (:delivery-area o))]
                              (remove nil?
                                      [(when-not (str/blank? (:delivery-address o))
                                         [:span [:br] [:span {:class "price-vnd"} (esc (:delivery-address o))]])
                                       (when-not (str/blank? (:notes o))
                                         [:span [:br] [:em (str "Note: " (esc (:notes o)))]])]))
                        [:td (esc (str/join ", " (map #(str (:qty %) "x " (:name %)) (:items o))))]
                        [:td [:strong (esc (streams/format-algo (:total-microalgo o)))]]
                        [:td
                         [:span {:class (str "status-chip " (esc (:status o)))} (esc (:status o))]
                         (into [:div {:style {:display "flex" :gap "0.3rem" :flex-wrap "wrap" :margin-top "0.5rem"}}]
                               (for [nxt ["baking" "in-transit" "delivered"]
                                     :when (not= nxt (:status o))]
                                 [:button {:type "button"
                                           :class "btn btn-outline btn-sm"
                                           "data-on:click" (str "$act='" (esc update-act)
                                                                "'; $arg='" (esc (:id o))
                                                                "'; $status='" nxt
                                                                "'; @post('" base-path "/k/" (esc token) "')")}
                                  (esc nxt)]))]]))]]]))))

(defn- admin-products-panel-hiccup
  [snap base-path token add-tab-act add-tab-arg stock-act toggle-act]
  (let [prods (:products snap)]
    [:div {:class "panel"}
     [:div {:style {:display "flex" :justify-content "space-between" :align-items "center"
                    :flex-wrap "wrap" :gap "0.75rem" :margin-bottom "1rem"}}
      [:h2 {:style {:margin "0"}} (str "Catalog Products &amp; Services (" (count prods) ")")]
      [:button (merge {:type "button" :class "btn btn-primary btn-sm"}
                      (post-action-attrs base-path token add-tab-act add-tab-arg))
       "+ Add New Offering"]]
     [:div {:class "table-wrap"}
      [:table
       [:thead
        [:tr
         [:th "Offering"] [:th "Type"] [:th "Category"]
         [:th "Price"] [:th "Live Stock"] [:th "Storefront"]]]
       (into [:tbody]
             (for [p prods]
               (let [vnd (long (or (:price-vnd p) 0))]
                 [:tr
                  [:td [:strong (esc (:name p))] [:br]
                   [:span {:class "price-vnd"} (str (esc (:unit p)) " &middot; /" (esc (:slug p)))]]
                  [:td [:span {:class "status-chip"} (esc (:kind p))]]
                  [:td (esc (:category p))]
                  (into [:td [:strong (esc (streams/format-algo (:price-microalgo p)))]]
                        (when (pos? vnd)
                          [[:br] [:span {:class "price-vnd"} (esc (streams/format-price-vnd vnd))]]))
                  [:td [:strong (long (or (:stock p) 0))] " left "
                   [:button (merge {:type "button"
                                    :class "btn btn-outline btn-sm"
                                    :style {:margin-left "0.35rem"}}
                                   (post-action-attrs base-path token stock-act (:slug p)))
                    "+5 Batch"]]
                  [:td
                   [:button (merge {:type "button"
                                    :class (str "btn btn-sm " (if (:available? p) "btn-pine" "btn-outline"))}
                                   (post-action-attrs base-path token toggle-act (:slug p)))
                    (if (:available? p) "Visible" "Hidden")]]])))]]]))

(defn- admin-add-product-panel-hiccup
  [config base-path token publish-act cancel-act cancel-arg]
  [:div {:class "panel"}
   [:h2 "Add Product or Service"]
   [:p {:style {:color "var(--ink-soft)" :margin-top "-0.4rem" :margin-bottom "1.25rem"}}
    "New items transact directly into " [:strong "dao.space"] " + " [:strong "dao.jing"]
    (str " and appear immediately on the " (esc (app-name config)) " storefront.")]
   [:div {:class "form-grid"}
    [:div {:class "form-field"}
     [:label {:for "p-name"} "Name *"]
     [:input {:id "p-name" :class "input" :type "text" "data-bind:pName" "" :placeholder "Da Lat Artichoke &amp; Rosemary Focaccia"}]]
    [:div {:class "form-field"}
     [:label {:for "p-kind"} "Offering Kind"]
     [:select {:id "p-kind" :class "select" "data-bind:pKind" ""}
      [:option {:value "bread"} "Bread"]
      [:option {:value "pastry"} "Pastry"]
      [:option {:value "grain"} "Wholesome Grain / Flour"]
      [:option {:value "pantry"} "Pantry / Coffee / Honey"]
      [:option {:value "service"} "Service / Workshop / Subscription"]
      [:option {:value "merch"} "Merchandise / Gift Box"]]]
    [:div {:class "form-field"}
     [:label {:for "p-category"} "Category"]
     [:input {:id "p-category" :class "input" :type "text" "data-bind:pCategory" "" :placeholder "Artisan Breads"}]]
    [:div {:class "form-field"}
     [:label {:for "p-unit"} "Unit / Portion"]
     [:input {:id "p-unit" :class "input" :type "text" "data-bind:pUnit" "" :placeholder "700g loaf or 1 session"}]]
    [:div {:class "form-field"}
     [:label {:for "p-algo"} "Price (ALGO) *"]
     [:input {:id "p-algo" :class "input" :type "number" :step "0.1" :min "0.1" "data-bind:pAlgo" "" :placeholder "12.5"}]]
    [:div {:class "form-field"}
     [:label {:for "p-vnd"} "Reference Price (VND)"]
     [:input {:id "p-vnd" :class "input" :type "number" :step "1000" :min "0" "data-bind:pVnd" "" :placeholder "165000"}]]
    [:div {:class "form-field"}
     [:label {:for "p-stock"} "Initial Bake Batch Stock"]
     [:input {:id "p-stock" :class "input" :type "number" :step "1" :min "0" "data-bind:pStock" "" :placeholder "10"}]]
    [:div {:class "form-field"}
     [:label {:for "p-fulfillment"} "Fulfillment Method"]
     [:input {:id "p-fulfillment" :class "input" :type "text" "data-bind:pFulfillment" "" :placeholder "Da Lat Bake -> Local Cold-Chain"}]]
    [:div {:class "form-field full"}
     [:label {:for "p-image"} "Image Path"]
     [:input {:id "p-image" :class "input" :type "text" "data-bind:pImage" "" :placeholder "/images/dao-commerce.jpg"}]]
    [:div {:class "form-field full"}
     [:label {:for "p-ingredients"} "Ingredients / Deliverables"]
     [:input {:id "p-ingredients" :class "input" :type "text" "data-bind:pIngredients" "" :placeholder "Organic wheat, Da Lat rosemary, olive oil, sea salt"}]]
    [:div {:class "form-field full"}
     [:label {:for "p-desc"} "Description"]
     [:textarea {:id "p-desc" :class "textarea" :rows "3" "data-bind:pDesc" "" :placeholder "Describe the flavor, grain provenance, or service details..."}]]]
   [:div {:style {:margin-top "1.25rem" :display "flex" :gap "0.75rem"}}
    [:button {:type "button"
              :class "btn btn-primary"
              "data-on:click" (str "$act='" (esc publish-act) "'; @post('" base-path "/k/" (esc token) "')")}
     "Publish to Storefront"]
    [:button (merge {:type "button" :class "btn btn-outline"}
                    (post-action-attrs base-path token cancel-act cancel-arg))
     "Cancel"]]])

(defn- catalog-view-context
  "Strictly pre-filtered storefront-safe context for the `catalog` `.chp` view."
  [config snap category search]
  (let [available (:available snap)
        q-low (str/lower-case (str/trim (str search)))
        shown (->> available
                   (filter (fn [p]
                             (and (or (str/blank? (str category)) (= category (:category p)))
                                  (or (str/blank? q-low)
                                      (str/includes? (str/lower-case (str (:name p))) q-low)
                                      (str/includes? (str/lower-case (str (:description p))) q-low)
                                      (str/includes? (str/lower-case (str (:ingredients p))) q-low)
                                      (str/includes? (str/lower-case (str (:kind p))) q-low)))))
                   (mapv #(select-keys % [:slug :name :kind :category :unit :description
                                          :fulfillment :image :price-microalgo :price-vnd :stock])))]
    {:app-name (app-name config)
     :categories (vec (:categories snap))
     :category (str (or category ""))
     :search (str (or search ""))
     :products shown}))

(defn- item-detail-view-context
  "Strictly pre-filtered storefront-safe context for the `item-detail` `.chp` view."
  [snap selected item-from]
  (let [p (get-in snap [:by-slug selected])]
    {:from-cart? (= item-from "cart")
     :product (when p
                (select-keys p [:slug :name :kind :category :unit :description
                                :ingredients :fulfillment :image :price-microalgo :price-vnd :stock]))}))

(defn- cart-view-context
  "Strictly pre-filtered storefront-safe context for the `cart` `.chp` view."
  [config wallet auth summary]
  {:logged-in? (not= :guest (user-role-config config wallet auth))
   :lines (mapv #(select-keys % [:slug :name :unit :qty :price-microalgo])
                (or (:lines summary) []))
   :total-algo (long (or (:total-algo summary) 0))
   :total-vnd (long (or (:total-vnd summary) 0))})

(defn- orders-view-context
  "Strictly pre-filtered customer-safe context for the `orders` `.chp` view."
  [config snap wallet auth]
  (let [logged-in? (not= :guest (user-role-config config wallet auth))
        orders (if logged-in?
                 (mapv #(select-keys % [:id :delivery-area :delivery-address :total-microalgo :status])
                       (orders-for-user snap wallet auth))
                 [])]
    {:logged-in? logged-in?
     :identity-label (user-identity-label wallet auth)
     :orders orders}))

(defn- order-detail-view-context
  "Strictly pre-filtered customer-safe context for the `order-detail` `.chp` view.
   Enforces consumption-time object authorization via `orders-for-user`."
  [config snap wallet auth selected]
  (let [logged-in? (not= :guest (user-role-config config wallet auth))
        order (when logged-in?
                (some (fn [o]
                        (when (= (:id o) selected)
                          (-> (select-keys o [:id :status :delivery-area :delivery-address
                                              :total-microalgo :total-vnd :items])
                              (update :items (fn [items]
                                               (mapv #(select-keys % [:name :unit :qty :price-microalgo])
                                                     (or items [])))))))
                      (orders-for-user snap wallet auth)))]
    {:logged-in? logged-in?
     :order order}))

(def ^:private standalone-admin-render-opts
  {:base-path "/admin"
   :route-act "tab"
   :route-overrides {:admin-add-product "add-product"
                     :admin-products "products"}
   :action-overrides {:update-status "update-order-status"
                      :add-stock "add-stock"
                      :toggle-product "toggle-product"
                      :publish-product "add-product"}})

(defn- admin-orders-view-context
  "Strictly pre-filtered admin-safe context for the `admin-orders` `.chp` view."
  [snap status-filter show-filters?]
  (let [all-orders (:orders snap)
        filtered (if (str/blank? (str status-filter))
                   all-orders
                   (vec (filter #(= status-filter (:status %)) all-orders)))]
    {:show-filters? (boolean show-filters?)
     :all-count (count all-orders)
     :status-filter (str (or status-filter ""))
     :statuses (vec streams/valid-order-statuses)
     :orders (mapv (fn [o]
                     {:id (:id o)
                      :short-tx-id (streams/short-wallet (:tx-id o))
                      :short-wallet (streams/short-wallet (:wallet o))
                      :recipient (str (or (:recipient o) ""))
                      :phone (str (or (:phone o) ""))
                      :delivery-area (str (or (:delivery-area o) ""))
                      :delivery-address (str (or (:delivery-address o) ""))
                      :notes (str (or (:notes o) ""))
                      :items-summary (str/join ", " (map #(str (:qty %) "x " (:name %)) (:items o)))
                      :total-microalgo (long (or (:total-microalgo o) 0))
                      :status (str (or (:status o) ""))
                      :next-statuses (vec (remove #(= % (:status o)) ["baking" "in-transit" "delivered"]))})
                   filtered)}))

(defn- admin-products-view-context
  "Strictly pre-filtered admin-safe context for the `admin-products` `.chp` view."
  [snap]
  {:products (mapv #(select-keys % [:slug :name :unit :kind :category
                                    :price-microalgo :price-vnd :stock :available?])
                   (:products snap))})

(defn- render-catalog-page
  [config prepared-env chp-enabled? mat snap token model]
  (if chp-enabled?
    (let [ctx (catalog-view-context config snap (:category model) (:search model))
          res (chp/render-view prepared-env snap "catalog" token ctx)]
      {:page-content [(:hiccup res)] :diagnostics (:diagnostics res)})
    {:page-content (catalog-page-hiccup config mat snap token model) :diagnostics []}))

(defn shop-body-hiccup-detailed
  "Pure Hiccup projection of the storefront from the stream materializer + vm-out model.
   Uses the immutable `prepared-render-env` snapshot captured on the owner turn.
   Returns `{:hiccup <hiccup> :diagnostics [<diag> ...]}` (zero I/O, zero side effects)."
  [st token model]
  (let [mat (:catalog-view st)
        snap (catalog-view/snapshot mat)
        config (:config st)
        sname (app-name config)
        prepared-env (when (:prepared-render-env st) @(:prepared-render-env st))
        chp-enabled? (true? (:chp-enabled? config))
        summary (cart-summary snap (:cart model))
        role (user-role-config config (:wallet model) (:auth model))
        page (or (:page model) "catalog")
        banner (role-banner-hiccup snap token role model)
        flash (when-not (str/blank? (str (:flash-msg model)))
                [:div {:class (str "notice " (esc (or (:flash-kind model) "")))}
                 (esc (:flash-msg model))])
        {:keys [page-content diagnostics]}
        (case page
          "item" (if chp-enabled?
                   (let [ctx (item-detail-view-context snap (:selected model) (:item-from model))
                         res (chp/render-view prepared-env snap "item-detail" token ctx)]
                     {:page-content [(:hiccup res)] :diagnostics (:diagnostics res)})
                   {:page-content [(item-page-hiccup snap token model)] :diagnostics []})
          "cart" (if chp-enabled?
                   (let [ctx (cart-view-context config (:wallet model) (:auth model) summary)
                         res (chp/render-view prepared-env snap "cart" token ctx)]
                     {:page-content [(:hiccup res)] :diagnostics (:diagnostics res)})
                   {:page-content [(cart-page-hiccup config token model summary)] :diagnostics []})
          "orders" (if (not= role :guest)
                     (if chp-enabled?
                       (let [ctx (orders-view-context config snap (:wallet model) (:auth model))
                             res (chp/render-view prepared-env snap "orders" token ctx)]
                         {:page-content [(:hiccup res)] :diagnostics (:diagnostics res)})
                       {:page-content [(orders-page-hiccup config snap token model)] :diagnostics []})
                     (render-catalog-page config prepared-env chp-enabled? mat snap token model))
          "order" (if (not= role :guest)
                    (if chp-enabled?
                      (let [ctx (order-detail-view-context config snap (:wallet model) (:auth model) (:selected model))
                            res (chp/render-view prepared-env snap "order-detail" token ctx)]
                        {:page-content [(:hiccup res)] :diagnostics (:diagnostics res)})
                      {:page-content [(order-detail-page-hiccup config snap token model)] :diagnostics []})
                    (render-catalog-page config prepared-env chp-enabled? mat snap token model))
          "admin-orders" (if (= role :admin)
                           (if chp-enabled?
                             (let [ctx (admin-orders-view-context snap "" false)
                                   res (chp/render-view prepared-env snap "admin-orders" token ctx)]
                               {:page-content [(:hiccup res)] :diagnostics (:diagnostics res)})
                             {:page-content [(admin-orders-panel-hiccup snap "" token "" "admin-update-order-status")] :diagnostics []})
                           (render-catalog-page config prepared-env chp-enabled? mat snap token model))
          "admin-products" (if (= role :admin)
                             (if chp-enabled?
                               (let [ctx (admin-products-view-context snap)
                                     res (chp/render-view prepared-env snap "admin-products" token ctx)]
                                 {:page-content [(:hiccup res)] :diagnostics (:diagnostics res)})
                               {:page-content [(admin-products-panel-hiccup snap "" token "nav" "admin-add-product" "admin-add-stock" "admin-toggle-product")] :diagnostics []})
                             (render-catalog-page config prepared-env chp-enabled? mat snap token model))
          "admin-add-product" (if (= role :admin)
                                (if chp-enabled?
                                  (let [res (chp/render-view prepared-env snap "admin-add-product" token {:app-name sname})]
                                    {:page-content [(:hiccup res)] :diagnostics (:diagnostics res)})
                                  {:page-content [(admin-add-product-panel-hiccup config "" token "admin-add-product" "nav" "admin-products")] :diagnostics []})
                                (render-catalog-page config prepared-env chp-enabled? mat snap token model))
          (render-catalog-page config prepared-env chp-enabled? mat snap token model))]
    {:hiccup
     (into [:div {:id "dao-commerce-app"
                  :data-token (esc token)
                  :data-role (name role)
                  :data-wallet-challenge (esc (str "dao.commerce:wallet-login:" token))
                  :data-verified-wallet (esc (or (:wallet model) ""))
                  :data-signals "{act:'',arg:'',q:'',status:'',pName:'',pKind:'bread',pCategory:'Artisan Breads',pAlgo:'',pVnd:'',pUnit:'750g loaf',pStock:'10',pDesc:'',pIngredients:'',pImage:'/images/dao-commerce.jpg',pFulfillment:'Da Lat Bake -> Local Cold-Chain'}"}]
           (concat
             (shop-header-hiccup config token model (:count summary))
             [(into [:main {:class "container"}]
                    (concat
                      (remove nil? [banner
                                    [:div {:id "pera-status" :class "notice" :style {:display "none"}}]
                                    flash])
                      page-content))
              [:footer {:class "site-footer"}
               [:div {:class "footer-inner"}
                [:div [:strong (str (esc sname) " — Baked by Generations")] " &middot; Online Bakery delivering to Da Lat, Lam Dong, VN"]
                [:div "Powered by " [:a {:href "https://datom.world" :target "_blank" :rel "noopener noreferrer"} [:strong "Datom.world"]]]]]]))
     :diagnostics diagnostics}))

(defn shop-body-hiccup
  "Pure Hiccup projection of the storefront from the stream materializer + vm-out model."
  [st token model]
  (:hiccup (shop-body-hiccup-detailed st token model)))

(defn shop-begin
  [st token]
  (let [config (:config st)
        sname (app-name config)
        {:keys [network merchant-wallet google-client-id facebook-app-id
                pera-sdk-url algosdk-url]} config]
    (page-shell
      {:title (str sname " — Baked by Generations | Da Lat Online Bakery")
       :app-name sname
       :token token
       :base-path ""
       :network network
       :merchant-wallet merchant-wallet
       :google-client-id google-client-id
       :facebook-app-id facebook-app-id
       :pera-sdk-url (or pera-sdk-url "https://cdn.jsdelivr.net/npm/@perawallet/connect@1.4.2/+esm")
       :algosdk-url (or algosdk-url "https://cdn.jsdelivr.net/npm/algosdk@2.9.0/+esm")
       :initial-hiccup (shop-body-hiccup st token {:page "catalog" :cart {}})})))

(defn shop-project-detailed
  "Project the storefront into a bounded Datastar SSE frame and return
   `{:sse <string> :diagnostics [<diag> ...]}` without side effects."
  [st token model]
  (let [{:keys [hiccup diagnostics]} (shop-body-hiccup-detailed st token model)
        max-b (get-in st [:render-env :bounds :max-output-bytes] (:max-output-bytes chp/default-bounds))
        fallback [:div {:id "dao-commerce-app" :data-token (esc token)}
                  [:main {:class "container"} (chp/view-error-hiccup (or (:page model) "view"))]]
        encoded (chp/render-sse-patch-bounded hiccup max-b fallback token)]
    {:sse (:sse encoded)
     :diagnostics (into (vec diagnostics) (:diagnostics encoded))}))

(defn shop-project
  "Pure SSE string projector for `dao.star.driver` (zero side effects; safe for
   replay and subscription re-projection). Owner/driver adapters that want
   render/budget diagnostics should call `shop-project-detailed`."
  [st token model]
  (:sse (shop-project-detailed st token model)))

;; ---------------------------------------------------------------------------
;; Merchant Backend Projection (/admin)
;; ---------------------------------------------------------------------------

(defn- admin-header-hiccup
  [config token {:keys [tab wallet]}]
  (let [sname (app-name config)]
    [[:div {:class "ribbon"}
      [:strong (str (esc sname) " Merchant Backend")]
      " · Orders &amp; Catalog Management · Pera Wallet Authentication"]
     [:header {:class "site-header"}
      [:div {:class "header-inner"}
       [:div {:class "brand"}
        (logo-img "brand-logo" (str sname " Merchant"))
        [:div
         [:div {:class "brand-title"} (str (esc sname) " Studio")]
         [:div {:class "brand-sub"} "Merchant Backend &amp; Catalog"]]]
       [:nav {:class "nav-links"}
        [:button (merge {:type "button" :class (str "nav-btn" (when (= tab "orders") " active"))}
                        (post-action-attrs "/admin" token "tab" "orders"))
         "Orders"]
        [:button (merge {:type "button" :class (str "nav-btn" (when (= tab "products") " active"))}
                        (post-action-attrs "/admin" token "tab" "products"))
         "Products &amp; Services"]
        [:button (merge {:type "button" :class (str "nav-btn" (when (= tab "add-product") " active"))}
                        (post-action-attrs "/admin" token "tab" "add-product"))
         "+ Add Offering"]
        [:a {:class "nav-btn" :href "/"} "&larr; Storefront"]]
       (into [:div {:class "wallet-bar"}]
             (if (streams/valid-algo-address? wallet)
               [[:span {:class "wallet-pill" :title (esc wallet)}
                 (str "&#9679; " (esc (streams/short-wallet wallet)))]
                [:button {:type "button"
                          :class "btn btn-outline btn-sm"
                          :onclick "window.DaoCommerceAuth?.logout()"}
                 "Logout"]]
               [[:button {:type "button"
                          :class "btn btn-pine"
                          :onclick "window.DaoCommerceAuth?.openModal()"}
                 "Login"]]))]]]))

(defn admin-body-hiccup
  "Pure Hiccup projection of the merchant backend from the stream materializer + vm-out model."
  [st token model]
  (let [snap (catalog-view/snapshot (:catalog-view st))
        config (:config st)
        sname (app-name config)
        prepared-env (when (:prepared-render-env st) @(:prepared-render-env st))
        chp-enabled? (true? (:chp-enabled? config))
        wallet (:wallet model)
        authed? (admin-authorized-config? config wallet)
        tab (or (:tab model) "orders")
        orders (:orders snap)
        prods (:products snap)
        total-rev (reduce + 0 (map :total-microalgo orders))
        pending-count (count (remove #(#{"delivered" "cancelled"} (:status %)) orders))
        flash (when-not (str/blank? (str (:flash-msg model)))
                [:div {:class (str "notice " (esc (or (:flash-kind model) "")))}
                 (esc (:flash-msg model))])
        main-children
        (if-not authed?
          [[:div {:class "panel" :style {:max-width "560px" :margin "2rem auto" :text-align "center"}}
            [:h2 "Merchant Sign-In"]
            (if (streams/valid-algo-address? wallet)
              [:p {:class "notice error"}
               "Wallet " [:span {:class "mono"} (esc (streams/short-wallet wallet))]
               " is not in DAO_COMMERCE_ADMIN_WALLETS."]
              [:p "Sign in with your authorized " [:strong "Algorand Pera Wallet"]
               (str " to view customer orders and publish products or services to the " (esc sname) " storefront.")])
            [:button {:type "button"
                      :class "btn btn-pine"
                      :onclick "window.DaoCommerceAuth?.openModal()"}
             "Login"]]]
          (remove nil?
                  [(when (empty? (:admin-wallets config))
                     [:div {:class "notice"}
                      "Dev mode: " [:code "DAO_COMMERCE_ADMIN_WALLETS"]
                      " is unset, so any connected Pera Wallet can preview the merchant backend."])
                   [:div {:class "stats-row"}
                    [:div {:class "stat-card"}
                     [:div {:class "stat-label"} "Total Orders"]
                     [:div {:class "stat-value"} (count orders)]]
                    [:div {:class "stat-card"}
                     [:div {:class "stat-label"} "Open Fulfillment"]
                     [:div {:class "stat-value"} pending-count]]
                    [:div {:class "stat-card"}
                     [:div {:class "stat-label"} "Catalog Offerings"]
                     [:div {:class "stat-value"} (count prods)]]
                    [:div {:class "stat-card"}
                     [:div {:class "stat-label"} "Algorand Volume"]
                     [:div {:class "stat-value"} (esc (streams/format-algo total-rev))]]]
                   (case tab
                     "products"
                     (if chp-enabled?
                       (:hiccup (chp/render-view prepared-env snap "admin-products" token
                                                 (admin-products-view-context snap)
                                                 standalone-admin-render-opts))
                       (admin-products-panel-hiccup snap "/admin" token "tab" "add-product" "add-stock" "toggle-product"))
                     "add-product"
                     (if chp-enabled?
                       (:hiccup (chp/render-view prepared-env snap "admin-add-product" token {:app-name sname}
                                                 standalone-admin-render-opts))
                       (admin-add-product-panel-hiccup config "/admin" token "add-product" "tab" "products"))
                     (if chp-enabled?
                       (:hiccup (chp/render-view prepared-env snap "admin-orders" token
                                                 (admin-orders-view-context snap (:status-filter model) true)
                                                 standalone-admin-render-opts))
                       (admin-orders-panel-hiccup snap "/admin" token (:status-filter model) "update-order-status")))]))]
    (into [:div {:id "dao-commerce-admin"
                 :data-token (esc token)
                 :data-wallet-challenge (esc (str "dao.commerce:wallet-login:" token))
                 :data-verified-wallet (esc (or (:wallet model) ""))
                 :data-signals "{act:'',arg:'',status:'',pName:'',pKind:'bread',pCategory:'Artisan Breads',pAlgo:'',pVnd:'',pUnit:'750g loaf',pStock:'10',pDesc:'',pIngredients:'',pImage:'/images/dao-commerce.jpg',pFulfillment:'Da Lat Bake -> Local Cold-Chain'}"}]
          (concat
            (admin-header-hiccup config token model)
            [(into [:main {:class "container"}]
                   (concat
                     (remove nil? [[:div {:id "pera-status" :class "notice" :style {:display "none"}}]
                                   flash])
                     main-children))]))))

(defn admin-begin
  [st token]
  (let [config (:config st)
        sname (app-name config)
        {:keys [network merchant-wallet google-client-id facebook-app-id
                pera-sdk-url algosdk-url]} config]
    (page-shell
      {:title (str sname " Studio — Merchant Backend")
       :app-name sname
       :token token
       :base-path "/admin"
       :network network
       :merchant-wallet merchant-wallet
       :google-client-id google-client-id
       :facebook-app-id facebook-app-id
       :pera-sdk-url (or pera-sdk-url "https://cdn.jsdelivr.net/npm/@perawallet/connect@1.4.2/+esm")
       :algosdk-url (or algosdk-url "https://cdn.jsdelivr.net/npm/algosdk@2.9.0/+esm")
       :initial-hiccup (admin-body-hiccup st token {:tab "orders"})})))

(defn admin-project
  [st token model]
  (sse-patch (admin-body-hiccup st token model)))
