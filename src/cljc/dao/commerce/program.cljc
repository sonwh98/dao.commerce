(ns dao.commerce.program
  "Pure sequential dao.await/go* session programs for yin.vm.
   - `shop-program`: customer storefront, persistent dao.space basket, identity, checkout.
   - `admin-program`: merchant backend protected by Algorand wallet identity.
   Every mutation is emitted as plain `:effect` data for the stepped effects
   interpreter (`dao.commerce.effects`) to validate and transact into dao.space + dao.jing."
  (:require [dao.await :as await]))

(def shop-forms
  '[(let [ic (await/cursor in)]
      (do
        (def emit
          (fn [page wallet auth cart category search selected item-from flash-kind flash-msg effect]
            (await/>! out
              (assoc
                (assoc
                  (assoc
                    (assoc
                      (assoc
                        (assoc
                          (assoc
                            (assoc
                              (assoc
                                (assoc
                                  (assoc {} :page page)
                                  :wallet wallet)
                                :auth auth)
                              :cart cart)
                            :category category)
                          :search search)
                        :selected selected)
                      :item-from item-from)
                    :flash-kind flash-kind)
                  :flash-msg flash-msg)
                :effect effect))))
        (def save-basket-eff
          (fn [wallet auth basket-id cart]
            (assoc
              (assoc
                (assoc
                  (assoc
                    (assoc {} :op "save-basket")
                    :wallet wallet)
                  :auth auth)
                :basket-id basket-id)
              :cart cart)))
        (def load-basket-eff
          (fn [wallet auth basket-id cart]
            (assoc
              (assoc
                (assoc
                  (assoc
                    (assoc {} :op "load-basket")
                    :wallet wallet)
                  :auth auth)
                :basket-id basket-id)
              :cart cart)))
        (def lp
          (fn [page wallet auth basket-id cart category search selected item-from]
            (let [x (await/<! ic)
                  s (get x :signals)
                  trusted (if (= (get s :_effect-secret) effect-secret) s {})
                  a (get s :act)
                  arg (get s :arg)]
              (if (get trusted :order-selected)
                (do
                  (emit "order" wallet auth cart category search (get trusted :order-selected) item-from "" "" nil)
                  (lp "order" wallet auth basket-id cart category search (get trusted :order-selected) item-from))
                (if (get trusted :order-select-rejected)
                  (do
                    (emit page wallet auth cart category search selected item-from "error" (get trusted :order-select-rejected) nil)
                    (lp page wallet auth basket-id cart category search selected item-from))
                  (if (get trusted :order-saved)
                (do
                  (emit "orders" wallet auth {} category search nil "catalog" "success"
                        (get trusted :order-saved)
                        (save-basket-eff wallet auth basket-id {}))
                  (lp "orders" wallet auth basket-id {} category search nil "catalog"))
                (if (get trusted :order-rejected)
                  (do
                    (emit page wallet auth cart category search selected item-from "error" (get trusted :order-rejected) nil)
                    (lp page wallet auth basket-id cart category search selected item-from))
                  (if (get trusted :admin-saved)
                    (do
                      (emit page wallet auth cart category search selected item-from "success" (get trusted :admin-saved) nil)
                      (lp page wallet auth basket-id cart category search selected item-from))
                    (if (get trusted :admin-rejected)
                      (do
                        (emit page wallet auth cart category search selected item-from "error" (get trusted :admin-rejected) nil)
                        (lp page wallet auth basket-id cart category search selected item-from))
                      (if (get trusted :basket-loaded)
                        (let [loaded (get trusted :basket-loaded)
                              bid (if (get trusted :basket-id) (get trusted :basket-id) basket-id)]
                          (do
                            (emit page wallet auth loaded category search selected item-from "" "" nil)
                            (lp page wallet auth bid loaded category search selected item-from)))
                        (if (get trusted :wallet-verified)
                          (let [w (get trusted :wallet-verified)
                                au (if auth auth (assoc {} :provider "pera"))
                                loaded (if (get trusted :cart) (get trusted :cart) cart)
                                bid (if (get trusted :basket-id) (get trusted :basket-id) basket-id)]
                            (do
                              (emit page w au loaded category search selected item-from "success" "Signed in with Pera Wallet." nil)
                              (lp page w au bid loaded category search selected item-from)))
                          (if (get trusted :wallet-rejected)
                            (do
                              (emit page wallet auth cart category search selected item-from "error" (get trusted :wallet-rejected) nil)
                              (lp page wallet auth basket-id cart category search selected item-from))
                        (if (get trusted :auth-verified)
                          (let [au (get trusted :auth-verified)
                                loaded (if (get trusted :cart) (get trusted :cart) cart)
                                bid (if (get trusted :basket-id) (get trusted :basket-id) basket-id)]
                            (do
                              (emit page wallet au loaded category search selected item-from "success" "Signed in." nil)
                              (lp page wallet au bid loaded category search selected item-from)))
                          (if (get trusted :auth-rejected)
                            (do
                              (emit page wallet nil cart category search selected item-from "error" (get trusted :auth-rejected) nil)
                              (lp page wallet nil basket-id cart category search selected item-from))
                            (if (= a "attach-basket")
                              (let [bid (get s :basketId)]
                                (do
                                  (emit page wallet auth cart category search selected item-from "" ""
                                        (load-basket-eff wallet auth bid cart))
                                  (lp page wallet auth bid cart category search selected item-from)))
                              (if (= a "nav")
                                (do
                                  (emit arg wallet auth cart category search nil "catalog" "" "" nil)
                                  (lp arg wallet auth basket-id cart category search nil "catalog"))
                                (if (= a "category")
                                  (do
                                    (emit "catalog" wallet auth cart arg search nil "catalog" "" "" nil)
                                    (lp "catalog" wallet auth basket-id cart arg search nil "catalog"))
                                  (if (= a "search")
                                    (do
                                      (emit "catalog" wallet auth cart category (get s :q) nil "catalog" "" "" nil)
                                      (lp "catalog" wallet auth basket-id cart category (get s :q) nil "catalog"))
                                    (if (= a "item")
                                      (let [from (if (= page "cart")
                                                   "cart"
                                                   (if (= page "item") item-from "catalog"))]
                                        (do
                                          (emit "item" wallet auth cart category search arg from "" "" nil)
                                          (lp "item" wallet auth basket-id cart category search arg from)))
                                      (if (= a "order")
                                        (let [eff (assoc
                                                    (assoc
                                                      (assoc
                                                        (assoc {} :op "select-order")
                                                        :wallet wallet)
                                                      :auth auth)
                                                    :order-id arg)]
                                          (do
                                            (emit page wallet auth cart category search selected item-from "" "" eff)
                                            (lp page wallet auth basket-id cart category search selected item-from)))
                                        (if (= a "add")
                                        (let [c (assoc cart arg (+ 1 (get cart arg 0)))]
                                          (do
                                            (emit page wallet auth c category search selected item-from "success" "Added to your basket."
                                                  (save-basket-eff wallet auth basket-id c))
                                            (lp page wallet auth basket-id c category search selected item-from)))
                                        (if (= a "dec")
                                          (let [cur (get cart arg 0)
                                                nxt (if (> cur 1) (- cur 1) 0)
                                                c (assoc cart arg nxt)]
                                            (do
                                              (emit page wallet auth c category search selected item-from "" ""
                                                    (save-basket-eff wallet auth basket-id c))
                                              (lp page wallet auth basket-id c category search selected item-from)))
                                          (if (= a "remove")
                                            (let [c (assoc cart arg 0)]
                                              (do
                                                (emit page wallet auth c category search selected item-from "" ""
                                                      (save-basket-eff wallet auth basket-id c))
                                                (lp page wallet auth basket-id c category search selected item-from)))
                                            (if (= a "clear-cart")
                                              (do
                                                (emit page wallet auth {} category search selected item-from "" ""
                                                      (save-basket-eff wallet auth basket-id {}))
                                                (lp page wallet auth basket-id {} category search selected item-from))
                                              (if (= a "wallet-connect")
                                                (let [bid (if (get s :basketId) (get s :basketId) basket-id)
                                                      eff (assoc
                                                            (assoc
                                                              (assoc
                                                                (assoc
                                                                  (assoc
                                                                    (assoc {} :op "verify-wallet-login")
                                                                    :wallet (get s :wallet))
                                                                  :wallet-proof (get s :walletProof))
                                                                :wallet-challenge (get s :walletChallenge))
                                                              :basket-id bid)
                                                            :cart cart)]
                                                  (do
                                                    (emit page wallet auth cart category search selected item-from "" "Verifying wallet ownership..." eff)
                                                    (lp page wallet auth bid cart category search selected item-from)))
                                                (if (= a "social-login")
                                                  (let [bid (if (get s :basketId) (get s :basketId) basket-id)
                                                        eff (assoc
                                                              (assoc
                                                                (assoc
                                                                  (assoc
                                                                    (assoc {} :op "verify-social-login")
                                                                    :provider (get s :provider))
                                                                  :access-token (get s :accessToken))
                                                                :basket-id bid)
                                                              :cart cart)]
                                                    (do
                                                      (emit page wallet auth cart category search selected item-from "" "Verifying sign-in..." eff)
                                                      (lp page wallet auth bid cart category search selected item-from)))
                                                  (if (= a "idle-logout")
                                                    (emit "catalog" nil nil {} "" "" nil "catalog" "" "Signed out after 15 minutes of inactivity." nil)
                                                    (if (= a "logout")
                                                      (emit "catalog" nil nil {} "" "" nil "catalog" "" "Signed out." nil)
                                                      (if (= a "wallet-disconnect")
                                                        (emit "catalog" nil nil {} "" "" nil "catalog" "" "Signed out." nil)
                                                        (if (= a "admin-update-order-status")
                                                          (let [eff (assoc
                                                                      (assoc
                                                                        (assoc
                                                                          (assoc
                                                                            (assoc {} :op "update-order-status")
                                                                            :wallet wallet)
                                                                          :auth auth)
                                                                        :order-id arg)
                                                                      :status (get s :status))]
                                                            (do
                                                              (emit page wallet auth cart category search selected item-from "" "Updating order status..." eff)
                                                              (lp page wallet auth basket-id cart category search selected item-from)))
                                                          (if (= a "admin-toggle-product")
                                                            (let [eff (assoc
                                                                        (assoc
                                                                          (assoc
                                                                            (assoc {} :op "toggle-product")
                                                                            :wallet wallet)
                                                                          :auth auth)
                                                                        :slug arg)]
                                                              (do
                                                                (emit page wallet auth cart category search selected item-from "" "Updating product visibility..." eff)
                                                                (lp page wallet auth basket-id cart category search selected item-from)))
                                                            (if (= a "admin-add-stock")
                                                              (let [eff (assoc
                                                                          (assoc
                                                                            (assoc
                                                                              (assoc
                                                                                (assoc {} :op "add-stock")
                                                                                :wallet wallet)
                                                                              :auth auth)
                                                                            :slug arg)
                                                                          :delta 5)]
                                                                (do
                                                                  (emit page wallet auth cart category search selected item-from "" "Adding bake batch to inventory stream..." eff)
                                                                  (lp page wallet auth basket-id cart category search selected item-from)))
                                                              (if (= a "admin-add-product")
                                                                (let [eff (assoc
                                                                            (assoc
                                                                              (assoc
                                                                                (assoc
                                                                                  (assoc
                                                                                    (assoc
                                                                                      (assoc
                                                                                        (assoc
                                                                                          (assoc
                                                                                            (assoc
                                                                                              (assoc
                                                                                                (assoc
                                                                                                  (assoc
                                                                                                    (assoc {} :op "add-product")
                                                                                                    :wallet wallet)
                                                                                                  :auth auth)
                                                                                                :name (get s :pName))
                                                                                              :kind (get s :pKind))
                                                                                            :category (get s :pCategory))
                                                                                          :price-algo (get s :pAlgo))
                                                                                        :price-vnd (get s :pVnd))
                                                                                      :unit (get s :pUnit))
                                                                                    :stock (get s :pStock))
                                                                                  :description (get s :pDesc))
                                                                                :ingredients (get s :pIngredients))
                                                                              :image (get s :pImage))
                                                                            :fulfillment (get s :pFulfillment))]
                                                                  (do
                                                                    (emit "admin-products" wallet auth cart category search nil "catalog" "" "Publishing product to catalog stream..." eff)
                                                                    (lp "admin-products" wallet auth basket-id cart category search nil "catalog")))
                                                                (if (= a "buy")
                                                                  (if (if wallet true (if auth true false))
                                                                    (let [eff (assoc
                                                                                (assoc
                                                                                  (assoc
                                                                                    (assoc
                                                                                      (assoc {} :op "buy-order")
                                                                                      :wallet wallet)
                                                                                    :auth auth)
                                                                                  :basket-id basket-id)
                                                                                :cart cart)]
                                                                      (do
                                                                        (emit "cart" wallet auth {} category search nil "catalog" "success" "Payment successful" eff)
                                                                        (lp "cart" wallet auth basket-id {} category search nil "catalog")))
                                                                    (do
                                                                      (emit "cart" wallet auth cart category search nil "catalog" "error" "Please sign in to complete your purchase." nil)
                                                                      (lp "cart" wallet auth basket-id cart category search nil "catalog")))
                                                                  (if (= a "submit-order")
                                                                    (if wallet
                                                                      (let [eff (assoc
                                                                                  (assoc
                                                                                    (assoc
                                                                                      (assoc
                                                                                        (assoc
                                                                                          (assoc
                                                                                            (assoc
                                                                                              (assoc
                                                                                                (assoc {} :op "create-order")
                                                                                                :wallet wallet)
                                                                                              :cart cart)
                                                                                            :tx-id (get s :txId))
                                                                                          :recipient (get s :recipient))
                                                                                        :phone (get s :phone))
                                                                                      :delivery-area (get s :deliveryArea))
                                                                                    :delivery-address (get s :deliveryAddress))
                                                                                  :notes (get s :notes))]
                                                                        (do
                                                                          (emit page wallet auth cart category search selected item-from
                                                                                "" "Recording your Algorand order..." eff)
                                                                          (lp page wallet auth basket-id cart category search selected item-from)))
                                                                      (do
                                                                        (emit page wallet auth cart category search selected item-from
                                                                              "error" "Please sign in with a verified Pera Wallet first." nil)
                                                                        (lp page wallet auth basket-id cart category search selected item-from)))
                                                                    (do
                                                                      (emit page wallet auth cart category search selected item-from "" "" nil)
                                                                      (lp page wallet auth basket-id cart category search selected item-from)))))))))))))))))))))))))))))))))))))
        (emit "catalog" nil nil {} "" "" nil "catalog" "" "" nil)
        (lp "catalog" nil nil nil {} "" "" nil "catalog")))])

(defn make-shop-program
  "Construct the storefront `dao.await` program bound to an unforgeable
   owner-only `effect-secret` so browser-submitted signals can never spoof
   owner-delivered effect confirmations."
  [effect-secret]
  (await/go* shop-forms {'effect-secret effect-secret}))

(def shop-program
  (make-shop-program (str (random-uuid))))

(def admin-forms
  '[(let [ic (await/cursor in)]
      (do
        (def emit
          (fn [tab wallet status-filter flash-kind flash-msg effect]
            (await/>! out
              (assoc
                (assoc
                  (assoc
                    (assoc
                      (assoc
                        (assoc {} :tab tab)
                        :wallet wallet)
                      :status-filter status-filter)
                    :flash-kind flash-kind)
                  :flash-msg flash-msg)
                :effect effect))))
        (def lp
          (fn [tab wallet status-filter]
            (let [x (await/<! ic)
                  s (get x :signals)
                  trusted (if (= (get s :_effect-secret) effect-secret) s {})
                  a (get s :act)
                  arg (get s :arg)]
              (if (get trusted :wallet-verified)
                (let [w (get trusted :wallet-verified)]
                  (do
                    (emit tab w status-filter "success" "Merchant Pera Wallet connected." nil)
                    (lp tab w status-filter)))
                (if (get trusted :wallet-rejected)
                  (do
                    (emit tab wallet status-filter "error" (get trusted :wallet-rejected) nil)
                    (lp tab wallet status-filter))
              (if (get trusted :admin-saved)
                (do
                  (emit tab wallet status-filter "success" (get trusted :admin-saved) nil)
                  (lp tab wallet status-filter))
                (if (get trusted :admin-rejected)
                  (do
                    (emit tab wallet status-filter "error" (get trusted :admin-rejected) nil)
                    (lp tab wallet status-filter))
                  (if (= a "tab")
                    (do
                      (emit arg wallet status-filter "" "" nil)
                      (lp arg wallet status-filter))
                    (if (= a "filter-status")
                      (do
                        (emit "orders" wallet arg "" "" nil)
                        (lp "orders" wallet arg))
                      (if (= a "wallet-connect")
                        (let [eff (assoc
                                    (assoc
                                      (assoc
                                        (assoc {} :op "verify-wallet-login")
                                        :wallet (get s :wallet))
                                      :wallet-proof (get s :walletProof))
                                    :wallet-challenge (get s :walletChallenge))]
                          (do
                            (emit tab wallet status-filter "" "Verifying merchant wallet ownership..." eff)
                            (lp tab wallet status-filter)))
                        (if (= a "wallet-disconnect")
                          (emit "orders" nil "" "" "Signed out." nil)
                          (if (= a "logout")
                            (emit "orders" nil "" "" "Signed out." nil)
                            (if (= a "idle-logout")
                              (emit "orders" nil "" "" "Signed out after 15 minutes of inactivity." nil)
                          (if (= a "update-order-status")
                            (let [eff (assoc
                                        (assoc
                                          (assoc
                                            (assoc {} :op "update-order-status")
                                            :wallet wallet)
                                          :order-id arg)
                                        :status (get s :status))]
                              (do
                                (emit tab wallet status-filter "" "Updating order status..." eff)
                                (lp tab wallet status-filter)))
                            (if (= a "toggle-product")
                              (let [eff (assoc
                                          (assoc
                                            (assoc {} :op "toggle-product")
                                            :wallet wallet)
                                          :slug arg)]
                                (do
                                  (emit tab wallet status-filter "" "Updating product visibility..." eff)
                                  (lp tab wallet status-filter)))
                              (if (= a "add-stock")
                                (let [eff (assoc
                                            (assoc
                                              (assoc
                                                (assoc {} :op "add-stock")
                                                :wallet wallet)
                                              :slug arg)
                                            :delta 5)]
                                  (do
                                    (emit tab wallet status-filter "" "Adding bake batch to inventory stream..." eff)
                                    (lp tab wallet status-filter)))
                                (if (= a "add-product")
                                  (let [eff (assoc
                                              (assoc
                                                (assoc
                                                  (assoc
                                                    (assoc
                                                      (assoc
                                                        (assoc
                                                          (assoc
                                                            (assoc
                                                              (assoc
                                                                (assoc
                                                                  (assoc
                                                                    (assoc {} :op "add-product")
                                                                    :wallet wallet)
                                                                  :name (get s :pName))
                                                                :kind (get s :pKind))
                                                              :category (get s :pCategory))
                                                            :price-algo (get s :pAlgo))
                                                          :price-vnd (get s :pVnd))
                                                        :unit (get s :pUnit))
                                                      :stock (get s :pStock))
                                                    :description (get s :pDesc))
                                                  :ingredients (get s :pIngredients))
                                                :image (get s :pImage))
                                              :fulfillment (get s :pFulfillment))]
                                    (do
                                      (emit "products" wallet status-filter "" "Publishing product to catalog stream..." eff)
                                      (lp "products" wallet status-filter)))
                                  (do
                                    (emit tab wallet status-filter "" "" nil)
                                    (lp tab wallet status-filter)))))))))))))))))))
        (emit "orders" nil "" "" "" nil)
        (lp "orders" nil "")))])

(defn make-admin-program
  "Construct the merchant admin `dao.await` program bound to `effect-secret`."
  [effect-secret]
  (await/go* admin-forms {'effect-secret effect-secret}))

(def admin-program
  (make-admin-program (str (random-uuid))))
