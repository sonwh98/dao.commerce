(ns dao.commerce.program
  "Pure sequential dao.await/go* session programs for yin.vm.
   - `shop-program`: customer storefront, cart, Algorand wallet identity, checkout.
   - `admin-program`: merchant backend protected by Algorand wallet identity.
   Every mutation is emitted as plain `:effect` data for the stepped effects
   interpreter (`dao.commerce.effects`) to validate and transact into dao.space + dao.jing."
  (:require [dao.await :as await]))

(def shop-forms
  '[(let [ic (await/cursor in)]
      (do
        (def emit
          (fn [page wallet auth cart category search selected flash-kind flash-msg effect]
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
                                (assoc {} :page page)
                                :wallet wallet)
                              :auth auth)
                            :cart cart)
                          :category category)
                        :search search)
                      :selected selected)
                    :flash-kind flash-kind)
                  :flash-msg flash-msg)
                :effect effect))))
        (def lp
          (fn [page wallet auth cart category search selected]
            (let [x (await/<! ic)
                  s (get x :signals)
                  a (get s :act)
                  arg (get s :arg)]
              (if (get s :order-saved)
                (do
                  (emit "orders" wallet auth {} category search nil "success"
                        (get s :order-saved)
                        nil)
                  (lp "orders" wallet auth {} category search nil))
                (if (get s :order-rejected)
                  (do
                    (emit page wallet auth cart category search selected "error" (get s :order-rejected) nil)
                    (lp page wallet auth cart category search selected))
                  (if (get s :admin-saved)
                    (do
                      (emit page wallet auth cart category search selected "success" (get s :admin-saved) nil)
                      (lp page wallet auth cart category search selected))
                    (if (get s :admin-rejected)
                      (do
                        (emit page wallet auth cart category search selected "error" (get s :admin-rejected) nil)
                        (lp page wallet auth cart category search selected))
                      (if (get s :auth-verified)
                        (let [au (get s :auth-verified)]
                          (do
                            (emit page wallet au cart category search selected "success" "Signed in." nil)
                            (lp page wallet au cart category search selected)))
                        (if (get s :auth-rejected)
                          (do
                            (emit page wallet nil cart category search selected "error" (get s :auth-rejected) nil)
                            (lp page wallet nil cart category search selected))
                          (if (= a "nav")
                            (do
                              (emit arg wallet auth cart category search nil "" "" nil)
                              (lp arg wallet auth cart category search nil))
                            (if (= a "category")
                              (do
                                (emit "catalog" wallet auth cart arg search nil "" "" nil)
                                (lp "catalog" wallet auth cart arg search nil))
                              (if (= a "search")
                                (do
                                  (emit "catalog" wallet auth cart category (get s :q) nil "" "" nil)
                                  (lp "catalog" wallet auth cart category (get s :q) nil))
                                (if (= a "item")
                                  (do
                                    (emit "item" wallet auth cart category search arg "" "" nil)
                                    (lp "item" wallet auth cart category search arg))
                                  (if (= a "add")
                                    (let [c (assoc cart arg (+ 1 (get cart arg 0)))]
                                      (do
                                        (emit page wallet auth c category search selected "success" "Added to your basket." nil)
                                        (lp page wallet auth c category search selected)))
                                    (if (= a "dec")
                                      (let [cur (get cart arg 0)
                                            nxt (if (> cur 1) (- cur 1) 0)
                                            c (assoc cart arg nxt)]
                                        (do
                                          (emit page wallet auth c category search selected "" "" nil)
                                          (lp page wallet auth c category search selected)))
                                      (if (= a "remove")
                                        (let [c (assoc cart arg 0)]
                                          (do
                                            (emit page wallet auth c category search selected "" "" nil)
                                            (lp page wallet auth c category search selected)))
                                        (if (= a "clear-cart")
                                          (do
                                            (emit page wallet auth {} category search selected "" "" nil)
                                            (lp page wallet auth {} category search selected))
                                          (if (= a "wallet-connect")
                                            (let [w (get s :wallet)
                                                  au (if auth auth (assoc {} :provider "pera"))]
                                              (do
                                                (emit page w au cart category search selected "success" "Signed in with Pera Wallet." nil)
                                                (lp page w au cart category search selected)))
                                            (if (= a "social-login")
                                              (let [eff (assoc
                                                          (assoc
                                                            (assoc {} :op "verify-social-login")
                                                            :provider (get s :provider))
                                                          :access-token (get s :accessToken))]
                                                (do
                                                  (emit page wallet auth cart category search selected "" "Verifying sign-in..." eff)
                                                  (lp page wallet auth cart category search selected)))
                                          (if (= a "idle-logout")
                                            (emit "catalog" nil nil {} "" "" nil "" "Signed out after 15 minutes of inactivity." nil)
                                            (if (= a "logout")
                                              (emit "catalog" nil nil {} "" "" nil "" "Signed out." nil)
                                              (if (= a "wallet-disconnect")
                                                (emit "catalog" nil nil {} "" "" nil "" "Signed out." nil)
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
                                                      (emit page wallet auth cart category search selected "" "Updating order status..." eff)
                                                      (lp page wallet auth cart category search selected)))
                                                  (if (= a "admin-toggle-product")
                                                    (let [eff (assoc
                                                                (assoc
                                                                  (assoc
                                                                    (assoc {} :op "toggle-product")
                                                                    :wallet wallet)
                                                                  :auth auth)
                                                                :slug arg)]
                                                      (do
                                                        (emit page wallet auth cart category search selected "" "Updating product visibility..." eff)
                                                        (lp page wallet auth cart category search selected)))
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
                                                          (emit page wallet auth cart category search selected "" "Adding Saigon bake batch to inventory stream..." eff)
                                                          (lp page wallet auth cart category search selected)))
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
                                                            (emit "admin-products" wallet auth cart category search nil "" "Publishing product to catalog stream..." eff)
                                                            (lp "admin-products" wallet auth cart category search nil)))
                                                        (if (= a "buy")
                                                          (if (if wallet true (if auth true false))
                                                            (do
                                                              (emit "cart" wallet auth {} category search nil "success" "Payment successful" nil)
                                                              (lp "cart" wallet auth {} category search nil))
                                                            (do
                                                              (emit "cart" wallet auth cart category search nil "error" "Please sign in to complete your purchase." nil)
                                                              (lp "cart" wallet auth cart category search nil)))
                                                          (if (= a "submit-order")
                                                            (let [w (if (get s :wallet) (get s :wallet) wallet)
                                                                  eff (assoc
                                                                        (assoc
                                                                          (assoc
                                                                            (assoc
                                                                              (assoc
                                                                                (assoc
                                                                                  (assoc
                                                                                    (assoc
                                                                                      (assoc {} :op "create-order")
                                                                                      :wallet w)
                                                                                    :cart cart)
                                                                                  :tx-id (get s :txId))
                                                                                :recipient (get s :recipient))
                                                                              :phone (get s :phone))
                                                                            :delivery-area (get s :deliveryArea))
                                                                          :delivery-address (get s :deliveryAddress))
                                                                        :notes (get s :notes))]
                                                              (do
                                                                (emit page w auth cart category search selected
                                                                      "" "Recording your Algorand order..." eff)
                                                                (lp page w auth cart category search selected)))
                                                            (do
                                                              (emit page wallet auth cart category search selected "" "" nil)
                                                              (lp page wallet auth cart category search selected))))))))))))))))))))))))))))))
        (emit "catalog" nil nil {} "" "" nil "" "" nil)
        (lp "catalog" nil nil {} "" "" nil)))])

(def shop-program
  (await/go* shop-forms {}))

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
                  a (get s :act)
                  arg (get s :arg)]
              (if (get s :admin-saved)
                (do
                  (emit tab wallet status-filter "success" (get s :admin-saved) nil)
                  (lp tab wallet status-filter))
                (if (get s :admin-rejected)
                  (do
                    (emit tab wallet status-filter "error" (get s :admin-rejected) nil)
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
                        (let [w (get s :wallet)]
                          (do
                            (emit tab w status-filter "success" "Merchant Pera Wallet connected." nil)
                            (lp tab w status-filter)))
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
                                    (emit tab wallet status-filter "" "Adding Saigon bake batch to inventory stream..." eff)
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
                                    (lp tab wallet status-filter)))))))))))))))))
        (emit "orders" nil "" "" "" nil)
        (lp "orders" nil "")))])

(def admin-program
  (await/go* admin-forms {}))
