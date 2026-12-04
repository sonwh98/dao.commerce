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
          (fn [page wallet cart category search selected flash-kind flash-msg effect]
            (await/>! out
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
                            :cart cart)
                          :category category)
                        :search search)
                      :selected selected)
                    :flash-kind flash-kind)
                  :flash-msg flash-msg)
                :effect effect))))
        (def lp
          (fn [page wallet cart category search selected]
            (let [x (await/<! ic)
                  s (get x :signals)
                  a (get s :act)
                  arg (get s :arg)]
              (if (get s :order-saved)
                (do
                  (emit "orders" wallet {} category search nil "success"
                        (get s :order-saved)
                        nil)
                  (lp "orders" wallet {} category search nil))
                (if (get s :order-rejected)
                  (do
                    (emit page wallet cart category search selected "error" (get s :order-rejected) nil)
                    (lp page wallet cart category search selected))
                  (if (= a "nav")
                    (do
                      (emit arg wallet cart category search nil "" "" nil)
                      (lp arg wallet cart category search nil))
                    (if (= a "category")
                      (do
                        (emit "catalog" wallet cart arg search nil "" "" nil)
                        (lp "catalog" wallet cart arg search nil))
                      (if (= a "search")
                        (do
                          (emit "catalog" wallet cart category (get s :q) nil "" "" nil)
                          (lp "catalog" wallet cart category (get s :q) nil))
                        (if (= a "item")
                          (do
                            (emit "item" wallet cart category search arg "" "" nil)
                            (lp "item" wallet cart category search arg))
                          (if (= a "add")
                            (let [c (assoc cart arg (+ 1 (get cart arg 0)))]
                              (do
                                (emit page wallet c category search selected "success" "Added to your basket." nil)
                                (lp page wallet c category search selected)))
                            (if (= a "dec")
                              (let [cur (get cart arg 0)
                                    nxt (if (> cur 1) (- cur 1) 0)
                                    c (assoc cart arg nxt)]
                                (do
                                  (emit page wallet c category search selected "" "" nil)
                                  (lp page wallet c category search selected)))
                              (if (= a "remove")
                                (let [c (assoc cart arg 0)]
                                  (do
                                    (emit page wallet c category search selected "" "" nil)
                                    (lp page wallet c category search selected)))
                                (if (= a "clear-cart")
                                  (do
                                    (emit page wallet {} category search selected "" "" nil)
                                    (lp page wallet {} category search selected))
                                  (if (= a "wallet-connect")
                                    (let [w (get s :wallet)]
                                      (do
                                        (emit page w cart category search selected "success" "Pera Wallet connected." nil)
                                        (lp page w cart category search selected)))
                                    (if (= a "wallet-disconnect")
                                      (do
                                        (emit page nil cart category search selected "" "Pera Wallet disconnected." nil)
                                        (lp page nil cart category search selected))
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
                                            (emit page w cart category search selected
                                                  "" "Recording your Algorand order..." eff)
                                            (lp page w cart category search selected)))
                                        (do
                                          (emit page wallet cart category search selected "" "" nil)
                                          (lp page wallet cart category search selected))))))))))))))))))
        (emit "catalog" nil {} "" "" nil "" "" nil)
        (lp "catalog" nil {} "" "" nil)))])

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
                          (do
                            (emit "orders" nil "" "" "Disconnected from merchant backend." nil)
                            (lp "orders" nil ""))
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
                                    (lp tab wallet status-filter)))))))))))))))
        (emit "orders" nil "" "" "" nil)
        (lp "orders" nil "")))])

(def admin-program
  (await/go* admin-forms {}))
