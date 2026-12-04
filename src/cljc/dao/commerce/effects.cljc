(ns dao.commerce.effects
  "Stepped peer effects interpreter for Flourish.
   Observes each shop and admin session's `vm-out` medium with its own cursor,
   validates wallet authorization and domain payloads, executes dao.space +
   dao.jing transactions via `dao.commerce.store`, and appends confirmation events back
   to the session's routed input medium. Zero hidden threads or global state."
  (:require [dao.commerce.store :as store]
            [clojure.data.json :as json]
            [dao.star.driver :as driver]
            [dao.star.lease :as lease]
            [dao.stream :as stream]))

(defn make-effects
  "Construct an explicit effects interpreter handle."
  [{:keys [shop-driver admin-driver store clock-fn]
    :or {clock-fn (fn [] #?(:clj (System/currentTimeMillis) :default 1))}}]
  {:shop-driver shop-driver
   :admin-driver admin-driver
   :store store
   :clock-fn clock-fn
   :cursors (atom {:shop {} :admin {}})})

(defn- send-confirm!
  [drv lineage payload]
  (when-let [medium (driver/session-medium drv lineage)]
    (stream/append!
      medium
      {:exchange nil
       :kind :input
       :lineage lineage
       :token (:occurrence (driver/latest drv lineage))
       :event {:http/method :post
               :http/body (json/write-str payload)}})))

(defn- handle-shop-effect
  [st clock-fn effect]
  (try
    (case (:op effect)
      "create-order"
      (let [oid (store/create-order! st (assoc effect :now-ms (clock-fn)))]
        {:order-saved oid})

      ("add-product" "toggle-product" "add-stock" "update-order-status")
      (if-not (store/admin-user? st (:wallet effect) (:auth effect))
        {:admin-rejected "Admin access required."}
        (case (:op effect)
          "add-product"
          (let [slug (store/add-product! st effect)]
            {:admin-saved (str "Published \"" (:name effect) "\" (" slug ") to storefront.")})

          "toggle-product"
          (let [avail? (store/toggle-product-availability! st (:slug effect))]
            {:admin-saved (str "Product " (:slug effect) " is now " (if avail? "visible" "hidden") " on storefront.")})

          "add-stock"
          (let [new-stock (store/add-inventory-batch! st (:slug effect) (:delta effect) "merchant-bake-batch")]
            {:admin-saved (str "Added +" (:delta effect) " bake batch to " (:slug effect) " (" new-stock " in stock).")})

          "update-order-status"
          (let [next-st (store/update-order-status! st (:order-id effect) (:status effect))]
            {:admin-saved (str "Order " (:order-id effect) " marked as " next-st ".")})))

      {:order-rejected "Unknown storefront operation"})
    (catch #?(:clj clojure.lang.ExceptionInfo :default Exception) e
      {:order-rejected (or (:reason (ex-data e)) (.getMessage e))})
    (catch #?(:clj Throwable :default Exception) e
      {:order-rejected (str "Order failed: " (.getMessage e))})))

(defn- handle-admin-effect
  [st effect]
  (try
    (when-not (store/admin-authorized? st (:wallet effect))
      (throw (ex-info "Unauthorized merchant wallet"
                      {:reason "Please connect an authorized Merchant Pera Wallet first."})))
    (case (:op effect)
      "add-product"
      (let [slug (store/add-product! st effect)]
        {:admin-saved (str "Published \"" (:name effect) "\" (" slug ") to storefront.")})

      "toggle-product"
      (let [avail? (store/toggle-product-availability! st (:slug effect))]
        {:admin-saved (str "Product " (:slug effect) " is now " (if avail? "visible" "hidden") " on storefront.")})

      "add-stock"
      (let [new-stock (store/add-inventory-batch! st (:slug effect) (:delta effect) "merchant-bake-batch")]
        {:admin-saved (str "Added +" (:delta effect) " bake batch to " (:slug effect) " (" new-stock " in stock).")})

      "update-order-status"
      (let [next-st (store/update-order-status! st (:order-id effect) (:status effect))]
        {:admin-saved (str "Order " (:order-id effect) " marked as " next-st ".")})

      {:admin-rejected "Unknown merchant operation"})
    (catch #?(:clj clojure.lang.ExceptionInfo :default Exception) e
      {:admin-rejected (or (:reason (ex-data e)) (.getMessage e))})
    (catch #?(:clj Throwable :default Exception) e
      {:admin-rejected (str "Action failed: " (.getMessage e))})))

(defn- drain-driver!
  [fx bucket drv handler]
  (when drv
    (doseq [lineage (driver/sessions drv)
            :let [out (get-in @drv [:sessions lineage :vm-out])]
            :when out]
      (let [cur (or (get-in @(:cursors fx) [bucket lineage])
                    (lease/oldest-cursor out))
            r (lease/drain out cur)]
        (swap! (:cursors fx) assoc-in [bucket lineage] (:cursor r))
        (doseq [model (:values r)
                :when (and (map? model) (map? (:effect model)))]
          (send-confirm! drv lineage (handler (:effect model))))))))

(defn step!
  "One explicit pass of the effects interpreter."
  [fx]
  (let [st (:store fx)
        clock-fn (:clock-fn fx)]
    (drain-driver! fx :shop (:shop-driver fx) #(handle-shop-effect st clock-fn %))
    (drain-driver! fx :admin (:admin-driver fx) #(handle-admin-effect st %))
    fx))
