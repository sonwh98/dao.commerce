(ns dao.commerce.effects
  "Stepped peer effects interpreter for dao.commerce.
   Observes each shop and admin session's `vm-out` medium with its own cursor,
   verifies Google/Facebook OAuth tokens and Algorand wallet authorization,
   executes dao.space + dao.jing transactions via `dao.commerce.store`, and
   appends confirmation events back to the session's routed input medium.
   Zero hidden threads or global state."
  (:require [dao.commerce.store :as store]
            [dao.commerce.streams :as streams]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [dao.star.driver :as driver]
            [dao.star.lease :as lease]
            [dao.stream :as stream])
  #?(:clj (:import [java.net URI URLEncoder]
                   [java.net.http HttpClient HttpRequest HttpResponse$BodyHandlers]
                   [java.time Duration])))

#?(:clj
   (defn- http-get-json
     [url headers]
     (let [client (-> (HttpClient/newBuilder)
                      (.connectTimeout (Duration/ofSeconds 5))
                      (.build))
           builder (reduce (fn [^java.net.http.HttpRequest$Builder b [k v]]
                             (.header b (str k) (str v)))
                           (-> (HttpRequest/newBuilder (URI/create url))
                               (.timeout (Duration/ofSeconds 8))
                               (.GET))
                           headers)
           resp (.send client (.build builder) (HttpResponse$BodyHandlers/ofString))]
       (when (= 200 (.statusCode resp))
         (json/read-str (.body resp) :key-fn keyword)))))

(defn verify-oauth-token
  "Verify a real Google or Facebook OAuth 2.0 access token against the
   provider's UserInfo / Graph API endpoint. Returns `{:provider :name :email}`
   on success or throws `ex-info` on failure."
  [provider access-token]
  (let [p (some-> provider str str/trim str/lower-case)
        tok (some-> access-token str str/trim)]
    (when (str/blank? tok)
      (throw (ex-info "Missing OAuth access token"
                      {:reason "Missing OAuth access token. Please sign in again."})))
    #?(:clj
       (case p
         "google"
         (let [profile (http-get-json "https://www.googleapis.com/oauth2/v3/userinfo"
                                      {"Authorization" (str "Bearer " tok)})]
           (when-not (and (map? profile) (or (:sub profile) (:email profile)))
             (throw (ex-info "Invalid Google access token"
                             {:reason "Google session could not be verified. Please sign in again."})))
           {:provider "google"
            :name (or (:name profile) (:email profile) "Google User")
            :email (or (:email profile) "")})

         "facebook"
         (let [encoded (URLEncoder/encode tok "UTF-8")
               profile (http-get-json
                         (str "https://graph.facebook.com/me?fields=id,name,email&access_token=" encoded)
                         {})]
           (when-not (and (map? profile) (:id profile))
             (throw (ex-info "Invalid Facebook access token"
                             {:reason "Facebook session could not be verified. Please sign in again."})))
           {:provider "facebook"
            :name (or (:name profile) (:email profile) "Facebook User")
            :email (or (:email profile) "")})

         (throw (ex-info "Unsupported OAuth provider"
                         {:reason "Unsupported login provider."})))
       :default
       (throw (ex-info "OAuth verification requires JVM HTTP client"
                       {:reason "OAuth verification unavailable on this host."})))))

(defn make-effects
  "Construct an explicit effects interpreter handle."
  [{:keys [shop-driver admin-driver store clock-fn oauth-verifier effect-secret]
    :or {clock-fn (fn [] #?(:clj (System/currentTimeMillis) :default 1))
         oauth-verifier verify-oauth-token}}]
  {:shop-driver shop-driver
   :admin-driver admin-driver
   :store store
   :clock-fn clock-fn
   :oauth-verifier oauth-verifier
   :effect-secret effect-secret
   :cursors (atom {:shop {} :admin {}})})

(defn- send-confirm!
  [drv lineage effect-secret payload]
  (when-let [medium (driver/session-medium drv lineage)]
    (let [tagged (cond-> payload
                   (some? effect-secret) (assoc :_effect-secret effect-secret))]
      (stream/append!
        medium
        {:exchange nil
         :kind :input
         :lineage lineage
         :token (:occurrence (driver/latest drv lineage))
         :event {:http/method :post
                 :http/body (json/write-str tagged)}}))))

(defn- load-and-merge-basket!
  [st clock-fn wallet auth guest-id cart]
  (let [bid (store/basket-key wallet auth guest-id)
        incoming (into {} (keep (fn [[k v]]
                                  (let [q (long (or v 0))]
                                    (when (pos? q) [(name k) q])))
                                (or cart {})))]
    (if-not bid
      {:basket-id nil :incoming incoming :merged incoming}
      (let [saved (store/get-basket st bid)
            guest-saved (if (and guest-id (not= guest-id bid))
                          (store/get-basket st guest-id)
                          {})
            extra (if (seq incoming) incoming guest-saved)
            merged (if (and (seq extra) (not= extra saved))
                     (merge-with + saved extra)
                     saved)]
        (when (not= merged saved)
          (store/save-basket! st bid merged (clock-fn)))
        (when (and guest-id (not= guest-id bid) (seq guest-saved))
          (store/save-basket! st guest-id {} (clock-fn)))
        {:basket-id bid :incoming incoming :merged merged}))))

(defn- handle-shop-effect
  [st clock-fn oauth-verifier effect]
  (try
    (case (:op effect)
      "verify-social-login"
      (try
        (let [verified (oauth-verifier (:provider effect) (:access-token effect))
              {:keys [basket-id merged]} (load-and-merge-basket!
                                           st clock-fn nil verified
                                           (:basket-id effect) (:cart effect))]
          {:auth-verified verified
           :cart merged
           :basket-id basket-id})
        (catch #?(:clj clojure.lang.ExceptionInfo :default Exception) e
          {:auth-rejected (or (:reason (ex-data e)) (.getMessage e))})
        (catch #?(:clj Throwable :default Exception) e
          {:auth-rejected (str "Sign-in verification failed: " (.getMessage e))}))

      "save-basket"
      (do
        (when-let [bid (store/basket-key (:wallet effect) (:auth effect) (:basket-id effect))]
          (store/save-basket! st bid (:cart effect) (clock-fn)))
        nil)

      "load-basket"
      (let [{:keys [basket-id incoming merged]} (load-and-merge-basket!
                                                  st clock-fn
                                                  (:wallet effect) (:auth effect)
                                                  (:basket-id effect) (:cart effect))]
        (when (not= merged incoming)
          {:basket-loaded merged :basket-id basket-id}))

      "buy-order"
      (do
        (store/buy-order! st (assoc effect :now-ms (clock-fn)))
        (when-let [bid (store/basket-key (:wallet effect) (:auth effect) (:basket-id effect))]
          (store/save-basket! st bid {} (clock-fn)))
        nil)

      "select-order"
      (let [oid (some-> (:order-id effect) str str/trim)
            owned (when-not (str/blank? oid)
                    (some #(when (= (:id %) oid) %)
                          (store/list-orders-for-user st (:wallet effect) (:auth effect))))]
        (if owned
          {:order-selected (:id owned)}
          {:order-select-rejected "Order not found."}))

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
          (when-let [reply (handler (:effect model))]
            (send-confirm! drv lineage (:effect-secret fx) reply)))))))

(defn step!
  "One explicit pass of the effects interpreter."
  [fx]
  (let [st (:store fx)
        clock-fn (:clock-fn fx)
        oauth-verifier (:oauth-verifier fx)]
    (drain-driver! fx :shop (:shop-driver fx) #(handle-shop-effect st clock-fn oauth-verifier %))
    (drain-driver! fx :admin (:admin-driver fx) #(handle-admin-effect st %))
    fx))
