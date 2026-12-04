(ns dao.commerce.main
  "dao.commerce — dao.star Mode 1 e-commerce application entrypoint.
   Wires two independent dao.star compositions (customer storefront at `/` and
   merchant backend at `/admin`) over one HTTP edge, backed by `dao.space` +
   `dao.jing` (dev `:mem` or prod `:dht`), stepped in a single owner loop."
  (:require [dao.commerce.effects :as effects]
            [dao.commerce.program :as program]
            [dao.commerce.store :as store]
            [dao.commerce.view :as view]
            [clojure.string :as str]
            [dao.lease :as dl]
            [dao.star.driver :as driver]
            [dao.star.lease :as lease]
            [dao.star.router :as router]
            [dao.stream :as stream]
            [dao.stream.http :as http]
            [dao.stream.memory-log :as memory-log]
            [dao.stream.ringbuffer :as ring]
            #?(:clj [dao.stream.http.jvm :as http-jvm])
            #?(:clj [org.httpkit.server :as kit]))
  #?(:clj (:import [java.net URLDecoder]
                   [java.nio.file Files LinkOption Path Paths]))
  #?(:clj (:gen-class)))

(def ^:private units {:ms 1})

(def default-timing
  {:tick-ms 50
   :exchange-duration 60000
   :exchange-renew 20000
   :lineage-duration 1800000
   :lineage-renew 600000
   :subscription-max 3600000})

(def default-asset-root "resources/public")

(defn- ring!
  [capacity]
  (:dao.stream/handle (ring/create! {:dao.stream/type :dao.stream/ringbuffer
                                     :dao.stream.ringbuffer/capacity capacity})))

(defn- log!
  []
  (:dao.stream/handle (memory-log/create! {:dao.stream/type :dao.stream/memory-log})))

(defn- route-begins!
  [source cursor begin egress expired-fn]
  (let [{:keys [values] next-cursor :cursor} (lease/drain source cursor)]
    (doseq [{:keys [kind event exchange] :as message} values]
      (let [p (str (:http/path event))]
        (if (and (= :begin kind)
                 (or (str/starts-with? p "/s/")
                     (str/starts-with? p "/k/")))
          (doseq [effect [{:http/effect :http/head :http/status 200
                           :http/headers {"content-type" "text/event-stream"}}
                          {:http/effect :http/chunk :http/body (expired-fn)}
                          {:http/effect :http/end}]]
            (stream/append! egress (assoc effect :http/exchange exchange)))
          (stream/append! begin message))))
    next-cursor))

(defn assemble-app
  "Assemble one dao.star Mode 1 composition (storefront or admin).
   Returns `{:boundary :driver :router :step! :stop!}`."
  [{:keys [program project-fn begin-fn subscribe-expired-fn timing step-budget]
    :or {step-budget 10000}}]
  (let [{:keys [tick-ms exchange-duration exchange-renew lineage-duration
                lineage-renew subscription-max]} (merge default-timing timing)
        period {:ms tick-ms}
        ex-dur {:ms exchange-duration}
        lin-dur {:ms lineage-duration}
        ex-interval (dl/renewal-interval units ex-dur {:ms exchange-renew} period)
        lin-interval (dl/renewal-interval units lin-dur {:ms lineage-renew} period)
        ingress (ring! 1024)
        egress (ring! 4096)
        facts (log!)
        lineage-lease (ring! 1024)
        exchange-lease (ring! 1024)
        begin (ring! 256)
        routed-begin (ring! 1024)
        begin-cursor (volatile! (lease/oldest-cursor routed-begin))
        ticks {:driver (ring! 1024) :exchange (ring! 1024) :lineage (ring! 1024)}
        boundary (http/make-boundary
                   {:ingress {:dao.stream/handle ingress :dao.stream/surface #{:writer}}
                    :ingress-admission {:retention :evict-oldest :capacity 1024
                                        :value-domain :portable-values
                                        :lifetime :outlives-boundary}
                    :egress {:dao.stream/handle egress :dao.stream/surface #{:reader}}
                    :http/max-open 256 :http/max-body-bytes 65536})
        decl (lease/facts-declaration)
        drv (driver/make-driver
              {:facts facts :egress egress :begin begin :tick (:driver ticks)
               :lineage-lease lineage-lease :exchange-lease exchange-lease
               :program program :step-budget step-budget :project-fn project-fn :begin-fn begin-fn
               :units units :lineage-renewal-interval lin-interval
               :exchange-renewal-interval ex-interval
               :session-capacity 256 :lease-capacity 1024 :facts-declaration decl})
        xl (lease/make-exchange-lease
             {:ingress ingress :egress egress :lease-medium exchange-lease
              :tick (:exchange ticks)
              :open-exchanges #(http/open-exchanges boundary)
              :close-exchange #(http/close-exchange boundary %)
              :units units :duration ex-dur :cadence period :tolerance {:ms 0}
              :capacity 4096 :subscription-max {:ms subscription-max}})
        ll (lease/make-lineage-lease
             {:facts facts :lease-medium lineage-lease :tick (:lineage ticks)
              :retire! #(driver/retire! drv %) :units units :duration lin-dur
              :cadence period :tolerance {:ms 0} :facts-declaration decl})
        rt (router/make-router
             {:ingress ingress :facts facts :lease lineage-lease :begin routed-begin
              :co-located? true :facts-declaration decl
              :session-medium #(driver/session-medium drv %)})
        next-tick (volatile! nil)]
    {:boundary boundary
     :driver drv
     :router rt
     :step! (fn [now-ms]
              (when (or (nil? @next-tick) (>= now-ms @next-tick))
                (doseq [t (vals ticks)]
                  (stream/append! t (dl/tick {:ms (max 1 now-ms)})))
                (vreset! next-tick (+ now-ms tick-ms)))
              (lease/exchange-lease-step! xl)
              (lease/lineage-lease-step! ll)
              (router/router-step! rt)
              (vreset! begin-cursor
                       (route-begins! routed-begin @begin-cursor begin egress
                                      subscribe-expired-fn))
              (driver/driver-step! drv)
              (http/egress-step boundary))
     :stop! (fn [] (http/stop! boundary))}))

;; ---------------------------------------------------------------------------
;; Static Assets & Multi-App Edge Routing
;; ---------------------------------------------------------------------------

(def ^:private content-types
  {"png" "image/png" "jpg" "image/jpeg" "jpeg" "image/jpeg" "gif" "image/gif"
   "webp" "image/webp" "svg" "image/svg+xml" "css" "text/css; charset=utf-8"
   "js" "text/javascript; charset=utf-8" "ico" "image/x-icon"})

(def ^:private static-prefixes ["/images/" "/css/" "/js/"])

(defn strip-admin-prefix
  "Map `/admin` -> `/` and `/admin/s/x` -> `/s/x`; nil when not under `/admin`."
  [uri]
  (cond (= uri "/admin") "/"
        (str/starts-with? (str uri) "/admin/") (subs uri 6)
        :else nil))

#?(:clj
   (defn- decode-path
     [uri]
     (try (URLDecoder/decode (str/replace (str uri) "+" "%2B") "UTF-8")
          (catch Exception _ nil))))

#?(:clj
   (defn static-file
     "Resolve `decoded-path` safely under `root`, refusing traversal and symlinks."
     [^Path root decoded-path]
     (when (and decoded-path
                (not (str/includes? decoded-path "\u0000"))
                (not (str/includes? decoded-path "\\"))
                (not (some #{".."} (str/split decoded-path #"/"))))
       (let [rel (str/replace-first decoded-path #"^/+" "")
             target (.normalize (.resolve root rel))]
         (when (.startsWith target root)
           (try
             (let [real-root (.toRealPath root (make-array LinkOption 0))
                   real (.toRealPath target (make-array LinkOption 0))]
               (when (and (.startsWith real real-root)
                          (Files/isRegularFile real (make-array LinkOption 0)))
                 (.toFile real)))
             (catch java.io.IOException _ nil)))))))

#?(:clj
   (defn serve-static
     [root path]
     (if-let [f (static-file root path)]
       (let [ext (str/lower-case (last (str/split (.getName f) #"\.")))
             cache-ctl (if (#{"js" "css"} ext)
                         "no-cache, no-store, must-revalidate"
                         "public, max-age=3600")]
         {:status 200
          :headers {"content-type" (get content-types ext "application/octet-stream")
                    "cache-control" cache-ctl}
          :body f})
       {:status 404
        :headers {"content-type" "text/plain; charset=utf-8"}
        :body "Not found"})))

#?(:clj
   (defn make-edge-handler
     [{:keys [asset-root shop-handler admin-handler]}]
     (let [root (.toAbsolutePath (.normalize (Paths/get (str asset-root) (make-array String 0))))]
       (fn [req]
         (let [raw (or (:uri req) "/")
               decoded (decode-path raw)
               under-admin (strip-admin-prefix raw)
               static-raw (or under-admin raw)
               static? (some #(str/starts-with? (str static-raw) %) static-prefixes)
               decoded-static (when static? (decode-path static-raw))]
           (cond
             (nil? decoded) {:status 400 :headers {"content-type" "text/plain"} :body "Bad request"}
             static? (serve-static root decoded-static)
             under-admin (admin-handler (assoc req :uri under-admin))
             :else (shop-handler req)))))))

;; ---------------------------------------------------------------------------
;; Full Application Assembly & Lifecycle
;; ---------------------------------------------------------------------------

(defn assemble-site
  "Assemble the complete dao.commerce site (store, storefront, admin, effects) without
   binding a socket — ideal for deterministic in-memory tests."
  [{:keys [store-opts timing clock-fn oauth-verifier]
    :or {store-opts {}
         clock-fn (fn [] #?(:clj (System/currentTimeMillis) :default 1))}}]
  (let [st (store/create-store store-opts)
        shop (assemble-app
               {:program program/shop-program
                :begin-fn #(view/shop-begin st %)
                :project-fn #(view/shop-project st %1 %2)
                :subscribe-expired-fn #(view/expired-sse "dao-commerce-app" "/")
                :timing timing})
        admin (assemble-app
                {:program program/admin-program
                 :begin-fn #(view/admin-begin st %)
                 :project-fn #(view/admin-project st %1 %2)
                 :subscribe-expired-fn #(view/expired-sse "dao-commerce-admin" "/admin")
                 :timing timing})
        fx (effects/make-effects (cond-> {:shop-driver (:driver shop)
                                          :admin-driver (:driver admin)
                                          :store st
                                          :clock-fn clock-fn}
                                   oauth-verifier (assoc :oauth-verifier oauth-verifier)))]
    {:store st
     :shop shop
     :admin admin
     :effects fx
     :step! (fn [now-ms]
              ((:step! shop) now-ms)
              ((:step! admin) now-ms)
              (effects/step! fx)
              (store/step-store! st now-ms))
     :stop! (fn []
              ((:stop! shop))
              ((:stop! admin))
              (store/close! st))}))

#?(:clj
   (defn- parse-peers
     [s]
     (when-not (str/blank? s)
       (->> (str/split s #",")
            (map str/trim)
            (remove str/blank?)
            (keep (fn [hp]
                    (let [[h p] (str/split hp #":" 2)]
                      (when (and (not (str/blank? h)) p)
                        {:host h :port (parse-long p)}))))
            vec))))

#?(:clj
   (defn env->store-opts
     []
     (let [mode (if (= "dht" (str/lower-case (or (System/getenv "DAO_COMMERCE_STORE_MODE") "mem")))
                  :dht
                  :mem)
           admin-raw (or (System/getenv "DAO_COMMERCE_ADMIN_WALLETS") "")
           admin-set (->> (str/split admin-raw #",")
                          (map str/trim)
                          (remove str/blank?)
                          set)
           admin-emails-raw (System/getenv "DAO_COMMERCE_ADMIN_EMAILS")
           admin-emails (if admin-emails-raw
                          (->> (str/split admin-emails-raw #",")
                               (map str/trim)
                               (remove str/blank?)
                               set)
                          #{"admin@dao.commerce"})]
       (cond-> {:mode mode
                :network (or (System/getenv "DAO_COMMERCE_ALGO_NETWORK") "testnet")
                :admin-wallets admin-set
                :admin-emails admin-emails}
         (System/getenv "DAO_COMMERCE_MERCHANT_WALLET")
         (assoc :merchant-wallet (System/getenv "DAO_COMMERCE_MERCHANT_WALLET"))

         (System/getenv "DAO_COMMERCE_GOOGLE_CLIENT_ID")
         (assoc :google-client-id (System/getenv "DAO_COMMERCE_GOOGLE_CLIENT_ID"))

         (System/getenv "DAO_COMMERCE_FACEBOOK_APP_ID")
         (assoc :facebook-app-id (System/getenv "DAO_COMMERCE_FACEBOOK_APP_ID"))

         (= mode :dht)
         (assoc :dht-opts {:dir (or (System/getenv "DAO_COMMERCE_DATA_DIR") "target/dao-commerce-dht")
                           :bind-host (or (System/getenv "DAO_COMMERCE_DHT_HOST") "127.0.0.1")
                           :bind-port (or (some-> (System/getenv "DAO_COMMERCE_DHT_PORT") parse-long) 4240)
                           :peers (or (parse-peers (System/getenv "DAO_COMMERCE_PEERS")) [])
                           :publish? true})))))

#?(:clj
   (defn start!
     "Start the HTTP server and single-owner stepping loop."
     [{:keys [port host asset-root store-opts timing]
       :or {port 3000 host "0.0.0.0" asset-root default-asset-root}}]
     (let [site (assemble-site {:store-opts (or store-opts (env->store-opts))
                                :timing timing})
           edge (make-edge-handler {:asset-root asset-root
                                    :shop-handler (http-jvm/handler (get-in site [:shop :boundary]))
                                    :admin-handler (http-jvm/handler (get-in site [:admin :boundary]))})
           server (kit/run-server edge {:ip host :port port :max-body 65536 :legacy-return-value? false})
           running (atom true)
           tick-ms (get (merge default-timing timing) :tick-ms)
           started (System/currentTimeMillis)
           loop-thread (doto (Thread.
                               (fn []
                                 (while @running
                                   (try
                                     ((:step! site) (- (System/currentTimeMillis) started))
                                     (catch Throwable t
                                       (binding [*out* *err*]
                                         (println "dao.commerce step error:" (.getMessage t)))))
                                   (Thread/sleep (long tick-ms)))))
                         (.setDaemon true)
                         (.start))]
       (assoc site
              :port (kit/server-port server)
              :stop! (fn []
                       (reset! running false)
                       (.join ^Thread loop-thread 2000)
                       ((:stop! site))
                       (kit/server-stop! server {:timeout 100}))))))

(defn -main
  [& _args]
  #?(:clj
     (let [port (or (some-> (System/getenv "PORT") parse-long) 3000)
           host (or (System/getenv "HOST") "0.0.0.0")
           asset-root (or (System/getenv "ASSET_ROOT") default-asset-root)
           site (start! {:port port :host host :asset-root asset-root})]
       (println (str "dao.commerce listening on http://localhost:" (:port site)
                     " (storefront: / | merchant backend: /admin)"))
       (.addShutdownHook (Runtime/getRuntime)
                         (Thread. (fn [] ((:stop! site)))))
       (.join (Thread/currentThread)))))
