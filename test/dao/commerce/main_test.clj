(ns dao.commerce.main-test
  (:require [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.client-program :as client-program]
            [dao.commerce.indexer :as indexer]
            [dao.commerce.main :as main]
            [dao.commerce.store :as store]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [dao.space.query :as q]
            [dao.star.lease :as lease]
            [dao.stream :as stream]
            [dao.stream.http :as http]
            [dao.stream.ringbuffer :as ring]
            [yin.vm :as vm]))

(def ^:private customer-wallet
  "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")

(def ^:private admin-wallet
  "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB")

(def ^:private sample-tx-id
  "TXID777777777777777777777777777777777777777777777777")

(defn- boundary-request!
  [boundary request]
  (let [response (atom [])]
    (http/accept!
      boundary request
      {:head! (fn [status headers] (swap! response conj [status headers]) true)
       :write! (fn [payload] (swap! response conj payload) true)
       :end! (fn [] (swap! response conj :end) true)
       :close! (fn [] nil)})
    response))

(defn- extract-token
  [html]
  (second (re-find #"data-token=\"([^\"]+)\"" (str html))))

(deftest stream-interpreters-and-dao-space-materialization-test
  (testing "dao.space indexer and HTML catalog materializer independently fold the same dao.stream logs"
    (let [st (store/create-store {:mode :mem :admin-wallets #{admin-wallet}})]
      (try
        (let [prods (store/list-available-products st)]
          (is (= 7 (count prods)))
          (is (= 12 (store/stock-for st "highland-country-sourdough")))
          (is (= (count prods) (count (indexer/query-products (:indexer st))))))

        (testing "dao.space covered B-trees are materialized in dao.jing and queryable via published-db"
          (let [manifest-addr (store/manifest-address st)
                pub (store/published-db st)
                slugs (-> (q/q '[:find [?slug ...] :where [_ :product/slug ?slug]]
                               (q/current pub))
                          q/collect)]
            (is (keyword? manifest-addr))
            (is (= 7 (count slugs)))
            (is (some #{"highland-country-sourdough"} slugs))))

        (testing "adding a product appends to catalog + inventory streams and advances both interpreters"
          (let [old-manifest (store/manifest-address st)
                slug (store/add-product! st {:name "Da Lat Arabica Honey Coffee"
                                             :kind "pantry"
                                             :category "Highland Pantry"
                                             :price-algo "8.5"
                                             :price-vnd "110000"
                                             :unit "250g whole bean"
                                             :stock "6"
                                             :description "Washed Cau Dat arabica roasted for morning sourdough."
                                             :ingredients "100% Lam Dong arabica"
                                             :fulfillment "Da Lat Local Dispatch"})]
            (is (= "da-lat-arabica-honey-coffee" slug))
            (is (not= old-manifest (store/manifest-address st)))
            (is (= 8 (count (store/list-available-products st))))
            (is (= 6 (store/stock-for st slug)))
            (is (= 6 (get (indexer/query-stock-map (:indexer st)) slug)))))

        (testing "orders deduct inventory on inventory-stream, reject oversells, and support +batch restock"
          (is (thrown-with-msg?
                clojure.lang.ExceptionInfo #"Only 12 left"
                (store/create-order! st {:wallet customer-wallet
                                         :cart {"highland-country-sourdough" 99}
                                         :recipient "Minh Tran"
                                         :phone "0901234567"
                                         :delivery-area "Da Lat — Xuan Truong"
                                         :delivery-address "18 Xuan Truong, Da Lat"
                                         :tx-id sample-tx-id
                                         :now-ms 1700000000000})))
          (let [oid (store/create-order! st {:wallet customer-wallet
                                             :cart {"highland-country-sourdough" 2}
                                             :recipient "Minh Tran"
                                             :phone "0901234567"
                                             :delivery-area "Da Lat — Xuan Truong"
                                             :delivery-address "18 Xuan Truong, Da Lat"
                                             :notes "Leave at front gate"
                                             :tx-id sample-tx-id
                                             :now-ms 1700000000000})]
            (is (= "FL-1001" oid))
            (is (= 10 (store/stock-for st "highland-country-sourdough")))
            (is (= 10 (get (indexer/query-stock-map (:indexer st)) "highland-country-sourdough")))
            (is (= 15 (store/add-inventory-batch! st "highland-country-sourdough" 5 "saturday-bake")))
            (store/update-order-status! st oid "baking")
            (is (= "baking" (:status (store/get-order st oid))))))

        (testing "deterministic replay: fresh peer interpreters replaying the same streams reach the exact same BLAKE3 manifest and HTML"
          (let [replayed-idx (indexer/create-indexer (:streams st) {:mode :mem})
                replayed-mat (catalog-view/create-materializer (:streams st))]
            (try
              (indexer/step! replayed-idx 1)
              (catalog-view/step! replayed-mat)
              (is (= (store/manifest-address st) (indexer/manifest-address replayed-idx)))
              (is (= (catalog-view/render-catalog-grid (:catalog-view st) "tok" "" "")
                     (catalog-view/render-catalog-grid replayed-mat "tok" "" "")))
              (finally
                (indexer/close! replayed-idx)))))

        (testing "admin authorization and user role classification"
          (is (store/admin-authorized? st admin-wallet))
          (is (not (store/admin-authorized? st customer-wallet)))
          (is (not (store/admin-authorized? st "not-a-wallet")))
          (is (= :guest (store/user-role st nil nil)))
          (is (= :customer (store/user-role st customer-wallet nil)))
          (is (= :customer (store/user-role st nil {:provider "google" :email "buyer@flourish.vn"})))
          (is (= :admin (store/user-role st admin-wallet nil)))
          (is (= :admin (store/user-role st nil {:provider "google" :email "admin@flourish.vn"}))))
        (finally
          (store/close! st))))))

(deftest login-modal-and-reactive-role-ui-test
  (testing "storefront removes My Orders and Merchant buttons, replaces Connect Pera Wallet with Login, verifies real OAuth tokens server-side, switches to Logout, and reacts to customer vs admin"
    (let [stub-verifier (fn [provider tok]
                          (cond
                            (and (= provider "google") (= tok "valid-google-customer-token"))
                            {:provider "google" :name "Minh Tran" :email "minh@example.com"}

                            (and (= provider "facebook") (= tok "valid-fb-admin-token"))
                            {:provider "facebook" :name "Sonny Admin" :email "admin@flourish.vn"}

                            :else
                            (throw (ex-info "Invalid OAuth token"
                                            {:reason "Invalid or expired OAuth token."}))))
          site (main/assemble-site {:store-opts {:mode :mem :admin-wallets #{admin-wallet}}
                                    :clock-fn (constantly 1700000001000)
                                    :oauth-verifier stub-verifier})
          shop-boundary (get-in site [:shop :boundary])
          step! (:step! site)]
      (try
        (let [begin-resp (boundary-request! shop-boundary {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (is (= 200 (get-in @begin-resp [0 0])))
          (let [html (second @begin-resp)
                tok0 (extract-token html)]
            ;; Guest header & modal assertions (no fake dev form)
            (is (not (str/includes? html ">My Orders<")))
            (is (not (str/includes? html ">Merchant<")))
            (is (not (str/includes? html "Connect Pera Wallet")))
            (is (not (str/includes? html "social-dev-form")))
            (is (str/includes? html ">Login<"))
            (is (str/includes? html "id=\"login-modal\""))
            (is (str/includes? html "Continue with Google"))
            (is (str/includes? html "Continue with Facebook"))
            (is (str/includes? html "Pera Wallet Connect"))
            (is (str/includes? html "data-role=\"guest\""))
            (is (str/includes? html "flourish-client.js"))

            (let [sub-resp (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
              (step! 30)
              ;; 0. Forged / invalid Google token is rejected server-side
              (boundary-request! shop-boundary
                                 {:method :post :path (str "/k/" tok0)
                                  :body (json/write-str {:act "social-login"
                                                         :provider "google"
                                                         :accessToken "forged-token"})})
              (step! 35)
              (step! 38)
              (let [rej-frame (peek @sub-resp)
                    tok0b (extract-token rej-frame)]
                (is (str/includes? rej-frame "data-role=\"guest\""))
                (is (str/includes? rej-frame "Invalid or expired OAuth token"))

                ;; 1. Customer logs in with verified Google OAuth token
                (boundary-request! shop-boundary
                                   {:method :post :path (str "/k/" tok0b)
                                    :body (json/write-str {:act "social-login"
                                                           :provider "google"
                                                           :accessToken "valid-google-customer-token"})})
                (step! 40)
                (step! 45)
                (let [cust-frame (peek @sub-resp)
                      tok1 (extract-token cust-frame)]
                  (is (str/includes? cust-frame "data-role=\"customer\""))
                  (is (str/includes? cust-frame ">Logout<"))
                  (is (not (str/includes? cust-frame ">Login<")))
                  (is (str/includes? cust-frame "Google · Minh Tran"))
                  (is (str/includes? cust-frame "Order History"))
                  (is (not (str/includes? cust-frame "Manage Catalog")))

                  ;; 2. Logout switches back to Login and guest view
                  (boundary-request! shop-boundary
                                     {:method :post :path (str "/k/" tok1)
                                      :body (json/write-str {:act "logout"})})
                  (step! 50)
                  (let [guest-frame (peek @sub-resp)
                        tok2 (extract-token guest-frame)]
                    (is (str/includes? guest-frame "data-role=\"guest\""))
                    (is (str/includes? guest-frame ">Login<"))
                    (is (not (str/includes? guest-frame ">Logout<")))

                    ;; 3. Admin logs in with verified Facebook OAuth token -> UI reacts to Admin mode
                    (boundary-request! shop-boundary
                                       {:method :post :path (str "/k/" tok2)
                                        :body (json/write-str {:act "social-login"
                                                               :provider "facebook"
                                                               :accessToken "valid-fb-admin-token"})})
                    (step! 60)
                    (step! 65)
                    (let [admin-frame (peek @sub-resp)
                          tok3 (extract-token admin-frame)]
                      (is (str/includes? admin-frame "data-role=\"admin\""))
                      (is (str/includes? admin-frame "Admin Mode"))
                      (is (str/includes? admin-frame "Manage Orders"))
                      (is (str/includes? admin-frame "Manage Catalog"))
                      (is (str/includes? admin-frame ">Logout<"))

                      ;; 4. Admin can execute reactive stock batch directly from storefront
                      (boundary-request! shop-boundary
                                         {:method :post :path (str "/k/" tok3)
                                          :body (json/write-str {:act "admin-add-stock"
                                                                 :arg "highland-country-sourdough"})})
                      (step! 70)
                      (step! 80)
                      (is (= 17 (store/stock-for (:store site) "highland-country-sourdough")))

                      ;; 5. Idle auto-logout reverts admin back to guest with Login button
                      (let [tok4 (extract-token (peek @sub-resp))]
                        (boundary-request! shop-boundary
                                           {:method :post :path (str "/k/" tok4)
                                            :body (json/write-str {:act "idle-logout"})})
                        (step! 90)
                        (let [idle-frame (peek @sub-resp)]
                          (is (str/includes? idle-frame "data-role=\"guest\""))
                          (is (str/includes? idle-frame ">Login<"))
                          (is (str/includes? idle-frame "15 minutes of inactivity")))))))))))
        (finally
          ((:stop! site)))))))

(deftest client-register-vm-idle-logout-test
  (testing "Clojure client program compiled to yin.vm.debruijn.register auto-logs out after 15 minutes of inactivity"
    (let [in (:dao.stream/handle (ring/create! {:dao.stream/type ring/transport-type
                                                ring/capacity-key 32}))
          out (:dao.stream/handle (ring/create! {:dao.stream/type ring/transport-type
                                                 ring/capacity-key 32}))
          {:keys [machine kernel]} (client-program/make-client-vm {:in in :out out})
          cursor (atom (lease/oldest-cursor out))
          vm-state (atom machine)
          send! (fn [ev]
                  (stream/append! in ev)
                  (swap! vm-state vm/run)
                  (let [{next-cur :cursor :keys [values]} (lease/drain out @cursor)]
                    (reset! cursor next-cur)
                    (last values)))]
      (is (= :register kernel))
      (is (= 900000 client-program/default-idle-timeout-ms))

      ;; Open modal
      (let [r (send! {:op "open-modal" :now-ms 1000})]
        (is (true? (:modal-open r)))
        (is (= "show-modal" (get-in r [:effect :op]))))

      ;; Login with Google at t = 1000
      (let [r (send! {:op "login" :provider "google" :name "Lan" :email "lan@flourish.vn" :wallet "" :now-ms 1000})]
        (is (true? (:logged-in r)))
        (is (false? (:modal-open r)))
        (is (= "sync-login" (get-in r [:effect :op]))))

      ;; User activity at t = 300,000 (5 min) resets idle timer
      (let [r (send! {:op "activity" :now-ms 300000})]
        (is (true? (:logged-in r)))
        (is (nil? (:effect r))))

      ;; Tick at 14m59.999s after last activity -> still logged in
      (let [r (send! {:op "tick" :now-ms (+ 300000 899999)})]
        (is (true? (:logged-in r)))
        (is (nil? (:effect r))))

      ;; Tick at exactly 15m (900,000 ms) after last activity -> automatic idle logout!
      (let [r (send! {:op "tick" :now-ms (+ 300000 900000)})]
        (is (false? (:logged-in r)))
        (is (= "idle-logout" (get-in r [:effect :op])))))))

(deftest storefront-end-to-end-order-flow-test
  (testing "customer connects Pera wallet, adds loaf to basket, submits Algorand order, and live stock decrements"
    (let [site (main/assemble-site {:store-opts {:mode :mem :admin-wallets #{admin-wallet}}
                                    :clock-fn (constantly 1700000001000)})
          shop-boundary (get-in site [:shop :boundary])
          step! (:step! site)]
      (try
        (let [begin-resp (boundary-request! shop-boundary {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (is (= 200 (get-in @begin-resp [0 0])))
          (let [html (second @begin-resp)
                tok0 (extract-token html)]
            (is (some? tok0))
            (is (str/includes? html "Flourish"))
            (is (str/includes? html "12 left"))
            (let [sub-resp (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
              (step! 30)
              (is (= "text/event-stream" (get-in @sub-resp [0 1 "content-type"])))
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                                :body (json/write-str {:act "wallet-connect"
                                                                       :wallet customer-wallet})})
              (step! 40)
              (let [tok1 (extract-token (peek @sub-resp))]
                (is (some? tok1))
                (boundary-request! shop-boundary {:method :post :path (str "/k/" tok1)
                                                  :body (json/write-str {:act "add"
                                                                         :arg "highland-country-sourdough"})})
                (step! 50)
                (let [tok2 (extract-token (peek @sub-resp))]
                  (boundary-request! shop-boundary
                                     {:method :post :path (str "/k/" tok2)
                                      :body (json/write-str
                                              {:act "submit-order"
                                               :wallet customer-wallet
                                               :txId sample-tx-id
                                               :recipient "Lan Pham"
                                               :phone "0912345678"
                                               :deliveryArea "Da Lat — Ward 3 (Pine Hills)"
                                               :deliveryAddress "42 Tran Hung Dao, Da Lat"
                                               :notes "Morning delivery please"})})
                  (step! 60)
                  (step! 70)
                  (let [orders (store/list-orders-by-wallet (:store site) customer-wallet)]
                    (is (= 1 (count orders)))
                    (is (= "FL-1001" (:id (first orders))))
                    (is (= 11 (store/stock-for (:store site) "highland-country-sourdough")))
                    (is (str/includes? (peek @sub-resp) "FL-1001"))))))))
        (finally
          ((:stop! site)))))))

(deftest admin-backend-adds-product-and-batch-visible-on-storefront-test
  (testing "merchant publishes product and bake batch via streams; storefront materializer shows both"
    (let [site (main/assemble-site {:store-opts {:mode :mem :admin-wallets #{admin-wallet}}})
          admin-boundary (get-in site [:admin :boundary])
          shop-boundary (get-in site [:shop :boundary])
          step! (:step! site)]
      (try
        (let [begin-resp (boundary-request! admin-boundary {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (let [tok0 (extract-token (second @begin-resp))
                sub-resp (boundary-request! admin-boundary {:method :get :path (str "/s/" tok0)})]
            (step! 30)
            (boundary-request! admin-boundary {:method :post :path (str "/k/" tok0)
                                               :body (json/write-str {:act "wallet-connect"
                                                                      :wallet admin-wallet})})
            (step! 40)
            (let [tok1 (extract-token (peek @sub-resp))]
              (is (str/includes? (peek @sub-resp) "Customer Orders"))
              (boundary-request! admin-boundary
                                 {:method :post :path (str "/k/" tok1)
                                  :body (json/write-str
                                          {:act "add-product"
                                           :pName "Da Lat Artichoke Focaccia"
                                           :pKind "bread"
                                           :pCategory "Artisan Breads"
                                           :pAlgo "11.5"
                                           :pVnd "148000"
                                           :pUnit "650g slab"
                                           :pStock "7"
                                           :pDesc "Olive oil focaccia topped with roasted Da Lat artichoke hearts."
                                           :pIngredients "Organic wheat, artichoke, rosemary, sea salt"
                                           :pImage "/images/flourish.jpg"
                                           :pFulfillment "Saigon Bake -> Da Lat Cold-Chain"})})
              (step! 50)
              (step! 60)
              (is (= 7 (store/stock-for (:store site) "da-lat-artichoke-focaccia")))
              (let [shop-resp (boundary-request! shop-boundary {:method :get :path "/"})]
                (step! 70)
                (step! 80)
                (is (str/includes? (second @shop-resp) "Da Lat Artichoke Focaccia"))
                (is (str/includes? (second @shop-resp) "7 left"))))))
        (finally
          ((:stop! site)))))))

(deftest edge-routing-and-static-security-test
  (testing "admin prefix stripping and static path traversal refusal"
    (is (= "/" (main/strip-admin-prefix "/admin")))
    (is (= "/s/abc" (main/strip-admin-prefix "/admin/s/abc")))
    (is (nil? (main/strip-admin-prefix "/")))
    (let [root (.toAbsolutePath (java.nio.file.Paths/get "resources/public" (make-array String 0)))]
      (is (some? (main/static-file root "/css/flourish.css")))
      (is (some? (main/static-file root "/js/datastar.js")))
      (is (nil? (main/static-file root "/../../deps.edn"))))))
