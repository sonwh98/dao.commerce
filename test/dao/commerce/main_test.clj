(ns dao.commerce.main-test
  (:require [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.client-program :as client-program]
            [dao.commerce.flow :as commerce-flow]
            [dao.commerce.indexer :as indexer]
            [dao.commerce.main :as main]
            [dao.commerce.store :as store]
            [dao.commerce.streams :as streams]
            [dao.commerce.view-algebra :as view-algebra]
            [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [dao.datom :as datom]
            [dao.space.query :as q]
            [dao.star.driver :as driver]
            [dao.star.lease :as lease]
            [dao.stream :as stream]
            [dao.stream.flow :as flow]
            [dao.stream.http :as http]
            [dao.stream.literal :as literal]
            [dao.stream.memory-log :as memory-log]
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
          (let [log (:dao.stream/handle (memory-log/create!
                                          {:dao.stream/type :dao.stream/memory-log}))
                accepted (atom [])
                paused? (atom true)
                intake (reify
                         stream/IDaoStreamReader
                         (cursor [_ anchor] (stream/cursor log anchor))
                         (next [_ cursor] (stream/next log cursor))
                         stream/IDaoStreamWriter
                         (append! [_ payload]
                           (if (and @paused? (seq @accepted))
                             {:dao.stream/outcome :dao.stream/full}
                             (do
                               (swap! accepted conj payload)
                               (stream/append! log payload)))))
                replayed-idx (indexer/create-indexer (assoc (:streams st) :jing-intake intake)
                                                     {:mode :mem})
                replayed-mat (catalog-view/create-materializer (:streams st))]
            (try
              (indexer/step! replayed-idx 1)
              (is (= 1 (count @accepted)))
              (is (nil? (indexer/manifest-address replayed-idx)))
              (reset! paused? false)
              (indexer/step! replayed-idx 2)
              (is (= 1 (count (filter #{(first @accepted)} @accepted)))
                  "replay resumes after the accepted prefix")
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
          (is (= :customer (store/user-role st nil {:provider "google" :email "buyer@dao.commerce"})))
          (is (= :admin (store/user-role st admin-wallet nil)))
          (is (= :admin (store/user-role st nil {:provider "google" :email "admin@dao.commerce"}))))
        (finally
          (store/close! st))))))

(deftest login-modal-and-reactive-role-ui-test
  (testing "storefront removes My Orders and Merchant buttons, replaces Connect Pera Wallet with Login, verifies real OAuth tokens server-side, switches to Logout, and reacts to customer vs admin"
    (let [stub-verifier (fn [provider tok]
                          (cond
                            (and (= provider "google") (= tok "valid-google-customer-token"))
                            {:provider "google" :name "Minh Tran" :email "minh@example.com"
                             :photo "https://example.com/minh.jpg"}

                            (and (= provider "facebook") (= tok "valid-fb-admin-token"))
                            {:provider "facebook" :name "Sonny Admin" :email "admin@dao.commerce"
                             :photo "https://example.com/sonny.jpg"}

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
            (is (str/includes? html "dao-commerce-client.js"))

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

                ;; 1. Customer logs in with verified Google OAuth token and adds an item to basket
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
                  (is (str/includes? cust-frame "class=\"avatar\""))
                  (is (str/includes? cust-frame "src=\"https://example.com/minh.jpg\""))
                  (is (str/includes? cust-frame "Order History"))
                  (is (not (str/includes? cust-frame "View Order History")))
                  (is (not (str/includes? cust-frame "Open Basket")))
                  (is (not (str/includes? cust-frame "Manage Catalog")))

                  ;; Add loaf to basket before logout
                  (boundary-request! shop-boundary
                                     {:method :post :path (str "/k/" tok1)
                                      :body (json/write-str {:act "add"
                                                             :arg "highland-country-sourdough"})})
                  (step! 48)
                  (let [basket-frame (peek @sub-resp)
                        tok1b (extract-token basket-frame)]
                    (is (str/includes? basket-frame "cart-badge"))

                    ;; 2. Logout clears basket and halts/closes the dao.star session
                    (let [logout-resp (boundary-request! shop-boundary
                                                         {:method :post :path (str "/k/" tok1b)
                                                          :body (json/write-str {:act "logout"})})]
                      (step! 50)
                      (step! 110)
                      (let [logout-body (second @logout-resp)]
                        (is (str/includes? logout-body "data-role=\"guest\""))
                        (is (str/includes? logout-body ">Login<"))
                        (is (not (str/includes? logout-body ">Logout<")))
                        (is (not (str/includes? logout-body "cart-badge"))))
                      ;; Session is closed & retired on the driver
                      (is (empty? (driver/sessions (get-in site [:shop :driver])))))

                    ;; 3. Fresh session for Admin login with verified Facebook OAuth token
                    (let [begin2 (boundary-request! shop-boundary {:method :get :path "/"})]
                      (step! 120)
                      (step! 130)
                      (let [html2 (second @begin2)
                            tok2 (extract-token html2)
                            sub2 (boundary-request! shop-boundary {:method :get :path (str "/s/" tok2)})]
                        (is (not (str/includes? html2 "cart-badge")))
                        (step! 140)
                        (boundary-request! shop-boundary
                                           {:method :post :path (str "/k/" tok2)
                                            :body (json/write-str {:act "social-login"
                                                                   :provider "facebook"
                                                                   :accessToken "valid-fb-admin-token"})})
                        (step! 150)
                        (step! 160)
                        (let [admin-frame (peek @sub2)
                              tok3 (extract-token admin-frame)]
                          (is (str/includes? admin-frame "data-role=\"admin\""))
                          (is (str/includes? admin-frame "Admin Mode"))
                          (is (str/includes? admin-frame "Manage Orders"))
                          (is (str/includes? admin-frame "Manage Catalog"))
                          (is (str/includes? admin-frame ">Logout<"))
                          (is (str/includes? admin-frame "src=\"https://example.com/sonny.jpg\""))

                          ;; 4. Admin can execute reactive stock batch directly from storefront
                          (boundary-request! shop-boundary
                                             {:method :post :path (str "/k/" tok3)
                                              :body (json/write-str {:act "admin-add-stock"
                                                                     :arg "highland-country-sourdough"})})
                          (step! 170)
                          (step! 180)
                          (is (= 17 (store/stock-for (:store site) "highland-country-sourdough")))

                          ;; 5. Idle auto-logout closes admin session and clears state
                          (let [tok4 (extract-token (peek @sub2))
                                idle-resp (boundary-request! shop-boundary
                                                             {:method :post :path (str "/k/" tok4)
                                                              :body (json/write-str {:act "idle-logout"})})]
                            (step! 190)
                            (step! 250)
                            (let [idle-body (second @idle-resp)]
                              (is (str/includes? idle-body "data-role=\"guest\""))
                              (is (str/includes? idle-body ">Login<"))
                              (is (str/includes? idle-body "15 minutes of inactivity")))
                            (is (empty? (driver/sessions (get-in site [:shop :driver]))))))))))))))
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
      (let [r (send! {:op "login" :provider "google" :name "Lan" :email "lan@dao.commerce" :wallet "" :now-ms 1000})]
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
    (let [stub-wallet-verifier (fn [w proof ch]
                                 (if (and (= w customer-wallet)
                                          (= proof "valid-customer-proof")
                                          (str/starts-with? (str ch) "dao.commerce:wallet-login:"))
                                   w
                                   (throw (ex-info "bad proof" {:reason "Invalid wallet proof."}))))
          site (main/assemble-site {:store-opts {:mode :mem :admin-wallets #{admin-wallet}}
                                    :clock-fn (constantly 1700000001000)
                                    :wallet-verifier stub-wallet-verifier})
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
            (is (some? (re-find #"Powered by\s+<a href=\"https://datom\.world\"" html)))
            (is (str/includes? html "<strong>Datom.world</strong></a>"))
            (is (str/includes? html "12 left"))
            (let [sub-resp (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
              (step! 30)
              (is (= "text/event-stream" (get-in @sub-resp [0 1 "content-type"])))
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                                :body (json/write-str {:act "wallet-connect"
                                                                       :wallet customer-wallet
                                                                       :walletProof "valid-customer-proof"
                                                                       :walletChallenge (str "dao.commerce:wallet-login:" tok0)})})
              (step! 40)
              (step! 45)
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
    (let [stub-wallet-verifier (fn [w proof ch]
                                 (if (and (= w admin-wallet)
                                          (= proof "valid-admin-proof")
                                          (str/starts-with? (str ch) "dao.commerce:wallet-login:"))
                                   w
                                   (throw (ex-info "bad proof" {:reason "Invalid wallet proof."}))))
          site (main/assemble-site {:store-opts {:mode :mem :admin-wallets #{admin-wallet}}
                                    :wallet-verifier stub-wallet-verifier})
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
                                                                      :wallet admin-wallet
                                                                      :walletProof "valid-admin-proof"
                                                                      :walletChallenge (str "dao.commerce:wallet-login:" tok0)})})
            (step! 40)
            (step! 45)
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
                                           :pImage "/images/dao-commerce.jpg"
                                           :pFulfillment "Da Lat Bake -> Local Cold-Chain"})})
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

(deftest basket-buy-button-guest-and-logged-in-test
  (testing "basket view has a single Buy button: opens login modal for guests and says Payment successful when logged in"
    (let [stub-verifier (fn [provider tok]
                          (if (and (= provider "google") (= tok "valid-google-token"))
                            {:provider "google" :name "Lan" :email "lan@dao.commerce"}
                            (throw (ex-info "bad" {:reason "bad"}))))
          site (main/assemble-site {:store-opts {:mode :mem}
                                    :oauth-verifier stub-verifier})
          shop-boundary (get-in site [:shop :boundary])
          step! (:step! site)]
      (try
        (let [begin-resp (boundary-request! shop-boundary {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (let [tok0 (extract-token (second @begin-resp))
                sub-resp (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
            (step! 30)
            ;; Add item and open basket as guest
            (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                              :body (json/write-str {:act "add" :arg "highland-country-sourdough"})})
            (step! 40)
            (let [tok1 (extract-token (peek @sub-resp))]
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok1)
                                                :body (json/write-str {:act "nav" :arg "cart"})})
              (step! 50)
              (let [guest-cart (peek @sub-resp)
                    tok2 (extract-token guest-cart)]
                (is (str/includes? guest-cart "class=\"cart-item-link\""))
                (is (str/includes? guest-cart "$act='item'; $arg='highland-country-sourdough'"))
                (is (str/includes? guest-cart "onclick=\"window.DaoCommerceAuth?.openModal()\">Buy</button>"))
                (is (not (str/includes? guest-cart "Pera Wallet Connect</button>")))
                ;; Navigating from Basket to item shows symmetrical "Back to Basket" (no "Go to Checkout")
                (boundary-request! shop-boundary {:method :post :path (str "/k/" tok2)
                                                  :body (json/write-str {:act "item"
                                                                         :arg "highland-country-sourdough"})})
                (step! 52)
                (let [item-from-cart (peek @sub-resp)
                      tok2b (extract-token item-from-cart)]
                  (is (str/includes? item-from-cart "← Back to Basket"))
                  (is (not (str/includes? item-from-cart "← Back to Shop")))
                  (is (not (str/includes? item-from-cart "Go to Checkout")))
                  (is (str/includes? item-from-cart "$act='nav'; $arg='cart'"))
                  (boundary-request! shop-boundary {:method :post :path (str "/k/" tok2b)
                                                    :body (json/write-str {:act "nav" :arg "cart"})})
                  (step! 55)
                  (let [back-cart (peek @sub-resp)
                        tok2c (extract-token back-cart)]
                    (is (str/includes? back-cart "Your Basket"))
                    ;; Log in via Google, then click Buy
                    (boundary-request! shop-boundary {:method :post :path (str "/k/" tok2c)
                                                      :body (json/write-str {:act "social-login"
                                                                             :provider "google"
                                                                             :accessToken "valid-google-token"})})
                    (step! 60)
                    (step! 70)
                    (let [authed-cart (peek @sub-resp)
                          tok3 (extract-token authed-cart)]
                      (is (str/includes? authed-cart "$act='buy'"))
                      (is (str/includes? authed-cart ">Buy</button>"))
                      (boundary-request! shop-boundary {:method :post :path (str "/k/" tok3)
                                                        :body (json/write-str {:act "buy"})})
                      (step! 80)
                      (let [paid-cart (peek @sub-resp)
                            tok4 (extract-token paid-cart)]
                        (is (str/includes? paid-cart "Payment successful"))
                        (is (not (str/includes? paid-cart "cart-badge")))
                        ;; Order History for Google-logged-in user shows the order and does NOT prompt to Login
                        (boundary-request! shop-boundary {:method :post :path (str "/k/" tok4)
                                                          :body (json/write-str {:act "nav" :arg "orders"})})
                        (step! 90)
                        (let [orders-frame (peek @sub-resp)
                              tok5 (extract-token orders-frame)]
                          (is (str/includes? orders-frame "Order History"))
                          (is (str/includes? orders-frame "FL-1001"))
                          (is (not (str/includes? orders-frame "<th>Reference</th>")))
                          (is (not (str/includes? orders-frame "<th>Items</th>")))
                          (is (str/includes? orders-frame "$act='order'; $arg='FL-1001'"))
                          (is (not (str/includes? orders-frame ">Login<")))
                          ;; Clicking into the order shows the line items table
                          (boundary-request! shop-boundary {:method :post :path (str "/k/" tok5)
                                                            :body (json/write-str {:act "order" :arg "FL-1001"})})
                          (step! 95)
                          (step! 96)
                          (let [order-detail (peek @sub-resp)]
                            (is (str/includes? order-detail "Order FL-1001"))
                            (is (str/includes? order-detail "← Back to Order History"))
                            (is (str/includes? order-detail "Highland Country Sourdough"))
                            (is (str/includes? order-detail "<th>Unit Price</th>"))
                            (is (str/includes? order-detail "<th>Subtotal</th>"))))))))))))
        (finally
          ((:stop! site)))))))

(deftest persistent-basket-in-dao-space-across-reload-test
  (testing "basket items persist in dao.space and reload into fresh sessions for both guests and logged-in users"
    (let [stub-verifier (fn [provider tok]
                          (if (and (= provider "google") (= tok "valid-google-token"))
                            {:provider "google" :name "Lan" :email "lan@dao.commerce"}
                            (throw (ex-info "bad" {:reason "bad"}))))
          site (main/assemble-site {:store-opts {:mode :mem}
                                    :oauth-verifier stub-verifier})
          shop-boundary (get-in site [:shop :boundary])
          step! (:step! site)]
      (try
        ;; 1. Guest attaches basketId and adds a loaf -> persisted in dao.space
        (let [b1 (boundary-request! shop-boundary {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (let [tok0 (extract-token (second @b1))
                sub1 (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
            (step! 30)
            (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                              :body (json/write-str {:act "attach-basket" :basketId "guest-reload-1"})})
            (step! 40)
            (step! 45)
            (let [tok1 (extract-token (peek @sub1))]
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok1)
                                                :body (json/write-str {:act "add" :arg "highland-country-sourdough"})})
              (step! 50)
              (step! 55)
              ;; Verify persisted in dao.space + dao.jing
              (is (= {"highland-country-sourdough" 1}
                     (store/get-basket (:store site) "guest-reload-1")))
              (let [pub (store/published-db (:store site))
                    bids (-> (q/q '[:find [?bid ...] :where [_ :basket/id ?bid]]
                                  (q/current pub))
                             q/collect)]
                (is (some #{"guest-reload-1"} bids))))))

        ;; 2. Simulate full page reload (brand-new session) with same guest basketId -> basket restored from dao.space
        (let [b2 (boundary-request! shop-boundary {:method :get :path "/"})]
          (step! 60)
          (step! 70)
          (let [tok0 (extract-token (second @b2))
                sub2 (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
            (step! 80)
            (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                              :body (json/write-str {:act "attach-basket" :basketId "guest-reload-1"})})
            (step! 90)
            (step! 95)
            (let [reloaded-frame (peek @sub2)
                  tok1 (extract-token reloaded-frame)]
              (is (str/includes? reloaded-frame "<span class=\"cart-badge\">1</span>"))

              ;; 3. Guest logs in with Google -> basket migrates to email:lan@dao.commerce in dao.space
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok1)
                                                :body (json/write-str {:act "social-login"
                                                                       :provider "google"
                                                                       :accessToken "valid-google-token"
                                                                       :basketId "guest-reload-1"})})
              (step! 100)
              (step! 110)
              (step! 120)
              (is (= {"highland-country-sourdough" 1}
                     (store/get-basket (:store site) "email:lan@dao.commerce"))))))

        ;; 4. Simulate full page reload for logged-in user -> basket restored from dao.space automatically on re-auth
        (let [b3 (boundary-request! shop-boundary {:method :get :path "/"})]
          (step! 130)
          (step! 140)
          (let [tok0 (extract-token (second @b3))
                sub3 (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
            (step! 150)
            (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                              :body (json/write-str {:act "social-login"
                                                                     :provider "google"
                                                                     :accessToken "valid-google-token"
                                                                     :basketId "guest-new"})})
            (step! 160)
            (step! 170)
            (step! 180)
            (let [restored-frame (peek @sub3)]
              (is (str/includes? restored-frame "data-role=\"customer\""))
              (is (str/includes? restored-frame "<span class=\"cart-badge\">1</span>")))))
        (finally
          ((:stop! site)))))))

(deftest durable-dht-restart-persists-orders-and-baskets-test
  (testing "order history, baskets, stock deductions, and added products survive full server restart in :dht mode"
    (let [tmp-dir (.toFile (java.nio.file.Files/createTempDirectory "dao-commerce-dht-restart" (make-array java.nio.file.attribute.FileAttribute 0)))
          dir-path (.getAbsolutePath tmp-dir)
          auth {:provider "google" :name "Lan" :email "lan@dao.commerce"}
          dht-opts {:dir dir-path :bind-host "127.0.0.1" :bind-port 0 :peers [] :publish? true}]
      (try
        ;; 1. First server run: save basket, place Buy order FL-1001, add product
        (let [st1 (store/create-store {:mode :dht :dht-opts dht-opts})]
          (try
            (store/save-basket! st1 "email:lan@dao.commerce" {"dalat-pine-honey-oat-miche" 2} 1700000001000)
            (let [oid1 (store/buy-order! st1 {:wallet nil
                                              :auth auth
                                              :cart {"highland-country-sourdough" 1}
                                              :now-ms 1700000002000})]
              (is (= "FL-1001" oid1))
              (is (= 11 (store/stock-for st1 "highland-country-sourdough")))
              (is (= 1 (count (store/list-orders-for-user st1 nil auth)))))
            (finally
              (store/close! st1))))

        ;; Verify HEAD and content.jing exist on disk
        (is (.exists (java.io.File. tmp-dir "HEAD")))
        (is (.exists (java.io.File. tmp-dir "content.jing")))

        ;; 2. Restart server against the exact same durable directory
        (let [st2 (store/create-store {:mode :dht :dht-opts dht-opts})]
          (try
            (let [orders (store/list-orders-for-user st2 nil auth)]
              (is (= 1 (count orders)))
              (is (= "FL-1001" (:id (first orders))))
              (is (= "Highland Country Sourdough" (:name (first (:items (first orders)))))))
            (is (= {"dalat-pine-honey-oat-miche" 2}
                   (store/get-basket st2 "email:lan@dao.commerce")))
            (is (= 11 (store/stock-for st2 "highland-country-sourdough")))

            ;; 3. Place a second order after restart -> continues cleanly as FL-1002
            (let [oid2 (store/buy-order! st2 {:wallet nil
                                              :auth auth
                                              :cart {"dalat-pine-honey-oat-miche" 1}
                                              :now-ms 1700000003000})]
              (is (= "FL-1002" oid2))
              (is (= 2 (count (store/list-orders-for-user st2 nil auth)))))
            (finally
              (store/close! st2))))
        (finally
          (doseq [f (reverse (file-seq tmp-dir))]
            (.delete f)))))))

(deftest edge-routing-and-static-security-test
  (testing "admin prefix stripping and static path traversal refusal"
    (is (= "/" (main/strip-admin-prefix "/admin")))
    (is (= "/s/abc" (main/strip-admin-prefix "/admin/s/abc")))
    (is (nil? (main/strip-admin-prefix "/")))
    (let [root (.toAbsolutePath (java.nio.file.Paths/get "resources/public" (make-array String 0)))]
      (is (some? (main/static-file root "/css/dao-commerce.css")))
      (is (some? (main/static-file root "/js/datastar.js")))
      (is (nil? (main/static-file root "/../../deps.edn")))))) 

(deftest dao-stream-flow-topology-and-lifecycle-test
  (testing "dao.commerce.flow normalizes, validates, executes via dao.stream.flow, and settles cleanly on close!"
    (let [norm (flow/normalize commerce-flow/commerce-topology)
          ir (:ir norm)]
      (is (= :dao.stream.flow/ok (:dao.stream.flow/outcome norm)))
      (is (= :dao.stream.flow/ok (:dao.stream.flow/outcome (flow/validate-ir ir))))
      (is (= [:commerce/tx-router
              :commerce/space-indexer
              :commerce/jing-materializer
              :commerce/view-catalog
              :commerce/view-orders
              :commerce/view-publications
              :commerce/view-compose]
             (:interpreter-order ir)))
      (is (= #{:commerce/catalog :commerce/inventory :commerce/orders :commerce/baskets
               :commerce/views :commerce/tx-log :commerce/jing-intake :commerce/candidates
               :commerce/manifests :commerce/view-fragments :commerce/view-state}
             (set (keys (:streams ir)))))))

  (testing "store/close! settles all ingress writers and emits complete lifecycle dispositions"
    (let [st (store/create-store {:mode :mem})
          snap (catalog-view/snapshot (:catalog-view st))
          lifecycle (get-in st [:flow :lifecycle])
          close-res (store/close! st)
          {:keys [values]} (lease/drain lifecycle (lease/oldest-cursor lifecycle))]
      (is (= :dao.commerce.catalog-view/product-card
             (get-in snap [:component-refs "highland-country-sourdough" :component/ref])))
      (is (= :dao.stream.flow/ok (:dao.stream.flow/outcome close-res)))
      (is (= 11 (count values)))
      (is (every? #(= :complete (:dao.stream.flow/disposition %)) values)))))

(deftest algebraic-view-composition-laws-test
  (testing ":lww-slot tied-version tombstone precedence, late-assert immunity, and idempotence"
    (let [e1 {:slots {:slot/promo {:t 10 :writer "promo-a" :op :assert
                                   :component {:component/ref :views/promo-10}}}}
          e2 {:slots {:slot/promo {:t 10 :writer "promo-b" :op :retract :component nil}}}
          e3 {:slots {:slot/promo {:t 9  :writer "promo-z" :op :assert
                                   :component {:component/ref :views/promo-old}}}}
          e4 {:inventory {"sourdough" {"seed-1" {:status :ok :delta 12}
                                        "ord-1001" {:status :ok :delta -2}}}}
          order-a (reduce view-algebra/compose-state view-algebra/empty-algebra-state [e1 e2 e3 e4 e4 e1])
          order-b (reduce view-algebra/compose-state view-algebra/empty-algebra-state [e4 e3 e2 e1])
          proj-a (view-algebra/project-view-state order-a 1)
          proj-b (view-algebra/project-view-state order-b 1)]
      (is (= order-a order-b))
      (is (= order-a (view-algebra/compose-state order-a order-a)))
      (is (= :retract (get-in order-a [:slots :slot/promo :op])))
      (is (nil? (get-in proj-a [:slots :slot/promo])))
      (is (= 10 (get-in proj-a [:stock "sourdough"]))) 
      (is (= proj-a proj-b))))

  (testing ":event-sum-map idempotent duplicates and commutative conflict-preserving merge"
    (let [seed {:inventory {"sourdough" {"seed-1" {:status :ok :delta 12}}}}
          d-a  {:inventory {"sourdough" {"inv-7" {:status :ok :delta -2}}}}
          d-b  {:inventory {"sourdough" {"inv-7" {:status :ok :delta -5}}}}
          dup  (reduce view-algebra/compose-state seed [d-a d-a])
          ab   (reduce view-algebra/compose-state seed [d-a d-b])
          ba   (reduce view-algebra/compose-state seed [d-b d-a])
          proj-dup (view-algebra/project-view-state dup 1)
          proj-ab  (view-algebra/project-view-state ab 1)
          proj-ba  (view-algebra/project-view-state ba 1)]
      (is (= 10 (get-in proj-dup [:stock "sourdough"])))
      (is (empty? (:stock-conflicts proj-dup)))
      (is (= ab ba))
      (is (= {:status :conflict :deltas #{-5 -2}}
             (get-in ab [:inventory "sourdough" "inv-7"])))
      (is (= 12 (get-in proj-ab [:stock "sourdough"])))
      (is (= {"sourdough" {"inv-7" #{-5 -2}}} (:stock-conflicts proj-ab)))
      (is (= proj-ab proj-ba))))

  (testing "associativity (a ⊕ b) ⊕ c = a ⊕ (b ⊕ c) across mixed domain fragments"
    (let [a {:products {[100 :slug] {:t 1 :writer "view/catalog" :op :assert :value "loaf"}
                        [100 :available?] {:t 1 :writer "view/catalog" :op :assert :value true}}
             :inventory {"loaf" {"inv-1" {:status :ok :delta 8}}}}
          b {:products {[100 :available?] {:t 2 :writer "view/catalog" :op :assert :value false}}
             :orders {[200 :id] {:t 2 :writer "view/orders" :op :assert :value "FL-1001"}}}
          c {:inventory {"loaf" {"inv-2" {:status :ok :delta -3}}}
             :baskets {[300 :id] {:t 3 :writer "view/orders" :op :assert :value "b-1"}}}
          left  (view-algebra/compose-state (view-algebra/compose-state a b) c)
          right (view-algebra/compose-state a (view-algebra/compose-state b c))]
      (is (= left right))
      (is (= false (get-in left [:products [100 :available?] :value])))
      (is (= 5 (get-in (view-algebra/project-view-state left 1) [:stock "loaf"]))))))

(deftest view-ringbuffer-gap-recovery-and-egress-fault-test
  (testing "P1-1: overrunning the 64-slot :commerce/view-state ringbuffer triggers :dao.stream/gap and drain-egress! adopts recovery cursor"
    (let [st (store/create-store {:mode :mem})
          flow-ctx (:flow st)
          st-streams (:streams st)
          inv-writer (streams/writer-for st-streams :inventory)
          initial-stock (store/stock-for st "highland-country-sourdough")
          overrun-count 75]
      (try
        ;; Append 75 inventory batches and step the flow runtime directly WITHOUT
        ;; draining :view-egress, so the 64-slot ringbuffer evicts past the saved cursor.
        (dotimes [i overrun-count]
          (let [eid (streams/next-eid! st-streams)
                t (streams/next-t! st-streams)]
            (streams/append-tx! inv-writer t
                                [[eid :inventory/slug "highland-country-sourdough" t datom/default-op]
                                 [eid :inventory/delta 1 t datom/default-op]
                                 [eid :inventory/reason (str "overrun-" i) t datom/default-op]])
            (loop [n 0]
              (when (< n 16)
                (let [r (flow/step! @(:runtime flow-ctx))]
                  (reset! (:runtime flow-ctx) (:runtime r))
                  (when (:busy? r)
                    (recur (inc n))))))))

        ;; Now drain via step-store-detailed!: must adopt the gap recovery cursor and
        ;; advance to the newest retained snapshot instead of freezing forever.
        (let [res (store/step-store-detailed! st 999)]
          (is (true? (:changed? res)))
          (is (empty? (:faults res)))
          (is (some #(and (= :commerce/view-state (:dao.stream.flow/stream %))
                          (= :evicted (:dao.stream.flow/reason %)))
                    (:diagnostics res)))
          (is (= (+ initial-stock overrun-count)
                 (store/stock-for st "highland-country-sourdough"))))
        (finally
          (store/close! st)))))

  (testing "P1-1: drain-egress! surfaces unexpected gap on complete-retention egress and transport faults loudly"
    (let [gap-reader (reify
                       stream/IDaoStreamReader
                       (cursor [_ _] {:dao.stream/outcome :dao.stream/ok :dao.stream/cursor 0})
                       (next [_ _] {:dao.stream/outcome :dao.stream/gap :dao.stream/cursor 10}))
          err-reader (reify
                       stream/IDaoStreamReader
                       (cursor [_ _] {:dao.stream/outcome :dao.stream/ok :dao.stream/cursor 0})
                       (next [_ _] {:dao.stream/outcome :dao.stream/transport-error}))
          gap-res (commerce-flow/drain-egress! {:stream :commerce/manifests
                                                :retention :complete
                                                :reader gap-reader
                                                :cursor (atom 0)})
          err-res (commerce-flow/drain-egress! {:stream :commerce/view-state
                                                :retention :evicting-snapshot
                                                :reader err-reader
                                                :cursor (atom 0)})]
      (is (= 1 (count (:faults gap-res))))
      (is (= :dao.stream/gap (:dao.stream.flow/outcome (first (:faults gap-res)))))
      (is (= 1 (count (:faults err-res))))
      (is (= :dao.stream/transport-error (:dao.stream.flow/outcome (first (:faults err-res))))))))

(deftest resumable-pending-close-preserves-storage-test
  (testing "P1-2: ::flow/pending keeps Jing storage open, fences ingress writers, avoids duplicate settlement appends, and closes cleanly on retry"
    (let [st (store/create-store {:mode :mem})
          flow-ctx (:flow st)
          settlement-streams (:settlement-streams flow-ctx)]
      (try
        ;; 1. Initiate close while keeping egress readers open -> ::flow/pending
        (let [res1 (store/close! st {:release-egress-readers? false})]
          (is (= :dao.stream.flow/pending (:dao.stream.flow/outcome res1)))
          (is (false? (:storage-closed? res1)))

          ;; Backing Jing storage MUST still be open and queryable
          (let [pub (store/published-db st)
                slugs (-> (q/q '[:find [?slug ...] :where [_ :product/slug ?slug]]
                               (q/current pub))
                          q/collect)]
            (is (= 7 (count slugs))))

          ;; Ingress writers MUST already be fenced -> writes refused
          (let [w (streams/writer-for (:streams st) :catalog)
                app-res (stream/append! w {:dao.space/transaction {:t 999 :datoms []}})]
            (is (= :dao.stream/closed (:dao.stream/outcome app-res))))
          (is (thrown-with-msg?
                clojure.lang.ExceptionInfo #"Failed to append transaction"
                (store/add-product! st {:name "Post Fence Loaf"
                                        :price-algo "10.0"})))

          ;; Retry while still holding egress readers -> still pending and NO duplicate settlement records
          (let [res2 (store/close! st {:release-egress-readers? false})]
            (is (= :dao.stream.flow/pending (:dao.stream.flow/outcome res2)))
            (is (false? (:storage-closed? res2)))
            (doseq [[_sid s-handle] settlement-streams]
              (let [{:keys [values]} (lease/drain s-handle (lease/oldest-cursor s-handle))]
                (is (= 1 (count values)))))))

        ;; 2. Now release egress readers and resume close! -> :ok and storage closed cleanly
        (let [res3 (store/close! st)
              lifecycle (:lifecycle flow-ctx)
              {:keys [values]} (lease/drain lifecycle (lease/oldest-cursor lifecycle))]
          (is (= :dao.stream.flow/ok (:dao.stream.flow/outcome res3)))
          (is (true? (:storage-closed? res3)))
          (is (= 11 (count values)))
          (is (every? #(= :complete (:dao.stream.flow/disposition %)) values)))
        (finally
          (store/close! st))))))

(deftest flow-diagnostics-budget-and-boundary-write-confinement-test
  (testing "P2-2: domain stream handles are strictly read-only, internal :jing-intake is private, and writer-for refuses missing boundary writers"
    (let [st (store/create-store {:mode :mem})
          st-streams (:streams st)]
      (try
        (is (nil? (:jing-intake st-streams)))
        (doseq [k [:catalog :inventory :orders :baskets]]
          (let [h (get st-streams k)]
            (is (stream/reader? h))
            (is (not (stream/writer? h)))
            (is (stream/writer? (streams/writer-for st-streams k)))))
        (is (thrown-with-msg?
              clojure.lang.ExceptionInfo #"Missing Flow-minted boundary writer"
              (streams/writer-for st-streams :unknown)))

        ;; P2-1: budget exhaustion is surfaced in step-store-detailed! and store/diagnostics
        (let [inv-writer (streams/writer-for st-streams :inventory)
              eid (streams/next-eid! st-streams)
              t (streams/next-t! st-streams)]
          (streams/append-tx! inv-writer t
                              [[eid :inventory/slug "highland-country-sourdough" t datom/default-op]
                               [eid :inventory/delta 2 t datom/default-op]
                               [eid :inventory/reason "budget-probe" t datom/default-op]])
          (let [capped (store/step-store-detailed! st 100 {:max-steps 1})]
            (is (true? (:busy? capped)))
            (is (true? (:budget-exhausted? capped)))
            (is (some #(= :dao.commerce.flow/step-budget-exhausted (:dao.stream.flow/outcome %))
                      (:diagnostics capped)))
            (is (some #(= :dao.commerce.flow/step-budget-exhausted (:dao.stream.flow/outcome %))
                      (:history (store/diagnostics st)))))
          (let [finished (store/step-store-detailed! st 101)]
            (is (false? (:busy? finished)))
            (is (false? (:budget-exhausted? finished)))
            (is (= 14 (store/stock-for st "highland-country-sourdough")))))
        (finally
          (store/close! st))))))

(deftest documented-edn-topology-conformance-test
  (testing "P2-3: docs/design/dao.commerce.md executable EDN topology parses with literal/readers and normalizes/validates identically to commerce-topology"
    (let [doc (slurp "docs/design/dao.commerce.md")
          [_ edn-str] (re-find #"(?s)```edn\n;; dao\.commerce\.flow/v1-topology\n(.*?)```" doc)]
      (is (some? edn-str) "Expected executable EDN topology block in docs/design/dao.commerce.md")
      (let [parsed (edn/read-string {:readers literal/readers} edn-str)
            norm (flow/normalize parsed)
            ir (:ir norm)
            valid (flow/validate-ir ir)
            code-ir (:ir (flow/normalize commerce-flow/commerce-topology))]
        (is (= :dao.stream.flow/ok (:dao.stream.flow/outcome norm)))
        (is (= :dao.stream.flow/ok (:dao.stream.flow/outcome valid)))
        (is (= code-ir ir))))))

(deftest configurable-app-name-and-datom-world-footer-test
  (testing "storefront and admin default to Flourish with Powered by Datom.world link, and honor custom :app-name"
    (let [default-site (main/assemble-site {:store-opts {:mode :mem}})
          custom-site (main/assemble-site {:store-opts {:mode :mem :app-name "Highland Roasters"}})]
      (try
        ;; Default app-name = Flourish
        (let [shop-b (get-in default-site [:shop :boundary])
              admin-b (get-in default-site [:admin :boundary])
              step! (:step! default-site)
              shop-resp (boundary-request! shop-b {:method :get :path "/"})
              admin-resp (boundary-request! admin-b {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (let [shop-html (second @shop-resp)
                admin-html (second @admin-resp)]
            (is (str/includes? shop-html "<title>Flourish — Baked by Generations | Da Lat Online Bakery</title>"))
            (is (str/includes? shop-html "Flourish Online Bakery"))
            (is (str/includes? shop-html "Sign in to Flourish"))
            (is (str/includes? shop-html "alt=\"Flourish — Baked by Generations\""))
            (is (some? (re-find #"Powered by\s+<a href=\"https://datom\.world\" target=\"_blank\" rel=\"noopener noreferrer\"><strong>Datom\.world</strong></a>" shop-html)))
            (is (str/includes? admin-html "<title>Flourish Studio — Merchant Backend</title>"))
            (is (str/includes? admin-html "Flourish Merchant Backend"))
            (is (str/includes? admin-html "publish products or services to the Flourish storefront."))))

        ;; Custom app-name = Highland Roasters
        (let [shop-b (get-in custom-site [:shop :boundary])
              admin-b (get-in custom-site [:admin :boundary])
              step! (:step! custom-site)
              shop-resp (boundary-request! shop-b {:method :get :path "/"})
              admin-resp (boundary-request! admin-b {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (let [shop-html (second @shop-resp)
                admin-html (second @admin-resp)]
            (is (str/includes? shop-html "<title>Highland Roasters — Baked by Generations | Da Lat Online Bakery</title>"))
            (is (str/includes? shop-html "Highland Roasters Online Bakery"))
            (is (str/includes? shop-html "Sign in to Highland Roasters"))
            (is (str/includes? shop-html "alt=\"Highland Roasters — Baked by Generations\""))
            (is (str/includes? shop-html "<strong>Highland Roasters — Baked by Generations</strong>"))
            (is (some? (re-find #"Powered by\s+<a href=\"https://datom\.world\" target=\"_blank\" rel=\"noopener noreferrer\"><strong>Datom\.world</strong></a>" shop-html)))
            (is (not (str/includes? shop-html ">Flourish<")))
            (is (str/includes? admin-html "<title>Highland Roasters Studio — Merchant Backend</title>"))
            (is (str/includes? admin-html "Highland Roasters Merchant Backend"))
            (is (str/includes? admin-html "Highland Roasters Studio"))
            (is (str/includes? admin-html "publish products or services to the Highland Roasters storefront."))))
        (finally
          ((:stop! default-site))
          ((:stop! custom-site)))))))
