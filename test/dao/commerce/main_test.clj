(ns dao.commerce.main-test
  (:require [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.indexer :as indexer]
            [dao.commerce.main :as main]
            [dao.commerce.store :as store]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [dao.space.query :as q]
            [dao.stream.http :as http]))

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

        (testing "admin authorization enforces allowlist when configured"
          (is (store/admin-authorized? st admin-wallet))
          (is (not (store/admin-authorized? st customer-wallet)))
          (is (not (store/admin-authorized? st "not-a-wallet"))))
        (finally
          (store/close! st))))))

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
