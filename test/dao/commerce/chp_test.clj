(ns dao.commerce.chp-test
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.chp :as chp]
            [dao.commerce.chp-sync :as chp-sync]
            [dao.commerce.main :as main]
            [dao.commerce.store :as store]
            [dao.commerce.streams :as streams]
            [dao.commerce.view :as view]
            [dao.commerce.view-algebra :as view-algebra]
            [dao.jing :as jing]
            [dao.star.driver :as driver]
            [dao.stream.http :as http]
            [org.httpkit.server :as kit])
  (:import [java.io ByteArrayInputStream File StringReader]
           [java.nio.charset StandardCharsets]
           [java.nio.file AtomicMoveNotSupportedException Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent CountDownLatch TimeUnit]
           [java.util.concurrent.atomic AtomicBoolean]
           [javax.xml.parsers DocumentBuilderFactory]
           [org.xml.sax InputSource]))

(defn- temp-dir
  [prefix]
  (.toFile (Files/createTempDirectory prefix (make-array FileAttribute 0))))

(defn- delete-tree!
  [^File dir]
  (when (and dir (.exists dir))
    (doseq [^File f (reverse (file-seq dir))]
      (.delete f))))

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

(defn- chp-request!
  "Submit an HTTP request onto `site`'s `:chp` `dao.stream.http` boundary,
   advance the owner loop via `(:step! site)`, and return `{:status :headers :body}`."
  [site {:keys [method path headers body] :or {headers {}}} now-ms]
  (let [resp (boundary-request! (get-in site [:chp :boundary])
                                (cond-> {:method method :path path :headers headers}
                                  (some? body) (assoc :body body)))]
    ((:step! site) now-ms)
    (let [[[status resp-headers] & chunks] @resp
          body-str (apply str (remove #{:end} chunks))]
      {:status status :headers resp-headers :body body-str})))

(defn- extract-token
  [html]
  (second (re-find #"data-token=\"([^\"]+)\"" (str html))))

(defn- auth-headers
  [token origin]
  {"authorization" (str "Bearer " token)
   "x-chp-origin" origin
   "content-type" "application/edn; charset=utf-8"})

;; ---------------------------------------------------------------------------
;; 1. Retry, Causality, Cross-Origin Clock Recovery & 2^53 - 1 Exhaustion
;; ---------------------------------------------------------------------------

(deftest retry-causality-and-clock-exhaustion-test
  (testing "lost reply -> withdrawal -> retry exact envelope does not resurrect; deliberate republication restores"
    (let [st (store/create-store {:mode :mem})
          src-v1 "[:div {:class \"panel\"} [:h2 \"Custom Orders v1\"]]"
          blob-v1 (chp/make-chp-blob src-v1)
          addr-v1 (chp/blob-address blob-v1)]
      (try
        (let [ev-pub (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                                      :tier 1 :clock 5 :origin "admin/a"
                                      :address addr-v1 :observed-prev :view/none})
              ev-wd  (chp/mint-event {:schema-version 1 :view-name "orders" :op :withdraw
                                      :tier 1 :clock 6 :origin "admin/b"
                                      :address :view/none :observed-prev (:id ev-pub)})]
          ;; Initial publish arrives (suppose client lost reply)
          (store/admit-view-event! st ev-pub blob-v1)
          (store/step-store! st 10)
          (is (= addr-v1 (get-in (store/chp-status st) [:views "orders" :address])))

          ;; Operator B withdraws at clock 6
          (store/admit-view-event! st ev-wd nil)
          (store/step-store! st 11)
          (is (nil? (get-in (store/chp-status st) [:views "orders"])))
          (is (= :withdraw (get-in (store/chp-status st) [:view-winners "orders" :op])))

          ;; Client A retries the EXACT retained envelope (clock 5) -> MUST NOT resurrect
          (store/admit-view-event! st ev-pub blob-v1)
          (store/step-store! st 12)
          (is (nil? (get-in (store/chp-status st) [:views "orders"])))
          (is (= (:id ev-wd) (get-in (store/chp-status st) [:view-winners "orders" :id])))

          ;; Deliberate republication mints a fresh causal clock (7) -> restores view
          (let [clk-repub (chp/next-causal-clock 5 (store/chp-clock-floor st))
                ev-repub (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                                          :tier 1 :clock clk-repub :origin "admin/a"
                                          :address addr-v1 :observed-prev (:id ev-wd)})]
            (is (= 7 clk-repub))
            (store/admit-view-event! st ev-repub blob-v1)
            (store/step-store! st 13)
            (is (= addr-v1 (get-in (store/chp-status st) [:views "orders" :address])))
            (is (= (:id ev-repub) (get-in (store/chp-status st) [:view-winners "orders" :id])))))
        (finally
          (store/close! st)))))

  (testing "cross-origin Lamport clock recovery: B(40) -> restart A(4) -> A mints 41+"
    (let [tmp (temp-dir "chp-clock-recovery")
          dht-opts {:dir (.getAbsolutePath tmp) :bind-host "127.0.0.1" :bind-port 0 :peers [] :publish? true}
          blob (chp/make-chp-blob "[:div {:class \"panel\"} [:h2 \"B40\"]]")
          addr (chp/blob-address blob)]
      (try
        (let [st1 (store/create-store {:mode :dht :dht-opts dht-opts})]
          (try
            (let [ev-a4  (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                                          :tier 1 :clock 4 :origin "admin/a"
                                          :address addr :observed-prev :view/none})
                  ev-b40 (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                                          :tier 1 :clock 40 :origin "admin/b"
                                          :address addr :observed-prev (:id ev-a4)})]
              (store/admit-view-event! st1 ev-a4 blob)
              (store/admit-view-event! st1 ev-b40 blob)
              (store/step-store! st1 20)
              (is (= 40 (store/chp-clock-floor st1))))
            (finally
              (store/close! st1))))
        ;; Restart peer and confirm observed clock floor recovers across all origins
        (let [st2 (store/create-store {:mode :dht :dht-opts dht-opts})]
          (try
            (is (= 40 (store/chp-clock-floor st2)))
            (is (= 41 (chp/next-causal-clock 4 (store/chp-clock-floor st2))))
            (finally
              (store/close! st2))))
        (finally
          (delete-tree! tmp)))))

  (testing "clock exhaustion at 2^53 - 1 fails closed without wrapping/resetting, and invalid clocks are rejected"
    (is (= chp/max-clock 9007199254740991))
    (is (thrown-with-msg?
          clojure.lang.ExceptionInfo #"exhausted"
          (chp/next-causal-clock chp/max-clock 0)))
    (is (thrown-with-msg?
          clojure.lang.ExceptionInfo #"exhausted"
          (chp/next-causal-clock 10 chp/max-clock)))
    (doseq [bad [-1 (inc chp/max-clock) "5" nil 1.5]]
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"Invalid"
            (chp/validate-event-body (chp/canonical-event-body
                                       {:schema-version 1 :view-name "orders" :op :withdraw
                                        :tier 1 :clock bad :origin "admin/a"
                                        :address :view/none :observed-prev :view/none})))))))

;; ---------------------------------------------------------------------------
;; 2. CLI Origin Recovery (mint -> disconnect -> edit -> restart CLI -> retry)
;; ---------------------------------------------------------------------------

(deftest cli-origin-recovery-and-idempotent-sync-test
  (testing "CLI retains minted envelope + blob before send; disconnect -> edit -> restart replays exact original envelope then advances clock for new edit"
    (let [tmp (temp-dir "chp-cli-recovery")
          state-file (.getAbsolutePath (File. tmp "sync-state.edn"))
          views-dir (doto (File. tmp "views") (.mkdirs))
          orders-file (File. views-dir "orders.chp")
          src-v1 "[:div {:class \"panel\"} [:h2 \"Orders CLI v1\"]]"
          src-v2 "[:div {:class \"panel\"} [:h2 \"Orders CLI v2\"]]"
          site (main/assemble-site {:store-opts {:mode :mem :chp-auth-token "secret-tok" :chp-auth-origin "admin/cli"}})
          tick (atom 100)
          fail-publish? (atom true)
          sent-envelopes (atom [])
          mock-req (fn [{:keys [method url headers body]}]
                     (let [uri (if (str/includes? url "/admin/chp/status")
                                 "/admin/chp/status"
                                 "/admin/chp/publish")]
                       (if (and (= method :post) @fail-publish?)
                         {:status 503 :body "{:status :disconnected}"}
                         (do
                           (when (= method :post)
                             (swap! sent-envelopes conj (edn/read-string {:readers {}} body)))
                           (chp-request! site {:method method :path uri :headers headers :body body}
                                         (swap! tick + 10))))))] 
      (try
        ;; 1. Write v1 and sync while transport disconnects after mint/save
        (spit orders-file src-v1)
        (let [res1 (chp-sync/sync-views! {:base-url "http://local"
                                          :token "secret-tok"
                                          :origin "admin/cli"
                                          :views-dir (.getAbsolutePath views-dir)
                                          :state-file state-file
                                          :request-fn mock-req})
              saved (chp-sync/load-sync-state state-file)
              retained-ev (get-in saved [:pending "orders" :event])]
          (is (= :failed (:action (first res1))))
          (is (some? retained-ev))
          (is (= (chp/blob-address (chp/make-chp-blob src-v1)) (:address retained-ev)))
          (is (= (:clock retained-ev) (:own-clock saved)))

          ;; 2. Edit the file locally BEFORE restarting CLI and restoring network
          (spit orders-file src-v2)
          (reset! fail-publish? false)

          ;; 3. Restart CLI (fresh sync-views! call reading state-file from disk)
          (let [res2 (chp-sync/sync-views! {:base-url "http://local"
                                            :token "secret-tok"
                                            :origin "admin/cli"
                                            :views-dir (.getAbsolutePath views-dir)
                                            :state-file state-file
                                            :request-fn mock-req})
                [first-sent second-sent] @sent-envelopes]
            ;; First delivery MUST be the exact retained v1 envelope + v1 blob
            (is (= retained-ev (:event first-sent)))
            (is (= src-v1 (get-in first-sent [:blob :chp/source])))
            ;; Second delivery MUST be a fresh event for v2 advancing strictly past retained clock
            (is (= (chp/blob-address (chp/make-chp-blob src-v2)) (get-in second-sent [:event :address])))
            (is (> (get-in second-sent [:event :clock]) (:clock retained-ev)))
            (is (= [:retried :published] (mapv :action res2)))
            (is (empty? (:pending (chp-sync/load-sync-state state-file))))

            ;; 4. Idempotent no-op when re-running sync with unchanged file
            (let [before-count (count @sent-envelopes)
                  res3 (chp-sync/sync-views! {:base-url "http://local"
                                              :token "secret-tok"
                                              :origin "admin/cli"
                                              :views-dir (.getAbsolutePath views-dir)
                                              :state-file state-file
                                              :request-fn mock-req})]
              (is (= [:unchanged] (mapv :action res3)))
              (is (= before-count (count @sent-envelopes))))))
        (finally
          ((:stop! site))
          (delete-tree! tmp)))))

  (testing "Finding #7: corrupt/malformed journal fails closed, orphan temp file is ignored, and concurrent sync-views! serialize cleanly"
    (let [tmp (temp-dir "chp-journal-durability")
          state-file (.getAbsolutePath (File. tmp "sync-state.edn"))
          views-dir (doto (File. tmp "views") (.mkdirs))
          orders-file (File. views-dir "orders.chp")
          site (main/assemble-site {:store-opts {:mode :mem :chp-auth-token "secret-tok" :chp-auth-origin "admin/cli"}})
          tick (atom 200)
          req-lock (Object.)
          mock-req (fn [{:keys [method url headers body]}]
                     (locking req-lock
                       (let [uri (if (str/includes? url "/admin/chp/status")
                                   "/admin/chp/status"
                                   "/admin/chp/publish")]
                         (chp-request! site {:method method :path uri :headers headers :body body}
                                       (swap! tick + 10)))))]
      (try
        ;; Corrupt EDN fails closed
        (spit state-file "{:own-clock 5 :pending {")
        (is (thrown-with-msg?
              clojure.lang.ExceptionInfo #"(?i)corrupt|malformed"
              (chp-sync/load-sync-state state-file)))
        ;; Valid EDN with malformed schema also fails closed
        (spit state-file "{:own-clock -3 :pending []}")
        (is (thrown-with-msg?
              clojure.lang.ExceptionInfo #"(?i)malformed"
              (chp-sync/load-sync-state state-file)))
        ;; Remove corrupt journal and leave an orphan temp file alongside
        (.delete (File. state-file))
        (spit (File. tmp "sync-state.edn.orphan.tmp") "corrupt-temp")
        (is (= {:own-clock 0 :pending {}} (chp-sync/load-sync-state state-file)))

        ;; Two concurrent sync-views! futures serialize via journal lock without clock collision
        (spit orders-file "[:div {:class \"panel\"} [:h2 \"Concurrent v1\"]]")
        (let [f1 (future (chp-sync/sync-views! {:base-url "http://local"
                                                :token "secret-tok"
                                                :origin "admin/cli"
                                                :views-dir (.getAbsolutePath views-dir)
                                                :state-file state-file
                                                :request-fn mock-req}))
              f2 (future (chp-sync/sync-views! {:base-url "http://local"
                                                :token "secret-tok"
                                                :origin "admin/cli"
                                                :views-dir (.getAbsolutePath views-dir)
                                                :state-file state-file
                                                :request-fn mock-req}))
              actions (set (map (comp :action first) [@f1 @f2]))]
          (is (= #{:published :unchanged} actions))
          (is (empty? (:pending (chp-sync/load-sync-state state-file)))))
        (finally
          ((:stop! site))
          (delete-tree! tmp))))))

;; ---------------------------------------------------------------------------
;; 3. Semilattice Convergence & Duplicate-Delivery Storage/Recovery
;; ---------------------------------------------------------------------------

(deftest semilattice-convergence-and-duplicate-delivery-recovery-test
  (testing "whole-event ⊕ fold is commutative, associative, idempotent, and resolves equal-clock ties (:withdraw > :publish > origin > id)"
    (let [b1 (chp/make-chp-blob "[:div \"A\"]")
          b2 (chp/make-chp-blob "[:div \"B\"]")
          ev-t0   (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish :tier 0 :clock 99
                                   :origin "dao.commerce/default" :address (chp/blob-address b1) :observed-prev :view/none})
          ev-a10  (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish :tier 1 :clock 10
                                   :origin "admin/a" :address (chp/blob-address b1) :observed-prev :view/none})
          ev-b10  (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish :tier 1 :clock 10
                                   :origin "admin/b" :address (chp/blob-address b2) :observed-prev :view/none})
          ev-w10  (chp/mint-event {:schema-version 1 :view-name "orders" :op :withdraw :tier 1 :clock 10
                                   :origin "admin/a" :address :view/none :observed-prev :view/none})
          frags (mapv (fn [e] {:view-events {(:view-name e) e}}) [ev-t0 ev-a10 ev-b10 ev-w10])
          fold-all (fn [xs] (reduce view-algebra/compose-state view-algebra/empty-algebra-state xs))
          s1 (fold-all frags)
          s2 (fold-all (reverse frags))
          s3 (fold-all (concat frags frags))]
      ;; Permutation invariance & idempotence
      (is (= s1 s2))
      (is (= s1 s3))
      ;; At equal clock 10, :withdraw beats :publish even though :origin "admin/a" < "admin/b"
      (is (= ev-w10 (get-in s1 [:view-events "orders"])))
      ;; Without :withdraw, equal-clock :publish resolves by canonical origin ("admin/b" > "admin/a")
      (let [pub-only (fold-all (take 3 frags))]
        (is (= ev-b10 (get-in pub-only [:view-events "orders"]))))))

  (testing "duplicate envelope delivered twice before first index pass -> 1 logical audit row, same winner, healthy storage, 0 extra baseline txs on restart"
    (let [tmp (temp-dir "chp-dup-recovery")
          dht-opts {:dir (.getAbsolutePath tmp) :bind-host "127.0.0.1" :bind-port 0 :peers [] :publish? true}
          blob (chp/make-chp-blob "[:div {:class \"panel\"} [:h2 \"Dup Safe\"]]")
          addr (chp/blob-address blob)
          ev (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                              :tier 1 :clock 7 :origin "admin/dup"
                              :address addr :observed-prev :view/none})]
      (try
        (let [st1 (store/create-store {:mode :dht :dht-opts dht-opts})]
          (try
            ;; Deliver the exact same envelope TWICE before stepping the indexer
            (store/admit-view-event! st1 ev blob)
            (store/admit-view-event! st1 ev blob)
            (let [step-res (store/step-store-detailed! st1 50)]
              (is (empty? (:faults step-res)))
              (is (= 1 (count (filter #(= (:id ev) (:id %)) (store/query-view-events st1 "orders")))))
              (is (= (:id ev) (get-in (store/chp-status st1) [:view-winners "orders" :id]))))
            (finally
              (store/close! st1))))

        ;; Restart against durable directory and verify recovery + 0 extra baseline txs
        (let [st2 (store/create-store {:mode :dht :dht-opts dht-opts})]
          (try
            (let [evs (store/query-view-events st2 "orders")
                  t0-evs (filter #(zero? (:tier %)) evs)
                  dup-evs (filter #(= (:id ev) (:id %)) evs)]
              (is (= 1 (count dup-evs)))
              (is (= 1 (count t0-evs)))
              (is (= (:id ev) (get-in (store/chp-status st2) [:view-winners "orders" :id])))
              (is (empty? (:faults (store/diagnostics st2)))))
            (finally
              (store/close! st2))))
        (finally
          (delete-tree! tmp))))))

;; ---------------------------------------------------------------------------
;; 4. Packaged Baselines & Versioned Upgrades
;; ---------------------------------------------------------------------------

(deftest baselines-and-upgrades-test
  (testing "unchanged v1 restart emits 0 new txs; v1 -> v2 upgrades unedited view; v1 -> v2 after :tier 1 withdrawal stays withdrawn"
    (let [tmp (temp-dir "chp-baselines")
          dht-opts {:dir (.getAbsolutePath tmp) :bind-host "127.0.0.1" :bind-port 0 :peers [] :publish? true}
          m-v1 {:version 1
                :views [{:name "orders" :source "[:div {:class \"panel\"} [:h2 \"Orders v1\"]]"}
                        {:name "order-detail" :source "[:div {:class \"panel\"} [:h2 \"Detail v1\"]]"}]}
          m-v2 {:version 2
                :views [{:name "orders" :source "[:div {:class \"panel\"} [:h2 \"Orders v2\"]]"}
                        {:name "order-detail" :source "[:div {:class \"panel\"} [:h2 \"Detail v2\"]]"}]}]
      (try
        ;; 1. Boot with v1
        (let [st1 (store/create-store {:mode :dht :dht-opts dht-opts :chp-defaults-manifest m-v1})]
          (try
            (is (= 2 (count (store/query-all-view-events st1))))
            (finally
              (store/close! st1))))

        ;; 2. Restart with identical v1 -> 0 new view events
        (let [st2 (store/create-store {:mode :dht :dht-opts dht-opts :chp-defaults-manifest m-v1})]
          (try
            (is (= 2 (count (store/query-all-view-events st2))))
            ;; Withdraw "order-detail" at :tier 1
            (let [wd (chp/mint-event {:schema-version 1 :view-name "order-detail" :op :withdraw
                                      :tier 1 :clock 2 :origin "admin/ops"
                                      :address :view/none :observed-prev :view/none})]
              (store/admit-view-event! st2 wd nil)
              (store/step-store! st2 10))
            (finally
              (store/close! st2))))

        ;; 3. Restart with v2 -> unedited "orders" upgrades to v2, withdrawn "order-detail" stays withdrawn!
        (let [st3 (store/create-store {:mode :dht :dht-opts dht-opts :chp-defaults-manifest m-v2})]
          (try
            (let [status (store/chp-status st3)
                  v2-orders-addr (chp/blob-address (chp/make-chp-blob "[:div {:class \"panel\"} [:h2 \"Orders v2\"]]"))]
              (is (= v2-orders-addr (get-in status [:views "orders" :address])))
              (is (nil? (get-in status [:views "order-detail"])))
              (is (= :withdraw (get-in status [:view-winners "order-detail" :op]))))
            (finally
              (store/close! st3))))
        (finally
          (delete-tree! tmp))))))

;; ---------------------------------------------------------------------------
;; 5. Readiness, Late Blobs & Real SSE Projector Output Overflow
;; ---------------------------------------------------------------------------

(deftest readiness-late-blobs-and-sse-overflow-test
  (testing "missing blob renders deterministic view-error-hiccup; same-address republication updates :event-id; withdrawal clears readiness"
    (let [st (store/create-store {:mode :mem})
          missing-blob (chp/make-chp-blob "[:div \"Not Materialized\"]")
          missing-addr (chp/blob-address missing-blob)
          ev-missing (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                                      :tier 1 :clock 10 :origin "admin/remote"
                                      :address missing-addr :observed-prev :view/none})]
      (try
        ;; Append event directly to :views stream WITHOUT materializing blob into dao.jing (simulating late blob)
        (let [st-streams (:streams st)
              eid (streams/next-eid! st-streams)
              t (streams/next-t! st-streams)]
          (streams/append-tx! (streams/writer-for st-streams :views) t (chp/event->datoms eid ev-missing t))
          (store/step-store! st 20))

        (let [snap (catalog-view/snapshot (:catalog-view st))
              prepared (store/prepared-render-env st)
              res (chp/render-view prepared snap "orders" "tok" {:logged-in? true :orders []})]
          ;; Finding #8: render-view must refuse a live mutable render-env
          (is (thrown-with-msg?
                clojure.lang.ExceptionInfo #"immutable prepared-env"
                (chp/render-view (:render-env st) snap "orders" "tok" {:logged-in? true :orders []})))
          (is (= (chp/view-error-hiccup "orders") (:hiccup res)))
          (is (seq (:diagnostics res))))

        ;; Now materialize the blob and sync -> becomes ready
        (jing/materialize! (:jing-store (:indexer st)) missing-blob)
        (store/sync-chp-state! st)
        (let [snap (catalog-view/snapshot (:catalog-view st))
              res (chp/render-view (store/prepared-render-env st) snap "orders" "tok" {:logged-in? true :orders []})]
          (is (= [:div "Not Materialized"] (:hiccup res)))
          (is (empty? (:diagnostics res))))

        ;; Same-address republication updates :event-id in :ready
        (let [ev-same (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                                       :tier 1 :clock 11 :origin "admin/remote"
                                       :address missing-addr :observed-prev (:id ev-missing)})]
          (store/admit-view-event! st ev-same missing-blob)
          (store/step-store! st 21)
          (is (= (:id ev-same) (get-in (store/prepared-render-env st) [:ready "orders" :event-id]))))

        ;; Withdrawal removes view from :ready
        (let [ev-wd (chp/mint-event {:schema-version 1 :view-name "orders" :op :withdraw
                                     :tier 1 :clock 12 :origin "admin/remote"
                                     :address :view/none :observed-prev :view/none})]
          (store/admit-view-event! st ev-wd nil)
          (store/step-store! st 22)
          (is (nil? (get-in (store/prepared-render-env st) [:ready "orders"]))))
        (finally
          (store/close! st)))))

  (testing "R2 Finding #5: public view/shop-project is strictly pure (zero diagnostics mutation on replay), while owner/driver adapter delivers diagnostics"
    (let [st (store/create-store {:mode :mem :chp-bounds {:max-output-bytes 256}})]
      (try
        (let [before-diags (store/chp-diagnostics st)
              sse1 (view/shop-project st "tok-overflow" {:page "orders"
                                                         :auth {:provider "google" :name "Lan" :email "lan@dao.commerce"}})
              sse2 (view/shop-project st "tok-overflow" {:page "orders"
                                                         :auth {:provider "google" :name "Lan" :email "lan@dao.commerce"}})
              after-diags (store/chp-diagnostics st)]
          (is (= sse1 sse2))
          (is (= 1 (count (re-seq #"event: datastar-patch-elements" sse1))))
          (is (str/includes? sse1 "View Temporarily Unavailable"))
          (is (str/includes? sse1 "data-token=\"tok-overflow\""))
          (is (str/ends-with? sse1 "\n\n"))
          (is (<= (chp/utf8-byte-length sse1) 256))
          (is (= before-diags after-diags)))
        (finally
          (store/close! st))))

    ;; Owner/driver adapter delivers render/budget diagnostics to store/chp-diagnostics
    (let [site (main/assemble-site {:store-opts {:mode :mem :chp-bounds {:max-output-bytes 256}}})
          shop-boundary (get-in site [:shop :boundary])
          step! (:step! site)]
      (try
        (let [b1 (boundary-request! shop-boundary {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (let [tok0 (extract-token (second @b1))
                sub1 (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
            (step! 30)
            (let [frame (peek @sub1)
                  diags (store/chp-diagnostics (:store site))]
              (is (<= (chp/utf8-byte-length frame) 256))
              (is (str/includes? frame "View Temporarily Unavailable"))
              (is (some? (extract-token frame)))
              (is (some #(= :output-budget-exhausted (:reason %)) diags)))))
        (finally
          ((:stop! site)))))))

;; ---------------------------------------------------------------------------
;; 6. Trust, Withdrawal Ingress, Action Safety & Foreign Order Object Auth
;; ---------------------------------------------------------------------------

(deftest trust-action-safety-withdrawal-ingress-and-object-auth-test
  (testing "Finding #1: default unconfigured site fails closed (401) and credential-owned origin rejects header+envelope agreement on unowned origin (403)"
    (let [unconfigured (main/assemble-site {:store-opts {:mode :mem}})]
      (try
        ;; Without :chp-auth-token or :chp-principals, even with headers, CHP ingress MUST fail closed (401)
        (is (= 401 (:status (chp-request! unconfigured
                                          {:method :get :path "/admin/chp/status"
                                           :headers (auth-headers "any-tok" "admin/a")}
                                          10))))
        (finally
          ((:stop! unconfigured)))))

    (let [site (main/assemble-site {:store-opts {:mode :mem
                                                 :chp-auth-token "tok-123"
                                                 :chp-auth-origin "admin/real"}})
          blob (chp/make-chp-blob "[:div {:class \"panel\"} [:h2 \"Safe\"]]")
          addr (chp/blob-address blob)]
      (try
        ;; Unauthenticated -> 401
        (is (= 401 (:status (chp-request! site {:method :get :path "/admin/chp/status" :headers {}} 10))))
        ;; Credential-owned origin spoofing: even if X-Chp-Origin AND :origin agree on "admin/other", rejected 403
        (let [ev-unowned (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                                          :tier 1 :clock 5 :origin "admin/other"
                                          :address addr :observed-prev :view/none})
              resp (chp-request! site {:method :post :path "/admin/chp/publish"
                                       :headers (auth-headers "tok-123" "admin/other")
                                       :body (pr-str {:event ev-unowned :blob blob})}
                                 20)]
          (is (= 403 (:status resp)))
          (is (= :origin-not-permitted (:reason (edn/read-string {:readers {}} (:body resp))))))
        ;; Tier 0 spoofing -> 403
        (let [ev-t0 (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                                     :tier 0 :clock 5 :origin "admin/real"
                                     :address addr :observed-prev :view/none})
              resp (chp-request! site {:method :post :path "/admin/chp/publish"
                                       :headers (auth-headers "tok-123" "admin/real")
                                       :body (pr-str {:event ev-t0 :blob blob})}
                                 30)]
          (is (= 403 (:status resp))))
        ;; Valid :withdraw through HTTP without blob -> 200 and withdraws view
        (let [ev-wd (chp/mint-event {:schema-version 1 :view-name "orders" :op :withdraw
                                     :tier 1 :clock 6 :origin "admin/real"
                                     :address :view/none :observed-prev :view/none})
              resp (chp-request! site {:method :post :path "/admin/chp/publish"
                                       :headers (auth-headers "tok-123" "admin/real")
                                       :body (pr-str {:event ev-wd :blob nil})}
                                 40)]
          (is (= 200 (:status resp)))
          (is (nil? (get-in (store/chp-status (:store site)) [:views "orders"]))))
        (finally
          ((:stop! site))))))

  (testing "Finding #3: closed tag/attr allowlist rejects unknown tags, :style, data-* attrs, dynamic non-local :img :src; HTML+JS action encoding round-trips"
    (let [script-tag (str "[" ":scr" "ipt \"alert(1)\"]")
          bad-sources [script-tag
                       "[:iframe {:src \"/images/a.png\"}]"
                       "[:svg [:path {:d \"M0 0\"}]]"
                       "[:form {:action \"/x\"} [:input {:name \"a\"}]]"
                       "[:div {:style {:color \"red\"}} \"x\"]"
                       "[:div {:onclick \"alert(1)\"} \"x\"]"
                       "[:div {\"data-on:click\" \"alert(1)\"} \"x\"]"
                       "[:div {:data-init \"alert(1)\"} \"x\"]"
                       "[:div {:data-signals \"{a:1}\"} \"x\"]"
                       "[:div {:src \"/images/a.png\"} \"x\"]"
                       "[:img {:src \"javascript:alert(1)\"}]"
                       "[:img {:src \"https://evil.test/a.png\"}]"
                       "[:a {:href \"https://evil.test\"} \"x\"]"
                       "[:div [:chp/call :eval \"(+ 1 1)\"]]"
                       "[:chp/action {:act :admin-delete :id \"1\"} \"Delete\"]"
                       "[:chp/route {:to :admin-orders} \"Sneak\"]"]]
      (doseq [bad-src bad-sources]
        (is (thrown? clojure.lang.ExceptionInfo
                     (chp/compile-template "orders" bad-src))
            (str "Expected rejection for: " bad-src))))

    ;; Dynamic non-local :img :src evaluated from ctx must also be rejected at render time
    (let [compiled (chp/compile-template "orders" "[:img {:src [:chp/get :avatar]}]")]
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"Disallowed :img :src URL"
            (chp/eval-template compiled "tok" {:avatar "https://evil.test/x.png"} {}))))

    ;; Safe JS+HTML encoding for quotes, backslashes, angle brackets, and HTML entities round-trips
    (let [evil-arg (str "FL-1'\"\\<" "scr" "ipt>&quot;")
          attrs (chp/lower-action-attrs "" "tok-1" "order" evil-arg)
          click (get attrs "data-on:click")
          html (chp/render-hiccup-bounded [:button attrs "View"] 4096)
          [_ html-attr] (re-find #"data-on:click=\"([^\"]+)\"" html)
          unescaped-attr (-> html-attr
                             (str/replace "&quot;" "\"")
                             (str/replace "&#39;" "'")
                             (str/replace "&lt;" "<")
                             (str/replace "&gt;" ">")
                             (str/replace "&amp;" "&"))
          [_ js-arg-lit] (re-find #"\$arg='((?:[^'\\]|\\.)*)'" unescaped-attr)]
      (is (not (str/includes? click (str "<" "scr" "ipt>"))))
      (is (str/includes? click "\\'"))
      (is (str/includes? click "\\\\"))
      (is (str/includes? click "\\u003c"))
      ;; Single-pass decode of the JS single-quoted string literal and verify exact round-trip
      (let [decoded-js (str/replace js-arg-lit
                                    #"\\u([0-9a-fA-F]{4})|\\(.)"
                                    (fn [[_ hex ch]]
                                      (if hex
                                        (str (char (Integer/parseInt hex 16)))
                                        ch)))]
        (is (= evil-arg decoded-js)))))

  (testing "Finding #6: foreign customer :order ID is refused at action consumption; session state never enters :page \"order\" or :selected"
    (let [stub-verifier (fn [provider tok]
                          (case tok
                            "tok-alice" {:provider provider :name "Alice" :email "alice@dao.commerce"}
                            "tok-bob"   {:provider provider :name "Bob"   :email "bob@dao.commerce"}
                            (throw (ex-info "bad" {:reason "bad"}))))
          site (main/assemble-site {:store-opts {:mode :mem}
                                    :oauth-verifier stub-verifier})
          shop-boundary (get-in site [:shop :boundary])
          shop-driver (get-in site [:shop :driver])
          step! (:step! site)]
      (try
        ;; Alice places an order (FL-1001)
        (let [oid (store/buy-order! (:store site) {:wallet nil
                                                   :auth {:provider "google" :name "Alice" :email "alice@dao.commerce"}
                                                   :cart {"highland-country-sourdough" 1}
                                                   :now-ms 1700000001000})]
          (is (= "FL-1001" oid))
          ;; Bob logs in via real storefront session and attempts to view Alice's FL-1001 via POST /k/<token>
          (let [b1 (boundary-request! shop-boundary {:method :get :path "/"})]
            (step! 10)
            (step! 20)
            (let [tok0 (extract-token (second @b1))
                  sub1 (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
              (step! 30)
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                                :body (json/write-str {:act "social-login"
                                                                       :provider "google"
                                                                       :accessToken "tok-bob"})})
              (step! 40)
              (step! 50)
              (let [tok1 (extract-token (peek @sub1))]
                (boundary-request! shop-boundary {:method :post :path (str "/k/" tok1)
                                                  :body (json/write-str {:act "order" :arg oid})})
                (step! 60)
                (step! 70)
                (let [frame (peek @sub1)
                      lineage (first (driver/sessions shop-driver))
                      latest-state (driver/latest shop-driver lineage)]
                  (is (str/includes? frame "Order not found."))
                  (is (not (str/includes? frame "Order FL-1001")))
                  (is (not (str/includes? frame "Alice")))
                  ;; Session state MUST NOT have entered "order" page or stored foreign :selected ID
                  (is (not= "order" (:page latest-state)))
                  (is (nil? (:selected latest-state))))))))
        (finally
          ((:stop! site)))))))

;; ---------------------------------------------------------------------------
;; 7. Findings #2, #4, #5, #9, #10: Bounds, Cache Keying, Hash Algorithm, Owner-Turn Boundary & Feature Flag
;; ---------------------------------------------------------------------------

(deftest bounds-cache-hash-boundary-and-feature-flag-test
  (testing "Finding #4: identical blob bound to both \"orders\" and \"order-detail\" caches separately by [abi view-name addr] in both orders"
    (let [shared-src "[:div {:class \"panel\"} [:chp/route {:to :catalog} \"Back\"]]"
          blob (chp/make-chp-blob shared-src)
          addr (chp/blob-address blob)]
      (doseq [order [["orders" "order-detail"] ["order-detail" "orders"]]]
        (let [st (store/create-store {:mode :mem})]
          (try
            (doseq [[idx vn] (map-indexed vector order)]
              (let [ev (chp/mint-event {:schema-version 1 :view-name vn :op :publish
                                        :tier 1 :clock (+ 50 idx) :origin "admin/test"
                                        :address addr :observed-prev :view/none})]
                (store/admit-view-event! st ev blob)
                (store/step-store! st (+ 50 idx))))
            (let [lru-keys (set (keys (:entries @(:lru (:render-env st)))))]
              (is (contains? lru-keys [chp/execution-abi "orders" addr]))
              (is (contains? lru-keys [chp/execution-abi "order-detail" addr]))
              (let [snap (catalog-view/snapshot (:catalog-view st))
                    prepared (store/prepared-render-env st)
                    r1 (chp/render-view prepared snap "orders" "tok" {:logged-in? true :orders []})
                    r2 (chp/render-view prepared snap "order-detail" "tok" {:logged-in? true :order nil})]
                (is (empty? (:diagnostics r1)))
                (is (empty? (:diagnostics r2)))))
            (finally
              (store/close! st)))))))

  (testing "Finding #5: bounded InputStream read, deep EDN, :str expansion bomb, and exact UTF-8 byte accounting"
    ;; Exact UTF-8 byte length (Đ=2, à=2, sp=1, L=1, ạ=3, t=1, sp=1, 🥖=4 => 15 bytes vs 9 UTF-16 code units)
    (is (= 15 (chp/utf8-byte-length "Đà Lạt 🥖")))

    ;; Bounded InputStream stops at limit without unbounded slurp
    (let [payload (.getBytes (apply str (repeat 200 "a")) StandardCharsets/UTF_8)]
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"max-body-bytes"
            (chp/read-body-bounded (ByteArrayInputStream. payload) 64)))
      (is (= 10 (count (chp/read-body-bounded (ByteArrayInputStream. (.getBytes "0123456789" StandardCharsets/UTF_8)) 10)))))

    ;; Deeply nested EDN rejected during single-grammar bounded parsing
    (let [deep-edn (str (apply str (repeat 40 "[")) "1" (apply str (repeat 40 "]")))]
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"nesting depth"
            (chp/compile-template "orders" deep-edn))))

    ;; :str expansion bomb aborts cleanly under :max-output-bytes before unbounded allocation
    (let [bomb-src "[:div [:chp/call :str [:chp/get :big] [:chp/get :big] [:chp/get :big]]]"
          compiled (chp/compile-template "orders" bomb-src)
          big (apply str (repeat 200 "x"))]
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"max-output-bytes"
            (chp/eval-template compiled "tok" {:big big} {:max-output-bytes 300})))))

  (testing "Finding #9: validate-event rejects non-default :sha256 address even though jing/segment-matches? returns true"
    (let [body (chp/canonical-event-body {:schema-version 1 :view-name "orders" :op :withdraw
                                          :tier 1 :clock 5 :origin "admin/a"
                                          :address :view/none :observed-prev :view/none})
          sha-id (jing/segment-key body {:algorithm :sha256})
          blake-id (jing/segment-key body)]
      (is (true? (jing/segment-matches? sha-id body)))
      (is (not= sha-id blake-id))
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"canonical"
            (chp/validate-event (assoc body :id sha-id))))
      (is (some? (chp/validate-event (assoc body :id blake-id))))))

  (testing "Finding #2: owner-turn CHP boundary serializes overlapping requests, tolerates client disconnect on :head!, and fences/drains on stop!"
    (let [site (main/assemble-site {:store-opts {:mode :mem :chp-auth-token "tok-drain" :chp-auth-origin "admin/a"}})
          chp-boundary (get-in site [:chp :boundary])
          b1 (chp/make-chp-blob "[:div {:class \"panel\"} [:h2 \"Turn 1\"]]")
          b2 (chp/make-chp-blob "[:div {:class \"panel\"} [:h2 \"Turn 2\"]]")
          ev1 (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish :tier 1 :clock 10 :origin "admin/a"
                               :address (chp/blob-address b1) :observed-prev :view/none})
          ev2 (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish :tier 1 :clock 11 :origin "admin/a"
                               :address (chp/blob-address b2) :observed-prev (:id ev1)})
          ;; Queue two overlapping requests on the boundary before stepping
          r1 (boundary-request! chp-boundary {:method :post :path "/admin/chp/publish"
                                              :headers (auth-headers "tok-drain" "admin/a")
                                              :body (pr-str {:event ev1 :blob b1})})
          ;; Second request simulates a client that disconnects on :head! (returns false)
          disconnect-seen (atom false)
          _ (http/accept! chp-boundary
                          {:method :post :path "/admin/chp/publish"
                           :headers (auth-headers "tok-drain" "admin/a")
                           :body (pr-str {:event ev2 :blob b2})}
                          {:head! (fn [_ _] (reset! disconnect-seen true) false)
                           :write! (fn [_] false)
                           :end! (fn [] false)
                           :close! (fn [] nil)})]
      ;; Single owner step serializes both admissions; ev2 persists even though its client disconnected
      ((:step! site) 100)
      (is (= 200 (get-in @r1 [0 0])))
      (is (true? @disconnect-seen))
      (is (= (chp/blob-address b2) (get-in (store/chp-status (:store site)) [:views "orders" :address])))

      ;; Queue a request right before stop! -> stop! fences with 503, drains, and stops boundary cleanly
      (let [r3 (boundary-request! chp-boundary {:method :post :path "/admin/chp/publish"
                                                :headers (auth-headers "tok-drain" "admin/a")
                                                :body "{}"})]
        ((:stop! site))
        (is (true? @(get-in site [:chp :fenced?])))
        (is (= 503 (get-in @r3 [0 0]))))))

  (testing "Finding #10 & cache/restart parity: warm vs evicted HTML identical; :chp-enabled? false cleanly retains legacy projection"
    (let [st (store/create-store {:mode :mem :chp-max-cache-entries 2})
          ctx {:logged-in? true
               :identity-label "Google · Lan"
               :orders [{:id "FL-1001" :delivery-area "Da Lat" :delivery-address "1 Pine Rd"
                         :total-microalgo 12000000 :status "paid"}]}]
      (try
        (let [snap (catalog-view/snapshot (:catalog-view st))
              warm-html (view/render-hiccup (:hiccup (chp/render-view (store/prepared-render-env st) snap "orders" "tok-1" ctx)))
              ;; Evict LRU cache and re-sync from dao.jing
              _ (reset! (:lru (:render-env st)) {:order [] :entries {}})
              _ (reset! (:ready (:render-env st)) {})
              _ (store/sync-chp-state! st)
              evicted-html (view/render-hiccup (:hiccup (chp/render-view (store/prepared-render-env st) snap "orders" "tok-1" ctx)))]
          (is (= warm-html evicted-html)))
        (finally
          (store/close! st))))

    ;; With :chp-enabled? false, storefront still renders orders via legacy Hiccup fallback
    (let [st-legacy (store/create-store {:mode :mem :chp-enabled? false})]
      (try
        (let [sse (view/shop-project st-legacy "tok-legacy"
                                     {:page "orders"
                                      :auth {:provider "google" :name "Lan" :email "lan@dao.commerce"}})]
          (is (str/includes? sse "Order History"))
          (is (not (str/includes? sse "View Temporarily Unavailable"))))
        (finally
          (store/close! st-legacy))))))

;; ---------------------------------------------------------------------------
;; 8. Round 2 Architect Findings Regression Suite (All 7 Remaining Findings)
;; ---------------------------------------------------------------------------

(defn- parse-xml-doc
  [html-fragment]
  (let [dbf (doto (DocumentBuilderFactory/newInstance)
              (.setFeature "http://apache.org/xml/features/disallow-doctype-decl" true))
        db (.newDocumentBuilder dbf)]
    (.parse db (InputSource. (StringReader. html-fragment)))))

(deftest round-2-architect-findings-regression-test
  (testing "R2 #1 (High): literal template text, dynamic :chp/get, and :chp/call :str share one HTML escaping boundary without double-encoding; parsed DOM has zero injected elements/attributes"
    ;; :esc helper removed so templates cannot double-encode
    (is (thrown-with-msg?
          clojure.lang.ExceptionInfo #"Disallowed helper"
          (chp/compile-template "orders" "[:div [:chp/call :esc \"a&b\"]]")))

    (let [lit-attack "<img src=x onerror=alert(1)><b>lit</b> & \"q\""
          dyn-attack "<em>dyn</em> & 'sq'"
          src (pr-str [:div {:class "panel"}
                       [:p lit-attack]
                       [:p [:chp/get :msg]]
                       [:p [:chp/call :str lit-attack " | " [:chp/get :msg]]]])
          compiled (chp/compile-template "orders" src)
          hiccup (chp/eval-template compiled "tok" {:msg dyn-attack} {})
          html (chp/render-hiccup-bounded hiccup 8192)
          doc (parse-xml-doc html)
          root (.getDocumentElement doc)
          ps (.getElementsByTagName root "p")]
      ;; Strict DOM check: only the 3 <p> elements exist — ZERO <img>, <b>, <em>, or extra attrs
      (is (= "div" (.getTagName root)))
      (is (= 3 (.getLength ps)))
      (is (= 0 (.getLength (.getElementsByTagName root "img"))))
      (is (= 0 (.getLength (.getElementsByTagName root "b"))))
      (is (= 0 (.getLength (.getElementsByTagName root "em"))))
      ;; Each <p> has ONLY a single #text node whose unescaped text matches verbatim (zero double-encoding!)
      (is (= lit-attack (.getTextContent (.item ps 0))))
      (is (= dyn-attack (.getTextContent (.item ps 1))))
      (is (= (str lit-attack " | " dyn-attack) (.getTextContent (.item ps 2))))))

  (testing "R2 #2 (High): client-forged :order-selected or :auth-verified via POST /k/<token> cannot alter parked VM state, while authorized owner effect succeeds"
    (let [stub-verifier (fn [provider tok]
                          (case tok
                            "tok-alice" {:provider provider :name "Alice" :email "alice@dao.commerce"}
                            "tok-bob"   {:provider provider :name "Bob"   :email "bob@dao.commerce"}
                            (throw (ex-info "bad" {:reason "bad"}))))
          site (main/assemble-site {:store-opts {:mode :mem}
                                    :oauth-verifier stub-verifier})
          shop-boundary (get-in site [:shop :boundary])
          shop-driver (get-in site [:shop :driver])
          step! (:step! site)]
      (try
        ;; Alice places order FL-1001
        (let [oid (store/buy-order! (:store site) {:wallet nil
                                                   :auth {:provider "google" :name "Alice" :email "alice@dao.commerce"}
                                                   :cart {"highland-country-sourdough" 1}
                                                   :now-ms 1700000001000})]
          ;; 1. Bob logs in and tries to forge {:order-selected "FL-1001"} AND {:auth-verified ...} directly via POST /k/<token>
          (let [b1 (boundary-request! shop-boundary {:method :get :path "/"})]
            (step! 10)
            (step! 20)
            (let [tok0 (extract-token (second @b1))
                  sub1 (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
              (step! 30)
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                                :body (json/write-str {:act "social-login"
                                                                       :provider "google"
                                                                       :accessToken "tok-bob"})})
              (step! 40)
              (step! 50)
              (let [tok1 (extract-token (peek @sub1))
                    bob-lineage (first (driver/sessions shop-driver))]
                ;; Forged :order-selected without going through owner effect
                (boundary-request! shop-boundary {:method :post :path (str "/k/" tok1)
                                                  :body (json/write-str {:order-selected oid})})
                (step! 60)
                (let [tok2 (extract-token (peek @sub1))
                      model-after-order-forge (:model (driver/latest shop-driver bob-lineage))]
                  (is (not= "order" (:page model-after-order-forge)))
                  (is (nil? (:selected model-after-order-forge)))
                  ;; Forged :auth-verified trying to escalate to admin
                  (boundary-request! shop-boundary {:method :post :path (str "/k/" tok2)
                                                    :body (json/write-str {:auth-verified {:provider "google"
                                                                                           :name "Fake Admin"
                                                                                           :email "admin@dao.commerce"}})})
                  (step! 70)
                  (let [model-after-auth-forge (:model (driver/latest shop-driver bob-lineage))]
                    (is (= "bob@dao.commerce" (get-in model-after-auth-forge [:auth :email]))))))))

          ;; 2. Positive authorized-order test: Alice legitimately selects her own FL-1001
          (let [b2 (boundary-request! shop-boundary {:method :get :path "/"})]
            (step! 80)
            (step! 90)
            (let [tok0 (extract-token (second @b2))
                  sub2 (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
              (step! 100)
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                                :body (json/write-str {:act "social-login"
                                                                       :provider "google"
                                                                       :accessToken "tok-alice"})})
              (step! 110)
              (step! 120)
              (let [tok1 (extract-token (peek @sub2))]
                (boundary-request! shop-boundary {:method :post :path (str "/k/" tok1)
                                                  :body (json/write-str {:act "order" :arg oid})})
                (step! 130)
                (step! 140)
                (let [frame (peek @sub2)]
                  (is (str/includes? frame "Order FL-1001"))
                  (is (str/includes? frame "← Back to Order History")))))))
        (finally
          ((:stop! site))))))

  (testing "R2 #3 (High): production start! shutdown with deliberately delayed owner step never overlaps stepping and storage close"
    (let [in-step? (AtomicBoolean. false)
          overlap-detected? (AtomicBoolean. false)
          entered-delayed-step (CountDownLatch. 1)
          step-thread (atom nil)
          close-thread (atom nil)
          order-log (atom [])
          delayed-once? (AtomicBoolean. false)
          orig-assemble main/assemble-site
          orig-close store/close!]
      (with-redefs [kit/run-server (fn [_ _] ::mock-http-server)
                    kit/server-port (fn [_] 0)
                    kit/server-stop! (fn [_ _] (swap! order-log conj :server-stop))
                    main/assemble-site
                    (fn [opts]
                      (let [site (orig-assemble opts)
                            orig-step (:step! site)]
                        (assoc site
                               :step! (fn [now-ms]
                                        (reset! step-thread (Thread/currentThread))
                                        (.set in-step? true)
                                        (try
                                          (when (.compareAndSet delayed-once? false true)
                                            (.countDown entered-delayed-step)
                                            (Thread/sleep 250))
                                          (orig-step now-ms)
                                          (finally
                                            (.set in-step? false)))))))
                    store/close!
                    (fn [st]
                      (reset! close-thread (Thread/currentThread))
                      (swap! order-log conj :store-close)
                      (when (.get in-step?)
                        (.set overlap-detected? true))
                      (orig-close st))]
        (let [srv (main/start! {:port 0 :host "127.0.0.1" :store-opts {:mode :mem} :timing {:tick-ms 10}})]
          (try
            (is (.await entered-delayed-step 2 TimeUnit/SECONDS))
            ;; Call stop! while the owner thread is actively inside the 250ms delayed step
            ((:stop! srv))
            (is (false? (.get overlap-detected?)))
            (is (some? @step-thread))
            (is (= @step-thread @close-thread))
            (is (= (:owner-thread srv) @close-thread))
            (is (= [:store-close :server-stop] @order-log))
            (finally
              ((:stop! srv))))))))

  (testing "R2 #4 (Medium): non-scalar text/helper args rejected before stringification, streaming escape bomb aborts, and SSE frame stays <= caller limit"
    ;; Non-scalar value rejected before (str v) allocation
    (let [c-get (chp/compile-template "orders" "[:div [:chp/get :bad]]")
          c-str (chp/compile-template "orders" "[:div [:chp/call :str [:chp/get :bad]]]")
          c-blank (chp/compile-template "orders" "[:div [:chp/if [:chp/call :blank? [:chp/get :bad]] \"y\" \"n\"]]")]
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"non-scalar"
            (chp/eval-template c-get "tok" {:bad {:big (vec (range 100))}} {})))
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"scalar"
            (chp/eval-template c-str "tok" {:bad {:big [1 2 3]}} {})))
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"string or nil"
            (chp/eval-template c-blank "tok" {:bad {:big [1 2 3]}} {}))))

    ;; Escaping expansion bomb (100 '&' = 100 raw bytes -> 500 escaped bytes) aborts under 200-byte budget
    (let [compiled (chp/compile-template "orders" "[:div [:chp/get :amps]]")
          amps (apply str (repeat 100 "&"))]
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"max-output-bytes"
            (chp/eval-template compiled "tok" {:amps amps} {:max-output-bytes 200}))))

    ;; SSE frame below min-sse-frame-bytes fails closed; overflow fallback stays strictly <= caller limit
    (is (thrown-with-msg?
          clojure.lang.ExceptionInfo #"minimum supported"
          (chp/render-sse-patch-bounded [:div "hi"] (dec chp/min-sse-frame-bytes) [:div "err"] "tok-1")))
    (let [big-hiccup [:div (apply str (repeat 500 "x"))]
          big-fallback [:div {:class "panel"} [:p (apply str (repeat 200 "y"))]]
          res (chp/render-sse-patch-bounded big-hiccup 256 big-fallback "tok-compact-1")]
      (is (true? (:overflow? res)))
      (is (<= (chp/utf8-byte-length (:sse res)) 256))
      (is (str/includes? (:sse res) "View Temporarily Unavailable"))
      (is (str/includes? (:sse res) "data-token=\"tok-compact-1\""))))

  (testing "R2 #6 (Medium): journal fails closed when ATOMIC_MOVE is unsupported and rejects malformed pending entries"
    (let [tmp (temp-dir "chp-r2-journal")
          state-file (.getAbsolutePath (File. tmp "sync-state.edn"))
          blob (chp/make-chp-blob "[:div \"ok\"]")
          addr (chp/blob-address blob)
          good-ev (chp/mint-event {:schema-version 1 :view-name "orders" :op :publish
                                   :tier 1 :clock 3 :origin "admin/cli"
                                   :address addr :observed-prev :view/none})]
      (try
        ;; Persist initial valid journal
        (chp-sync/save-sync-state! state-file {:own-clock 3 :pending {"orders" {:event good-ev :blob blob}}})
        (is (= 3 (:own-clock (chp-sync/load-sync-state state-file))))

        ;; Simulate filesystem rejecting ATOMIC_MOVE -> must fail closed, clean tmp, and leave old journal intact
        (with-redefs [chp-sync/atomic-move! (fn [_ _] (throw (AtomicMoveNotSupportedException. "src" "dst" "unsupported")))]
          (is (thrown-with-msg?
                clojure.lang.ExceptionInfo #"Atomic move unsupported"
                (chp-sync/save-sync-state! state-file {:own-clock 4 :pending {}}))))
        (is (= 3 (:own-clock (chp-sync/load-sync-state state-file))))
        (is (empty? (filter #(str/ends-with? (.getName ^File %) ".tmp") (.listFiles tmp))))

        ;; Malformed pending entries fail closed in load-sync-state
        (let [bad-states
              [;; View key does not match event :view-name
               {:own-clock 3 :pending {"order-detail" {:event good-ev :blob blob}}}
               ;; Publish blob does not match event :address
               {:own-clock 3 :pending {"orders" {:event good-ev :blob (chp/make-chp-blob "[:div \"wrong\"]")}}}
               ;; Forged event :id
               {:own-clock 3 :pending {"orders" {:event (assoc good-ev :id :segment/blake3-deadbeef) :blob blob}}}
               ;; Pending clock exceeds :own-clock
               {:own-clock 1 :pending {"orders" {:event good-ev :blob blob}}}
               ;; Withdraw event with non-nil blob
               (let [wd (chp/mint-event {:schema-version 1 :view-name "orders" :op :withdraw
                                         :tier 1 :clock 4 :origin "admin/cli"
                                         :address :view/none :observed-prev :view/none})]
                 {:own-clock 4 :pending {"orders" {:event wd :blob blob}}})]]
          (doseq [bs bad-states]
            (spit state-file (pr-str bs))
            (is (thrown-with-msg?
                  clojure.lang.ExceptionInfo #"(?i)malformed|corrupt"
                  (chp-sync/load-sync-state state-file)))))
        (finally
          (delete-tree! tmp)))))

  (testing "R2 #7 (Medium): sync-views! withdrawal does not re-publish a different local .chp file in the same invocation"
    (let [tmp (temp-dir "chp-r2-withdraw")
          state-file (.getAbsolutePath (File. tmp "sync-state.edn"))
          views-dir (doto (File. tmp "views") (.mkdirs))
          orders-file (File. views-dir "orders.chp")
          site (main/assemble-site {:store-opts {:mode :mem :chp-auth-token "tok-w" :chp-auth-origin "admin/cli"}})
          tick (atom 300)
          mock-req (fn [{:keys [method url headers body]}]
                     (let [uri (if (str/includes? url "/admin/chp/status")
                                 "/admin/chp/status"
                                 "/admin/chp/publish")]
                       (chp-request! site {:method method :path uri :headers headers :body body}
                                     (swap! tick + 10))))]
      (try
        ;; 1. Publish orders v1
        (spit orders-file "[:div {:class \"panel\"} [:h2 \"Orders v1\"]]")
        (chp-sync/sync-views! {:base-url "http://local" :token "tok-w" :origin "admin/cli"
                               :views-dir (.getAbsolutePath views-dir) :state-file state-file
                               :request-fn mock-req})
        (is (= :publish (get-in (store/chp-status (:store site)) [:view-winners "orders" :op])))

        ;; 2. Edit local orders.chp to a DIFFERENT revision v2, then withdraw "orders"
        (spit orders-file "[:div {:class \"panel\"} [:h2 \"Orders v2 local\"]]")
        (let [res (chp-sync/sync-views! {:base-url "http://local" :token "tok-w" :origin "admin/cli"
                                         :views-dir (.getAbsolutePath views-dir) :state-file state-file
                                         :withdraw-views ["orders"]
                                         :request-fn mock-req})
              status (store/chp-status (:store site))]
          (is (= [{:view-name "orders" :action :withdrawn}] (mapv #(select-keys % [:view-name :action]) res)))
          (is (nil? (get-in status [:views "orders"])))
          (is (= :withdraw (get-in status [:view-winners "orders" :op]))))
        (finally
          ((:stop! site))
          (delete-tree! tmp))))))

;; ---------------------------------------------------------------------------
;; 9. Round 3 Architect CHP Findings Regression Suite (R3 #2 & #3)
;; ---------------------------------------------------------------------------

(deftest round-3-architect-findings-regression-test
  (testing "R3 #2 (Medium): typed :chp/action rejects collection-valued order ID before stringification and aborts oversized string order ID incrementally within budget"
    (let [compiled (chp/compile-template
                     "orders"
                     "[:div [:chp/action {:act :order :order-id [:chp/get :oid]} \"View\"]]")]
      ;; Collection-valued order ID rejected by schema type check before (str ...)
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"requires a string :order-id"
            (chp/eval-template compiled "tok" {:oid {:nested (vec (range 100))}} {})))
      ;; Oversized string-valued order ID aborts incrementally under max-output-bytes
      (let [huge-oid (apply str (repeat 200 "<"))]
        (is (thrown-with-msg?
              clojure.lang.ExceptionInfo #"max-output-bytes"
              (chp/eval-template compiled "tok" {:oid huge-oid} {:max-output-bytes 200}))))))

  (testing "R3 #3 (Medium): compact overflow SSE patch preserves data-token so the browser can still post subsequent actions to the parked session"
    (let [site (main/assemble-site {:store-opts {:mode :mem :chp-bounds {:max-output-bytes 256}}})
          shop-boundary (get-in site [:shop :boundary])
          shop-driver (get-in site [:shop :driver])
          step! (:step! site)]
      (try
        (let [b1 (boundary-request! shop-boundary {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (let [tok0 (extract-token (second @b1))
                sub1 (boundary-request! shop-boundary {:method :get :path (str "/s/" tok0)})]
            (step! 30)
            (let [overflow-frame (peek @sub1)
                  tok-from-compact (extract-token overflow-frame)]
              (is (<= (chp/utf8-byte-length overflow-frame) 256))
              (is (str/includes? overflow-frame "View Temporarily Unavailable"))
              (is (some? tok-from-compact))
              ;; Use the token extracted from the compact overflow patch to post a subsequent ordinary action
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok-from-compact)
                                                :body (json/write-str {:act "nav" :arg "cart"})})
              (step! 40)
              (let [lineage (first (driver/sessions shop-driver))
                    latest-model (:model (driver/latest shop-driver lineage))
                    next-frame (peek @sub1)]
                (is (= "cart" (:page latest-model)))
                (is (<= (chp/utf8-byte-length next-frame) 256))
                (is (some? (extract-token next-frame)))))))
        (finally
          ((:stop! site)))))))

;; ---------------------------------------------------------------------------
;; 10. Phase 2a: Storefront Views (`catalog`, `item-detail`, `cart`) in dao.jing
;; ---------------------------------------------------------------------------

(deftest storefront-chp-views-extraction-test
  (testing "all 8 storefront and admin .chp views materialize in dao.jing at boot and render with zero diagnostics"
    (let [st (store/create-store {:mode :mem})]
      (try
        (let [status (store/chp-status st)
              active-views (set (keys (:views status)))]
          (is (= #{"catalog" "item-detail" "cart" "orders" "order-detail"
                   "admin-orders" "admin-products" "admin-add-product"}
                 active-views))
          (doseq [vn ["catalog" "item-detail" "cart" "orders" "order-detail"
                      "admin-orders" "admin-products" "admin-add-product"]]
            (let [addr (get-in status [:views vn :address])
                  blob (jing/get (:jing-store (:indexer st)) addr ::missing)]
              (is (jing/segment-address? addr))
              (is (map? blob))
              (is (string? (:chp/source blob)))))

          ;; Catalog renders via .chp with host-lowered :chp/input search box and product cards
          (let [cat-res (view/shop-body-hiccup-detailed st "tok-cat" {:page "catalog" :cart {}})
                cat-html (view/render-hiccup (:hiccup cat-res))]
            (is (empty? (:diagnostics cat-res)))
            (is (str/includes? cat-html "data-bind:q=\"\""))
            (is (str/includes? cat-html "evt.key==='Enter'"))
            (is (str/includes? cat-html "Highland Country Sourdough"))
            (is (str/includes? cat-html "$act='category'; $arg=''")))

          ;; Item detail renders via .chp
          (let [item-res (view/shop-body-hiccup-detailed st "tok-item"
                                                         {:page "item"
                                                          :selected "highland-country-sourdough"
                                                          :item-from "catalog"
                                                          :cart {}})
                item-html (view/render-hiccup (:hiccup item-res))]
            (is (empty? (:diagnostics item-res)))
            (is (str/includes? item-html "← Back to Shop"))
            (is (str/includes? item-html "Add to Basket")))

          ;; Cart renders via .chp (guest open-login vs logged-in buy)
          (let [guest-cart-res (view/shop-body-hiccup-detailed st "tok-cart"
                                                               {:page "cart"
                                                                :cart {"highland-country-sourdough" 2}})
                guest-html (view/render-hiccup (:hiccup guest-cart-res))
                authed-cart-res (view/shop-body-hiccup-detailed st "tok-cart"
                                                                {:page "cart"
                                                                 :auth {:provider "google" :name "Lan" :email "lan@dao.commerce"}
                                                                 :cart {"highland-country-sourdough" 2}})
                authed-html (view/render-hiccup (:hiccup authed-cart-res))]
            (is (empty? (:diagnostics guest-cart-res)))
            (is (str/includes? guest-html "onclick=\"window.DaoCommerceAuth?.openModal()\">Buy</button>"))
            (is (empty? (:diagnostics authed-cart-res)))
            (is (str/includes? authed-html "$act='buy'; @post('/k/tok-cart')"))))
        (finally
          (store/close! st)))))

  (testing "live hot-swap of catalog.chp in dao.jing immediately updates storefront projection"
    (let [st (store/create-store {:mode :mem})
          custom-src "[:div {:class \"panel\"} [:h2 \"Da Lat Seasonal Harvest\"]]"
          blob (chp/make-chp-blob custom-src)
          ev (chp/mint-event {:schema-version 1 :view-name "catalog" :op :publish
                              :tier 1 :clock 10 :origin "admin/ops"
                              :address (chp/blob-address blob) :observed-prev :view/none})]
      (try
        (store/admit-view-event! st ev blob)
        (store/step-store! st 100)
        (let [html (view/render-hiccup (view/shop-body-hiccup st "tok-swap" {:page "catalog" :cart {}}))]
          (is (str/includes? html "Da Lat Seasonal Harvest")))
        (finally
          (store/close! st)))))

  (testing ":chp/input and client-action security invariants remain fail-closed"
    (doseq [bad-src ["[:input {:type \"search\"}]"
                     "[:div [:chp/input {:field :undeclared}]]"
                     "[:div [:chp/input {:field :q :onclick \"alert(1)\"}]]"
                     "[:div [:chp/input {:field :q \"data-bind:evil\" \"\"}]]"
                     "[:div [:chp/input {:field :q :placeholder {:bad 1}}]]"]]
      (is (thrown? clojure.lang.ExceptionInfo
                   (chp/compile-template "catalog" bad-src))
          (str "Expected rejection for: " bad-src)))
    ;; :open-login is NOT allowed on catalog, only on cart
    (is (thrown? clojure.lang.ExceptionInfo
                 (chp/compile-template "catalog" "[:div [:chp/action {:act :open-login} \"Login\"]]")))))

;; ---------------------------------------------------------------------------
;; 11. Phase 2b: Admin Views (`admin-orders`, `admin-products`, `admin-add-product`) in dao.jing
;; ---------------------------------------------------------------------------

(deftest admin-chp-views-extraction-test
  (testing "reactive storefront admin and standalone /admin both render all 3 admin .chp views with correct base-path, action names, $status lowering, and form controls"
    (let [admin-wallet "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
          st (store/create-store {:mode :mem
                                  :admin-wallets #{admin-wallet}
                                  :admin-emails #{"admin@dao.commerce"}})]
      (try
        ;; Place an order so admin-orders renders status transition buttons
        (let [oid (store/buy-order! st {:wallet admin-wallet
                                        :auth {:provider "google" :name "Lan" :email "lan@dao.commerce"}
                                        :cart {"highland-country-sourdough" 1}
                                        :now-ms 1700000001000})
              admin-auth {:provider "google" :name "Baker" :email "admin@dao.commerce"}]
          (is (= "FL-1001" oid))

          ;; 1. Reactive storefront admin (base-path "")
          (let [orders-res (view/shop-body-hiccup-detailed st "tok-sa" {:page "admin-orders" :auth admin-auth :cart {}})
                orders-html (view/render-hiccup (:hiccup orders-res))
                prods-res (view/shop-body-hiccup-detailed st "tok-sp" {:page "admin-products" :auth admin-auth :cart {}})
                prods-html (view/render-hiccup (:hiccup prods-res))
                add-res (view/shop-body-hiccup-detailed st "tok-sadd" {:page "admin-add-product" :auth admin-auth :cart {}})
                add-html (view/render-hiccup (:hiccup add-res))]
            (is (empty? (:diagnostics orders-res)))
            (is (str/includes? orders-html "Customer Orders"))
            (is (str/includes? orders-html "$act='admin-update-order-status'; $arg='FL-1001'; $status='baking'; @post('/k/tok-sa')"))
            (is (not (str/includes? orders-html "$act='filter-status'")))

            (is (empty? (:diagnostics prods-res)))
            (is (str/includes? prods-html "$act='nav'; $arg='admin-add-product'; @post('/k/tok-sp')"))
            (is (str/includes? prods-html "$act='admin-add-stock'; $arg='highland-country-sourdough'; @post('/k/tok-sp')"))
            (is (str/includes? prods-html "$act='admin-toggle-product'; $arg='highland-country-sourdough'; @post('/k/tok-sp')"))

            (is (empty? (:diagnostics add-res)))
            (is (str/includes? add-html "<select"))
            (is (str/includes? add-html "data-bind:pKind=\"\""))
            (is (str/includes? add-html "<option value=\"bread\">Bread</option>"))
            (is (str/includes? add-html "<textarea"))
            (is (str/includes? add-html "data-bind:pDesc=\"\""))
            (is (str/includes? add-html "rows=\"3\""))
            (is (str/includes? add-html "step=\"0.1\""))
            (is (str/includes? add-html "min=\"0.1\""))
            (is (str/includes? add-html "$act='admin-add-product'; @post('/k/tok-sadd')"))
            (is (str/includes? add-html "$act='nav'; $arg='admin-products'; @post('/k/tok-sadd')")))

          ;; 2. Standalone merchant backend (base-path "/admin")
          (let [orders-html (view/render-hiccup (view/admin-body-hiccup st "tok-ma" {:tab "orders" :wallet admin-wallet}))
                prods-html (view/render-hiccup (view/admin-body-hiccup st "tok-mp" {:tab "products" :wallet admin-wallet}))
                add-html (view/render-hiccup (view/admin-body-hiccup st "tok-madd" {:tab "add-product" :wallet admin-wallet}))]
            (is (str/includes? orders-html "$act='filter-status'; $arg=''; @post('/admin/k/tok-ma')"))
            (is (str/includes? orders-html "$act='update-order-status'; $arg='FL-1001'; $status='baking'; @post('/admin/k/tok-ma')"))

            (is (str/includes? prods-html "$act='tab'; $arg='add-product'; @post('/admin/k/tok-mp')"))
            (is (str/includes? prods-html "$act='add-stock'; $arg='highland-country-sourdough'; @post('/admin/k/tok-mp')"))
            (is (str/includes? prods-html "$act='toggle-product'; $arg='highland-country-sourdough'; @post('/admin/k/tok-mp')"))

            (is (str/includes? add-html "$act='add-product'; @post('/admin/k/tok-madd')"))
            (is (str/includes? add-html "$act='tab'; $arg='products'; @post('/admin/k/tok-madd')"))))
        (finally
          (store/close! st)))))

  (testing "live hot-swap of admin-orders.chp in dao.jing updates standalone /admin immediately"
    (let [admin-wallet "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
          st (store/create-store {:mode :mem :admin-wallets #{admin-wallet}})
          custom-src "[:div {:class \"panel\"} [:h2 \"Da Lat Bakery Dispatch\"]]"
          blob (chp/make-chp-blob custom-src)
          ev (chp/mint-event {:schema-version 1 :view-name "admin-orders" :op :publish
                              :tier 1 :clock 10 :origin "admin/ops"
                              :address (chp/blob-address blob) :observed-prev :view/none})]
      (try
        (store/admit-view-event! st ev blob)
        (store/step-store! st 100)
        (let [html (view/render-hiccup (view/admin-body-hiccup st "tok-swap" {:tab "orders" :wallet admin-wallet}))]
          (is (str/includes? html "Da Lat Bakery Dispatch")))
        (finally
          (store/close! st)))))

  (testing "admin .chp security invariants remain fail-closed"
    (doseq [bad-src ["[:select {:id \"x\"} [:option {:value \"a\"} \"A\"]]"
                     "[:textarea {:id \"x\"}]"
                     "[:input {:type \"number\"}]"
                     "[:div [:chp/input {:field :evil-field}]]"
                     "[:div [:chp/input {:field :p-name :onclick \"alert(1)\"}]]"
                     "[:div [:chp/action {:act :update-status :order-id \"FL-1\"} \"Missing Status\"]]"]]
      (is (thrown? clojure.lang.ExceptionInfo
                   (chp/compile-template "admin-add-product" bad-src))
          (str "Expected rejection for: " bad-src)))
    ;; Non-string :status extra-signal on admin-orders :update-status must fail closed at evaluation
    (let [compiled (chp/compile-template
                     "admin-orders"
                     "[:div [:chp/action {:act :update-status :order-id \"FL-1\" :status [:chp/get :st]} \"Go\"]]")]
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"requires a string :status"
            (chp/eval-template compiled "tok" {:st {:bad 1}} {}))))))
