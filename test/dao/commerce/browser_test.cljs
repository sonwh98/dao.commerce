(ns dao.commerce.browser-test
  (:require [cljs.test :refer-macros [deftest is async testing]]
            [dao.commerce.browser :as browser]))

(def ^:private sample-wallet
  "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")

(def ^:private other-wallet
  "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB")

(defn- install-mock-dom!
  [{:keys [verified-wallet token] :or {token "tok-1"}}]
  (let [verified-atom (atom (or verified-wallet ""))
        token-atom (atom token)
        elements {"dao-commerce-config" #js {:dataset #js {:network "testnet"
                                                           :merchantWallet other-wallet
                                                           :basePath ""}}
                  "order-recipient" #js {:value "Lan Pham"}
                  "order-phone" #js {:value "0901234567"}
                  "order-area" #js {:value "Da Lat — Xuan Truong"}
                  "order-address" #js {:value "12 Pine Hill, Da Lat"}
                  "order-notes" #js {:value "Morning"}}
        doc #js {:getElementById (fn [id] (get elements id))
                 :querySelector (fn [sel]
                                  (case sel
                                    "[data-verified-wallet]"
                                    #js {:getAttribute (fn [_] @verified-atom)}
                                    "[data-token]"
                                    #js {:getAttribute (fn [_] @token-atom)}
                                    nil))}]
    (set! (.-document js/globalThis) doc)
    {:verified-atom verified-atom
     :token-atom token-atom}))

(defn- make-mock-algosdk
  [broadcasts-atom]
  (let [Algodv2 (fn [_ _ _]
                  #js {:getTransactionParams (fn [] #js {:do (fn [] (js/Promise.resolve #js {:fee 1000}))})
                       :sendRawTransaction (fn [signed]
                                             (swap! broadcasts-atom conj signed)
                                             #js {:do (fn [] (js/Promise.resolve #js {:txId "TX-MOCK-1001"}))})})]
    #js {:Algodv2 Algodv2
         :makePaymentTxnWithSuggestedParamsFromObject (fn [obj] obj)}))

(deftest pay-and-submit-order-pre-broadcast-recheck-test
  (testing "unverified entry, mid-signing wallet switch, mid-signing token advance with same wallet (0 broadcasts), and unchanged verified session (1 broadcast)"
    (async done
      (let [{:keys [verified-atom token-atom]} (install-mock-dom! {:verified-wallet "" :token "tok-1"})
            broadcasts (atom [])
            posted (atom [])
            pera-calls (atom 0)
            sdk-calls (atom 0)
            make-deps (fn [sign-fn]
                        {:get-pera-wallet-fn (fn []
                                               (swap! pera-calls inc)
                                               (js/Promise.resolve #js {:signTransaction sign-fn}))
                         :import-algosdk-fn (fn []
                                              (swap! sdk-calls inc)
                                              (js/Promise.resolve (make-mock-algosdk broadcasts)))
                         :post-signals-fn (fn [payload] (swap! posted conj payload))
                         :set-status-fn (fn [& _] nil)})]
        ;; 1. Unverified on entry -> 0 broadcasts, SDKs never loaded
        (swap! @#'browser/runtime-state assoc :connected-address sample-wallet)
        (-> (browser/pay-and-submit-order-with-deps! 1000000 "Sourdough" (make-deps (fn [_] (js/Promise.resolve #js []))))
            (.then (fn [r1]
                     (is (= false (:broadcasted? r1)))
                     (is (= :unverified-entry (:reason r1)))
                     (is (= 0 @pera-calls))
                     (is (= 0 @sdk-calls))
                     (is (empty? @broadcasts))
                     (is (empty? @posted))

                     ;; 2. Wallet verified on entry, but wallet changes during async signTransaction -> 0 broadcasts
                     (reset! verified-atom sample-wallet)
                     (reset! token-atom "tok-1")
                     (browser/pay-and-submit-order-with-deps!
                       1000000 "Sourdough"
                       (make-deps (fn [_txns]
                                    (js/Promise.
                                      (fn [resolve _]
                                        (reset! verified-atom other-wallet)
                                        (resolve #js ["signed-bytes-wallet-aborted"]))))))))
            (.then (fn [r2]
                     (is (= false (:broadcasted? r2)))
                     (is (= :session-changed-before-broadcast (:reason r2)))
                     (is (empty? @broadcasts))
                     (is (empty? @posted))

                     ;; 3. Wallet stays identical, but continuation token advances during async signTransaction -> 0 broadcasts
                     (reset! verified-atom sample-wallet)
                     (reset! token-atom "tok-2")
                     (browser/pay-and-submit-order-with-deps!
                       1000000 "Sourdough"
                       (make-deps (fn [_txns]
                                    (js/Promise.
                                      (fn [resolve _]
                                        (reset! token-atom "tok-3")
                                        (resolve #js ["signed-bytes-token-aborted"]))))))))
            (.then (fn [r3]
                     (is (= false (:broadcasted? r3)))
                     (is (= :session-changed-before-broadcast (:reason r3)))
                     (is (empty? @broadcasts))
                     (is (empty? @posted))

                     ;; 4. Both verified wallet AND continuation token unchanged through signTransaction -> 1 broadcast & submit-order posted
                     (reset! verified-atom sample-wallet)
                     (reset! token-atom "tok-3")
                     (browser/pay-and-submit-order-with-deps!
                       1000000 "Sourdough"
                       (make-deps (fn [_txns]
                                    (js/Promise.resolve #js ["signed-bytes-ok"]))))))
            (.then (fn [r4]
                     (is (= true (:broadcasted? r4)))
                     (is (= "TX-MOCK-1001" (:tx-id r4)))
                     (is (= 1 (count @broadcasts)))
                     (is (= 1 (count @posted)))
                     (is (= "submit-order" (:act (first @posted))))
                     (is (= sample-wallet (:wallet (first @posted))))
                     (done)))
            (.catch (fn [e]
                      (is (nil? e) (str "Unexpected error: " e))
                      (done))))))))
