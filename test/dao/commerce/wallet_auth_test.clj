(ns dao.commerce.wallet-auth-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [dao.commerce.catalog-view :as catalog-view]
            [dao.commerce.client-program :as client-program]
            [dao.commerce.effects :as effects]
            [dao.commerce.main :as main]
            [dao.commerce.store :as store]
            [dao.star.driver :as driver]
            [dao.star.lease :as lease]
            [dao.stream :as stream]
            [dao.stream.http :as http]
            [dao.stream.ringbuffer :as ring]
            [org.httpkit.server :as kit]
            [yin.vm :as vm])
  (:import [java.nio.charset StandardCharsets]
           [java.security KeyPairGenerator Signature]
           [java.util Arrays Base64]))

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

(defn- extract-attr
  [html attr-name]
  (second (re-find (re-pattern (str attr-name "=\"([^\"]*)\"")) (str html))))

(defn- extract-token
  [html]
  (extract-attr html "data-token"))

(defn- generate-algorand-keypair
  []
  (let [kp (.generateKeyPair (KeyPairGenerator/getInstance "Ed25519"))
        x509 (.getEncoded (.getPublic kp))
        raw-pub (Arrays/copyOfRange x509 (- (alength x509) 32) (alength x509))
        addr (effects/encode-algorand-address raw-pub)]
    {:private-key (.getPrivate kp)
     :public-key raw-pub
     :address addr}))

(defn- sign-pera-challenge
  [private-key challenge]
  (let [msg (.getBytes (str "MX" challenge) StandardCharsets/UTF_8)
        signer (doto (Signature/getInstance "Ed25519")
                 (.initSign private-key)
                 (.update msg))]
    (.encodeToString (Base64/getEncoder) (.sign signer))))

(defn- non-canonical-algorand-alias
  "Flip an unused trailing padding bit (lowest bit) of the 58th Base32 character
   so the alias decodes to the exact same 36 bytes (pubkey + checksum) while
   differing from the canonical Base32 string."
  [addr]
  (let [alphabet "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
        last-ch (.charAt ^String addr 57)
        idx (.indexOf alphabet (int last-ch))
        alt-idx (bit-xor idx 1)]
    (str (subs addr 0 57) (.charAt alphabet alt-idx))))

(deftest canonical-algorand-address-and-ed25519-verification-test
  (testing "canonical Base32 address passes while non-canonical trailing-bit alias is rejected"
    (let [{:keys [private-key address]} (generate-algorand-keypair)
          alias (non-canonical-algorand-alias address)
          ch "dao.commerce:wallet-login:tok-canon"
          sig (sign-pera-challenge private-key ch)]
      (is (not= address alias))
      (is (= 58 (count alias)))
      (is (= address (effects/verify-wallet-proof address sig ch)))
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"Non-canonical"
            (effects/decode-algorand-address alias)))
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"Non-canonical"
            (effects/verify-wallet-proof alias sig ch))))))

(deftest session-bound-wallet-challenge-cross-session-and-cross-surface-test
  (testing "session B cannot redeem session A's unused proof first, A still succeeds, replay fails, and admin rejects shop's unused proof"
    (let [{:keys [private-key address]} (generate-algorand-keypair)
          site (main/assemble-site {:store-opts {:mode :mem :admin-wallets #{address}}})
          shop-boundary (get-in site [:shop :boundary])
          admin-boundary (get-in site [:admin :boundary])
          step! (:step! site)]
      (try
        ;; Open two live storefront sessions (A and B) plus one live admin session (Adm)
        (let [ba (boundary-request! shop-boundary {:method :get :path "/"})
              bb (boundary-request! shop-boundary {:method :get :path "/"})
              badm (boundary-request! admin-boundary {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (let [tok-a0 (extract-token (second @ba))
                ch-a0 (extract-attr (second @ba) "data-wallet-challenge")
                sub-a (boundary-request! shop-boundary {:method :get :path (str "/s/" tok-a0)})
                tok-b0 (extract-token (second @bb))
                sub-b (boundary-request! shop-boundary {:method :get :path (str "/s/" tok-b0)})
                tok-adm0 (extract-token (second @badm))
                sub-adm (boundary-request! admin-boundary {:method :get :path (str "/s/" tok-adm0)})
                sig-a0 (sign-pera-challenge private-key ch-a0)]
            (step! 30)

            ;; 1. Session B tries to redeem Session A's UNUSED proof first -> REJECTED
            (boundary-request! shop-boundary {:method :post :path (str "/k/" tok-b0)
                                              :body (json/write-str {:act "wallet-connect"
                                                                     :wallet address
                                                                     :walletProof sig-a0
                                                                     :walletChallenge ch-a0})})
            (step! 40)
            (step! 50)
            (let [fb (peek @sub-b)]
              (is (= "" (extract-attr fb "data-verified-wallet")))
              (is (str/includes? fb "challenge expired or invalid")))

            ;; 1b. Session B pairs Session A's UNUSED proof with Session B's OWN current challenge -> REJECTED
            (let [ch-b0 (extract-attr (second @bb) "data-wallet-challenge")
                  tok-b1 (extract-token (peek @sub-b))
                  ch-b1 (extract-attr (peek @sub-b) "data-wallet-challenge")]
              (is (not= ch-a0 ch-b0))
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok-b1)
                                                :body (json/write-str {:act "wallet-connect"
                                                                       :wallet address
                                                                       :walletProof sig-a0
                                                                       :walletChallenge ch-b1})})
              (step! 52)
              (step! 54)
              (let [fb2 (peek @sub-b)]
                (is (= "" (extract-attr fb2 "data-verified-wallet")))
                (is (str/includes? fb2 "could not be verified"))))

            ;; 2. Admin session tries to redeem Shop Session A's UNUSED proof -> REJECTED
            (boundary-request! admin-boundary {:method :post :path (str "/k/" tok-adm0)
                                               :body (json/write-str {:act "wallet-connect"
                                                                      :wallet address
                                                                      :walletProof sig-a0
                                                                      :walletChallenge ch-a0})})
            (step! 60)
            (step! 70)
            (let [fadm (peek @sub-adm)]
              (is (= "" (extract-attr fadm "data-verified-wallet")))
              (is (not (str/includes? fadm "Customer Orders")))
              (is (str/includes? fadm "challenge expired or invalid")))

            ;; 3. Session A redeems its OWN unused proof -> SUCCEEDS!
            (boundary-request! shop-boundary {:method :post :path (str "/k/" tok-a0)
                                              :body (json/write-str {:act "wallet-connect"
                                                                     :wallet address
                                                                     :walletProof sig-a0
                                                                     :walletChallenge ch-a0})})
            (step! 80)
            (step! 90)
            (let [fa (peek @sub-a)
                  tok-a1 (extract-token fa)]
              (is (= address (extract-attr fa "data-verified-wallet")))

              ;; 4. Subsequent replay of ch-a0 on Session A (now at tok-a1) -> REJECTED
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok-a1)
                                                :body (json/write-str {:act "wallet-connect"
                                                                       :wallet address
                                                                       :walletProof sig-a0
                                                                       :walletChallenge ch-a0})})
              (step! 100)
              (step! 110)
              (is (str/includes? (peek @sub-a) "challenge expired or invalid")))))
        (finally
          ((:stop! site))))))

  (testing "incompatible 2-arity :wallet-verifier is rejected at configuration time"
    (is (thrown-with-msg?
          clojure.lang.ExceptionInfo #"3-argument function"
          (effects/make-effects {:wallet-verifier (fn [w _p] w)})))
    (is (thrown-with-msg?
          clojure.lang.ExceptionInfo #"3-argument function"
          (main/assemble-site {:store-opts {:mode :mem}
                               :wallet-verifier (fn [w _p] w)}))))

  (testing "custom :wallet-verifier receives expected challenge, enforces session binding, and rejects mismatched proof/challenge pairs"
    (let [{:keys [address]} (generate-algorand-keypair)
          verifier-calls (atom [])
          custom-verifier (fn [w proof ch]
                            (swap! verifier-calls conj {:wallet w :proof proof :challenge ch})
                            (if (= proof (str "proof-for:" ch))
                              w
                              (throw (ex-info "bad" {:reason "Bad custom proof for challenge."}))))
          site (main/assemble-site {:store-opts {:mode :mem}
                                    :wallet-verifier custom-verifier})
          shop-boundary (get-in site [:shop :boundary])
          step! (:step! site)]
      (try
        (let [ba (boundary-request! shop-boundary {:method :get :path "/"})
              bb (boundary-request! shop-boundary {:method :get :path "/"})]
          (step! 10)
          (step! 20)
          (let [tok-a0 (extract-token (second @ba))
                ch-a0 (extract-attr (second @ba) "data-wallet-challenge")
                sub-a (boundary-request! shop-boundary {:method :get :path (str "/s/" tok-a0)})
                tok-b0 (extract-token (second @bb))
                ch-b0 (extract-attr (second @bb) "data-wallet-challenge")
                sub-b (boundary-request! shop-boundary {:method :get :path (str "/s/" tok-b0)})
                proof-a0 (str "proof-for:" ch-a0)]
            (step! 30)
            ;; Session B sends A's challenge with valid custom proof -> rejected BEFORE custom verifier runs
            (boundary-request! shop-boundary {:method :post :path (str "/k/" tok-b0)
                                              :body (json/write-str {:act "wallet-connect"
                                                                     :wallet address
                                                                     :walletProof proof-a0
                                                                     :walletChallenge ch-a0})})
            (step! 40)
            (step! 50)
            (is (= 0 (count @verifier-calls)))
            (is (= "" (extract-attr (peek @sub-b) "data-verified-wallet")))
            ;; Session B pairs A's proof with B's own current challenge -> custom verifier sees ch-b1 and rejects!
            (let [tok-b1 (extract-token (peek @sub-b))
                  ch-b1 (extract-attr (peek @sub-b) "data-wallet-challenge")]
              (is (not= ch-a0 ch-b0))
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok-b1)
                                                :body (json/write-str {:act "wallet-connect"
                                                                       :wallet address
                                                                       :walletProof proof-a0
                                                                       :walletChallenge ch-b1})})
              (step! 55)
              (step! 58)
              (is (= 1 (count @verifier-calls)))
              (is (= ch-b1 (:challenge (first @verifier-calls))))
              (is (= "" (extract-attr (peek @sub-b) "data-verified-wallet"))))
            ;; Session A sends its own challenge + matching proof -> custom verifier runs and succeeds
            (boundary-request! shop-boundary {:method :post :path (str "/k/" tok-a0)
                                              :body (json/write-str {:act "wallet-connect"
                                                                     :wallet address
                                                                     :walletProof proof-a0
                                                                     :walletChallenge ch-a0})})
            (step! 60)
            (step! 70)
            (is (= 2 (count @verifier-calls)))
            (is (= ch-a0 (:challenge (second @verifier-calls))))
            (is (= address (extract-attr (peek @sub-a) "data-verified-wallet")))))
        (finally
          ((:stop! site)))))))

(deftest production-wallet-checkout-and-start-wiring-test
  (testing "default production Ed25519 verifier gates submit-order until verified, creates FL-1001 after verification, and main/start! forwards :wallet-verifier"
    (let [{:keys [private-key address]} (generate-algorand-keypair)
          site (main/assemble-site {:store-opts {:mode :mem}})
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
            ;; Unverified submit-order creates zero orders
            (boundary-request! shop-boundary {:method :post :path (str "/k/" tok0)
                                              :body (json/write-str {:act "submit-order"
                                                                     :txId "TX-UNVERIFIED"
                                                                     :recipient "Lan"
                                                                     :phone "0901234567"
                                                                     :deliveryArea "Da Lat"})})
            (step! 40)
            (step! 50)
            (is (empty? (:orders (catalog-view/snapshot (:catalog-view (:store site))))))

            ;; Sign current challenge and authenticate
            (let [frame1 (peek @sub1)
                  tok1 (extract-token frame1)
                  ch1 (extract-attr frame1 "data-wallet-challenge")
                  sig1 (sign-pera-challenge private-key ch1)]
              (boundary-request! shop-boundary {:method :post :path (str "/k/" tok1)
                                                :body (json/write-str {:act "wallet-connect"
                                                                       :wallet address
                                                                       :walletProof sig1
                                                                       :walletChallenge ch1})})
              (step! 60)
              (step! 70)
              (let [frame2 (peek @sub1)
                    tok2 (extract-token frame2)
                    lineage (first (driver/sessions shop-driver))]
                (is (= address (extract-attr frame2 "data-verified-wallet")))
                (is (= address (:wallet (:model (driver/latest shop-driver lineage)))))
                ;; Add item & submit verified order
                (boundary-request! shop-boundary {:method :post :path (str "/k/" tok2)
                                                  :body (json/write-str {:act "add"
                                                                         :arg "highland-country-sourdough"})})
                (step! 80)
                (let [tok3 (extract-token (peek @sub1))]
                  (boundary-request! shop-boundary {:method :post :path (str "/k/" tok3)
                                                    :body (json/write-str {:act "submit-order"
                                                                           :txId "TX-VERIFIED-1001"
                                                                           :recipient "Lan"
                                                                           :phone "0901234567"
                                                                           :deliveryArea "Da Lat"
                                                                           :deliveryAddress "12 Pine Hill"})})
                  (step! 90)
                  (step! 100)
                  (let [orders (:orders (catalog-view/snapshot (:catalog-view (:store site))))]
                    (is (= 1 (count orders)))
                    (is (= "FL-1001" (:id (first orders))))
                    (is (= address (:wallet (first orders))))))))))
        (finally
          ((:stop! site)))))

    ;; main/start! wires default nil :wallet-verifier (uses cryptographic default) and forwards custom :wallet-verifier
    (let [custom-verifier (fn [w _p _c] w)]
      (with-redefs [kit/run-server (fn [_ _] ::mock-http-server)
                    kit/server-port (fn [_] 0)
                    kit/server-stop! (fn [_ _] nil)]
        (let [srv-default (main/start! {:port 0 :host "127.0.0.1" :store-opts {:mode :mem} :timing {:tick-ms 25}})]
          (try
            (is (nil? (:wallet-verifier (:effects srv-default))))
            (is (some? (:shop-facts (:effects srv-default))))
            (is (some? (:admin-facts (:effects srv-default))))
            (finally
              ((:stop! srv-default)))))
        (let [srv-custom (main/start! {:port 0 :host "127.0.0.1"
                                       :store-opts {:mode :mem}
                                       :wallet-verifier custom-verifier
                                       :timing {:tick-ms 25}})]
          (try
            (is (= custom-verifier (:wallet-verifier (:effects srv-custom))))
            (finally
              ((:stop! srv-custom)))))))

    ;; client-program VM forwards :challenge from login into sync-login effect
    (let [in (:dao.stream/handle (ring/create! {:dao.stream/type ring/transport-type
                                                ring/capacity-key 16}))
          out (:dao.stream/handle (ring/create! {:dao.stream/type ring/transport-type
                                                 ring/capacity-key 16}))
          {:keys [machine]} (client-program/make-client-vm {:in in :out out})
          cursor (lease/oldest-cursor out)]
      (stream/append! in {:op "login"
                          :provider "pera"
                          :wallet "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                          :token "sig-b64"
                          :challenge "dao.commerce:wallet-login:tok-1"
                          :now-ms 1000})
      (vm/run machine)
      (let [res (last (:values (lease/drain out cursor)))]
        (is (= "sync-login" (get-in res [:effect :op])))
        (is (= "dao.commerce:wallet-login:tok-1" (get-in res [:effect :challenge])))
        (is (= "sig-b64" (get-in res [:effect :token])))))))
