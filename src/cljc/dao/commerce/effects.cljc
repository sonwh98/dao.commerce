(ns dao.commerce.effects
  "Stepped peer effects interpreter for dao.commerce.
   Observes each shop and admin session's `vm-out` medium with its own cursor,
   verifies Google/Facebook OAuth tokens and session-bound Algorand Ed25519
   wallet ownership proofs, executes dao.space + dao.jing transactions via
   `dao.commerce.store`, and appends confirmation events back to the session's
   routed input medium. Zero hidden threads or global state."
  (:require [dao.commerce.store :as store]
            [dao.commerce.streams :as streams]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [dao.star.driver :as driver]
            [dao.star.facts :as facts]
            [dao.star.lease :as lease]
            [dao.stream :as stream])
  #?(:clj (:import [java.net URI URLEncoder]
                   [java.net.http HttpClient HttpRequest HttpResponse$BodyHandlers]
                   [java.nio.charset StandardCharsets]
                   [java.security KeyFactory MessageDigest Signature]
                   [java.security.spec X509EncodedKeySpec]
                   [java.time Duration]
                   [java.util Arrays Base64])))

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
   provider's UserInfo / Graph API endpoint. Returns `{:provider :name :email :photo}`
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
            :email (or (:email profile) "")
            :photo (or (:picture profile) "")})

         "facebook"
         (let [encoded (URLEncoder/encode tok "UTF-8")
               profile (http-get-json
                         (str "https://graph.facebook.com/me?fields=id,name,email,picture.type(square)&access_token=" encoded)
                         {})
               photo-url (let [pic (:picture profile)]
                           (if (map? pic) (:url pic) (str pic)))]
           (when-not (and (map? profile) (:id profile))
             (throw (ex-info "Invalid Facebook access token"
                             {:reason "Facebook session could not be verified. Please sign in again."})))
           {:provider "facebook"
            :name (or (:name profile) (:email profile) "Facebook User")
            :email (or (:email profile) "")
            :photo (or photo-url "")})

         (throw (ex-info "Unsupported OAuth provider"
                         {:reason "Unsupported login provider."})))
       :default
       (throw (ex-info "OAuth verification requires JVM HTTP client"
                       {:reason "OAuth verification unavailable on this host."})))))

(def ^:private base32-alphabet "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567")

(def ^:private wallet-challenge-prefix "dao.commerce:wallet-login:")

#?(:clj
   (def ^:private ed25519-x509-prefix
     (byte-array [(unchecked-byte 0x30) (unchecked-byte 0x2a)
                  (unchecked-byte 0x30) (unchecked-byte 0x05)
                  (unchecked-byte 0x06) (unchecked-byte 0x03)
                  (unchecked-byte 0x2b) (unchecked-byte 0x65)
                  (unchecked-byte 0x70) (unchecked-byte 0x03)
                  (unchecked-byte 0x21) (unchecked-byte 0x00)])))

#?(:clj
   (defn- base32-decode
     ^bytes [^String s]
     (let [clean (-> s str/trim str/upper-case (str/replace "=" ""))
           n (.length clean)
           out (byte-array (quot (* n 5) 8))]
       (loop [i 0, buf 0, bits 0, out-idx 0]
         (if (< i n)
           (let [idx (.indexOf ^String base32-alphabet (int (.charAt clean i)))]
             (when (neg? idx)
               (throw (ex-info "Invalid Base32 character" {:reason "Invalid Algorand wallet address."})))
             (let [buf' (bit-or (bit-shift-left buf 5) idx)
                   bits' (+ bits 5)]
               (if (>= bits' 8)
                 (let [shift (- bits' 8)]
                   (aset-byte out out-idx (unchecked-byte (bit-and (unsigned-bit-shift-right buf' shift) 0xFF)))
                   (recur (inc i) (bit-and buf' (dec (bit-shift-left 1 shift))) shift (inc out-idx)))
                 (recur (inc i) buf' bits' out-idx))))
           out)))))

#?(:clj
   (defn- base32-encode
     ^String [^bytes data]
     (let [sb (StringBuilder.)
           n (alength data)]
       (loop [i 0, buf 0, bits 0]
         (cond
           (>= bits 5)
           (let [shift (- bits 5)
                 idx (bit-and (unsigned-bit-shift-right buf shift) 0x1F)]
             (.append sb (.charAt ^String base32-alphabet idx))
             (recur i (bit-and buf (dec (bit-shift-left 1 shift))) shift))

           (< i n)
           (recur (inc i) (bit-or (bit-shift-left buf 8) (bit-and (aget data i) 0xFF)) (+ bits 8))

           (pos? bits)
           (do
             (.append sb (.charAt ^String base32-alphabet (bit-and (bit-shift-left buf (- 5 bits)) 0x1F)))
             (.toString sb))

           :else (.toString sb))))))

#?(:clj
   (defn encode-algorand-address
     "Encode a raw 32-byte Ed25519 public key into a canonical 58-character
      Algorand address (pubkey || last-4-bytes(SHA-512/256(pubkey)))."
     ^String [^bytes pubkey32]
     (when-not (= 32 (alength pubkey32))
       (throw (ex-info "Ed25519 public key must be 32 bytes" {:len (alength pubkey32)})))
     (let [digest (.digest (MessageDigest/getInstance "SHA-512/256") pubkey32)
           combined (byte-array 36)]
       (System/arraycopy pubkey32 0 combined 0 32)
       (System/arraycopy digest 28 combined 32 4)
       (base32-encode combined))))

#?(:clj
   (defn decode-algorand-address
     "Decode, checksum-verify, and canonical-encoding-verify a 58-character
      Algorand address, returning its 32-byte Ed25519 public key or throwing on
      invalid format, checksum, or non-canonical trailing Base32 bits."
     ^bytes [^String addr]
     (when-not (streams/valid-algo-address? addr)
       (throw (ex-info "Invalid Algorand wallet address"
                       {:reason "Invalid Algorand wallet address."})))
     (let [raw (base32-decode addr)]
       (when-not (= 36 (alength raw))
         (throw (ex-info "Invalid Algorand address byte length"
                         {:reason "Invalid Algorand wallet address."})))
       (let [pubkey (Arrays/copyOfRange raw 0 32)
             checksum (Arrays/copyOfRange raw 32 36)
             expected (Arrays/copyOfRange (.digest (MessageDigest/getInstance "SHA-512/256") pubkey) 28 32)]
         (when-not (Arrays/equals checksum expected)
           (throw (ex-info "Invalid Algorand address checksum"
                           {:reason "Invalid Algorand wallet address."})))
         (when-not (= addr (encode-algorand-address pubkey))
           (throw (ex-info "Non-canonical Algorand wallet address encoding"
                           {:reason "Invalid Algorand wallet address."})))
         pubkey))))

#?(:clj
   (defn- verify-ed25519-bytes?
     [^bytes pubkey32 ^bytes msg ^bytes sig64]
     (when (= 64 (alength sig64))
       (let [spki (byte-array (+ (alength ^bytes ed25519-x509-prefix) 32))]
         (System/arraycopy ed25519-x509-prefix 0 spki 0 (alength ^bytes ed25519-x509-prefix))
         (System/arraycopy pubkey32 0 spki (alength ^bytes ed25519-x509-prefix) 32)
         (let [pub (.generatePublic (KeyFactory/getInstance "Ed25519") (X509EncodedKeySpec. spki))
               verifier (doto (Signature/getInstance "Ed25519")
                          (.initVerify pub)
                          (.update msg))]
           (.verify verifier sig64))))))

(defn verify-wallet-proof
  "Verify an Algorand Ed25519 wallet ownership proof over `challenge`
   (`dao.commerce:wallet-login:<occurrence>`). Enforces canonical Base32
   Algorand address encoding, SHA-512/256 checksum, and Ed25519 signature over
   Pera Wallet `signData` (`MX` || challenge) or raw `challenge`."
  [wallet proof challenge]
  (let [w (some-> wallet str str/trim)
        p (some-> proof str str/trim)
        ch (some-> challenge str str/trim)]
    (when-not (streams/valid-algo-address? w)
      (throw (ex-info "Invalid Algorand wallet address"
                      {:reason "Invalid Algorand wallet address."})))
    (when (str/blank? p)
      (throw (ex-info "Missing wallet ownership proof"
                      {:reason "Wallet ownership proof is required."})))
    (when-not (and (not (str/blank? ch))
                   (str/starts-with? ch wallet-challenge-prefix)
                   (not (str/blank? (subs ch (count wallet-challenge-prefix)))))
      (throw (ex-info "Missing or invalid session wallet challenge"
                      {:reason "Wallet ownership proof could not be verified."})))
    #?(:clj
       (let [pubkey (decode-algorand-address w)
             canonical (encode-algorand-address pubkey)
             sig (try
                   (.decode (Base64/getDecoder) p)
                   (catch IllegalArgumentException _
                     (throw (ex-info "Malformed base64 wallet signature"
                                     {:reason "Wallet ownership proof could not be verified."}))))
             mx-bytes (.getBytes (str "MX" ch) StandardCharsets/UTF_8)
             raw-bytes (.getBytes ch StandardCharsets/UTF_8)]
         (when-not (or (verify-ed25519-bytes? pubkey mx-bytes sig)
                       (verify-ed25519-bytes? pubkey raw-bytes sig))
           (throw (ex-info "Ed25519 wallet signature verification failed"
                           {:reason "Wallet ownership proof could not be verified."})))
         canonical)
       :default
       (throw (ex-info "Wallet cryptographic verification requires JVM Ed25519"
                       {:reason "Wallet verification unavailable on this host."})))))

(defn- supports-3-arity?
  [f]
  (let [target (if (var? f) @f f)]
    (and (fn? target)
         #?(:clj
            (or (and (instance? clojure.lang.RestFn target)
                     (<= (.getRequiredArity ^clojure.lang.RestFn target) 3))
                (boolean
                  (some (fn [^java.lang.reflect.Method m]
                          (and (= "invoke" (.getName m))
                               (= 3 (alength (.getParameterTypes m)))))
                        (.getDeclaredMethods (class target)))))
            :default true))))

(defn- validate-wallet-verifier!
  [wallet-verifier]
  (when (some? wallet-verifier)
    (when-not (supports-3-arity? wallet-verifier)
      (throw (ex-info "Configured :wallet-verifier must be a 3-argument function [wallet proof challenge]"
                      {:reason "Invalid :wallet-verifier configuration: must accept [wallet proof challenge]."})))))

(defn- verify-session-wallet-login!
  "Enforce session-bound, single-use challenge binding uniformly before either
   the default cryptographic verifier or a custom `:wallet-verifier`, and mark
   `[surface lineage occurrence]` consumed ONLY after verification succeeds."
  [fx surface lineage wallet proof supplied-challenge]
  (let [expected-occ (get-in @(:last-consumed fx) [surface lineage])
        expected-challenge (when-not (str/blank? expected-occ)
                             (str wallet-challenge-prefix expected-occ))
        ch (some-> supplied-challenge str str/trim)
        w (some-> wallet str str/trim)
        p (some-> proof str str/trim)
        key [surface lineage expected-occ]]
    (when-not (streams/valid-algo-address? w)
      (throw (ex-info "Invalid Algorand wallet address"
                      {:reason "Invalid Algorand wallet address."})))
    (when (str/blank? p)
      (throw (ex-info "Missing wallet ownership proof"
                      {:reason "Wallet ownership proof is required."})))
    (when (or (str/blank? expected-challenge) (not= ch expected-challenge))
      (throw (ex-info "Wallet challenge does not match consuming session occurrence"
                      {:reason "Wallet login challenge expired or invalid. Please retry."})))
    (when (contains? @(:consumed-challenges fx) key)
      (throw (ex-info "Wallet challenge already redeemed"
                      {:reason "Wallet login challenge expired or invalid. Please retry."})))
    (let [wallet-verifier (:wallet-verifier fx)
          verified (if wallet-verifier
                     (wallet-verifier w p expected-challenge)
                     (verify-wallet-proof w p expected-challenge))]
      (when-not (streams/valid-algo-address? verified)
        (throw (ex-info "Invalid verified wallet"
                        {:reason "Wallet ownership proof could not be verified."})))
      (let [canonical #?(:clj (if wallet-verifier
                                verified
                                (encode-algorand-address (decode-algorand-address verified)))
                         :default verified)]
        (swap! (:consumed-challenges fx)
               (fn [m]
                 (let [m' (assoc m key true)]
                   (if (> (count m') 4096)
                     (dissoc m' (first (keys m')))
                     m'))))
        canonical))))

(defn make-effects
  "Construct an explicit effects interpreter handle."
  [{:keys [shop-driver admin-driver shop-facts admin-facts store clock-fn
           oauth-verifier wallet-verifier effect-secret]
    :or {clock-fn (fn [] #?(:clj (System/currentTimeMillis) :default 1))
         oauth-verifier verify-oauth-token}}]
  (validate-wallet-verifier! wallet-verifier)
  {:shop-driver shop-driver
   :admin-driver admin-driver
   :shop-facts shop-facts
   :admin-facts admin-facts
   :store store
   :clock-fn clock-fn
   :oauth-verifier oauth-verifier
   :wallet-verifier wallet-verifier
   :effect-secret effect-secret
   :cursors (atom {:shop {} :admin {}})
   :facts-cursors (atom {:shop (when shop-facts (lease/oldest-cursor shop-facts))
                         :admin (when admin-facts (lease/oldest-cursor admin-facts))})
   :last-consumed (atom {:shop {} :admin {}})
   :consumed-challenges (atom {})})

(defn- drain-facts!
  [fx surface facts-handle]
  (when facts-handle
    (let [cur (or (get @(:facts-cursors fx) surface)
                  (lease/oldest-cursor facts-handle))
          r (lease/drain facts-handle cur)]
      (swap! (:facts-cursors fx) assoc surface (:cursor r))
      (doseq [f (:values r)
              :when (= :consumption (facts/fact-kind f))]
        (swap! (:last-consumed fx) assoc-in [surface (:dao.star/lineage f)]
               (:dao.star/predecessor f))))))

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
  [fx lineage effect]
  (let [st (:store fx)
        clock-fn (:clock-fn fx)
        oauth-verifier (:oauth-verifier fx)]
    (try
      (case (:op effect)
        "verify-wallet-login"
        (try
          (let [verified-wallet (verify-session-wallet-login!
                                  fx :shop lineage
                                  (:wallet effect)
                                  (:wallet-proof effect)
                                  (:wallet-challenge effect))
                au {:provider "pera"}
                {:keys [basket-id merged]} (load-and-merge-basket!
                                             st clock-fn verified-wallet au
                                             (:basket-id effect) (:cart effect))]
            {:wallet-verified verified-wallet
             :cart merged
             :basket-id basket-id})
          (catch #?(:clj clojure.lang.ExceptionInfo :default Exception) e
            {:wallet-rejected (or (:reason (ex-data e)) (.getMessage e))})
          (catch #?(:clj Throwable :default Exception) e
            {:wallet-rejected (str "Wallet verification failed: " (.getMessage e))}))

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
        {:order-rejected (str "Order failed: " (.getMessage e))}))))

(defn- handle-admin-effect
  [fx lineage effect]
  (let [st (:store fx)]
    (if (= "verify-wallet-login" (:op effect))
      (try
        (let [verified-wallet (verify-session-wallet-login!
                                fx :admin lineage
                                (:wallet effect)
                                (:wallet-proof effect)
                                (:wallet-challenge effect))]
          (when-not (store/admin-authorized? st verified-wallet)
            (throw (ex-info "Unauthorized merchant wallet"
                            {:reason "Please connect an authorized Merchant Pera Wallet first."})))
          {:wallet-verified verified-wallet})
        (catch #?(:clj clojure.lang.ExceptionInfo :default Exception) e
          {:wallet-rejected (or (:reason (ex-data e)) (.getMessage e))})
        (catch #?(:clj Throwable :default Exception) e
          {:wallet-rejected (str "Wallet verification failed: " (.getMessage e))}))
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
          {:admin-rejected (str "Action failed: " (.getMessage e))})))))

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
          (when-let [reply (handler lineage (:effect model))]
            (send-confirm! drv lineage (:effect-secret fx) reply)))))))

(defn step!
  "One explicit pass of the effects interpreter."
  [fx]
  (drain-facts! fx :shop (:shop-facts fx))
  (drain-facts! fx :admin (:admin-facts fx))
  (drain-driver! fx :shop (:shop-driver fx) #(handle-shop-effect fx %1 %2))
  (drain-driver! fx :admin (:admin-driver fx) #(handle-admin-effect fx %1 %2))
  fx)
