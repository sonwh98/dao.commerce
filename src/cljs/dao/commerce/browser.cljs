(ns dao.commerce.browser
  "Browser host for `dao.commerce`.
   Runs `dao.commerce.client-program` inside `yin.vm.debruijn.register` in the
   browser and interprets its emitted stream effects into DOM updates,
   real Google OAuth 2.0, real Facebook Login, real Pera Wallet Connect,
   15-minute idle auto-logout, and Datastar POST `/k/<token>` signals."
  (:require [clojure.string :as str]
            [dao.commerce.client-program :as client-program]
            [dao.star.lease :as lease]
            [dao.stream :as stream]
            [dao.stream.ringbuffer :as ring]
            [yin.vm :as vm]))

(def ^:private algod-urls
  {"testnet" "https://testnet-api.algonode.cloud"
   "mainnet" "https://mainnet-api.algonode.cloud"})

(def ^:private chain-ids
  {"testnet" 416002
   "mainnet" 416001})

(def ^:private storage-key "dao.commerce.auth")
(def ^:private wallet-storage-key "dao.commerce.wallet")
(def ^:private basket-storage-key "dao.commerce.basket-id")

(defn- get-or-create-basket-id!
  []
  (try
    (or (.getItem js/localStorage basket-storage-key)
        (let [bid (str "guest-" (random-uuid))]
          (.setItem js/localStorage basket-storage-key bid)
          bid))
    (catch :default _ "guest-default")))

(defonce ^:private runtime-state
  (atom {:vm nil
         :vm-in nil
         :vm-out nil
         :out-cursor nil
         :pera-wallet nil
         :connected-address nil
         :active-provider nil
         :active-token nil
         :fb-inited? false
         :last-activity-dispatch 0}))

(defn- ring!
  [cap]
  (:dao.stream/handle (ring/create! {:dao.stream/type ring/transport-type
                                     ring/capacity-key cap})))

(defn- get-config
  []
  (let [^js root (.getElementById js/document "dao-commerce-config")
        ^js ds (when root (.-dataset root))]
    {:network (or (when ds (.-network ds)) "testnet")
     :merchant-wallet (or (when ds (.-merchantWallet ds)) "")
     :google-client-id (or (when ds (.-googleClientId ds)) "")
     :facebook-app-id (or (when ds (.-facebookAppId ds)) "")
     :idle-timeout-ms (let [raw (when ds (.-idleTimeoutMs ds))
                            n (when raw (js/parseInt raw 10))]
                        (if (and n (not (js/isNaN n)) (pos? n))
                          n
                          client-program/default-idle-timeout-ms))
     :base-path (or (when ds (.-basePath ds)) "")}))

(defn- get-action-url
  []
  (when-let [^js el (.querySelector js/document "[data-token]")]
    (let [token (.getAttribute el "data-token")
          base (:base-path (get-config))]
      (str base "/k/" token))))

(defn- get-wallet-challenge
  []
  (when-let [^js el (.querySelector js/document "[data-wallet-challenge]")]
    (.getAttribute el "data-wallet-challenge")))

(defn- get-verified-wallet
  []
  (when-let [^js el (.querySelector js/document "[data-verified-wallet]")]
    (str/trim (or (.getAttribute el "data-verified-wallet") ""))))

(defn- post-signals!
  [signals]
  (if-let [url (get-action-url)]
    (js/fetch url #js {:method "POST"
                       :keepalive true
                       :headers #js {"Content-Type" "application/json"}
                       :body (js/JSON.stringify (clj->js signals))})
    (js/Promise.resolve nil)))

(defn- set-status-banner!
  ([msg] (set-status-banner! msg false))
  ([msg error?]
   (when-let [^js el (.getElementById js/document "pera-status")]
     (set! (.-textContent el) (or msg ""))
     (set! (.. el -style -display) (if (str/blank? msg) "none" "block"))
     (set! (.-className el) (if error? "notice error" "notice")))))

(defn- set-modal-error!
  [msg]
  (when-let [^js el (.getElementById js/document "login-modal-error")]
    (set! (.-textContent el) (or msg ""))
    (set! (.. el -style -display) (if (str/blank? msg) "none" "block"))))

(defn- show-modal!
  []
  (when-let [^js modal (.getElementById js/document "login-modal")]
    (set! (.. modal -style -display) "flex"))
  (set-modal-error! ""))

(defn- hide-modal!
  []
  (when-let [^js modal (.getElementById js/document "login-modal")]
    (set! (.. modal -style -display) "none")))

(defn- save-auth!
  [auth]
  (try
    (if auth
      (.setItem js/localStorage storage-key (js/JSON.stringify (clj->js auth)))
      (do
        (.removeItem js/localStorage storage-key)
        (.removeItem js/localStorage wallet-storage-key)
        (.removeItem js/localStorage basket-storage-key)
        (.removeItem js/localStorage "flourish.auth")
        (.removeItem js/localStorage "flourish.wallet")))
    (catch :default _ nil)))

(defn- load-saved-auth
  []
  (try
    (when-let [raw (.getItem js/localStorage storage-key)]
      (js->clj (js/JSON.parse raw) :keywordize-keys true))
    (catch :default _ nil)))

(defn- disconnect-providers!
  []
  (let [{:keys [pera-wallet active-provider active-token]} @runtime-state
        ^js pw pera-wallet]
    (swap! runtime-state assoc
           :connected-address nil
           :active-provider nil
           :active-token nil)
    (try (.removeItem js/localStorage wallet-storage-key) (catch :default _ nil))
    ;; Revoke Google token if signed in via Google
    (when (and (= active-provider "google") (not (str/blank? active-token)))
      (try
        (when-let [^js g (.-google js/window)]
          (when-let [^js accts (.-accounts g)]
            (when-let [^js oauth2 (.-oauth2 accts)]
              (.revoke oauth2 active-token (fn [] nil)))))
        (catch :default _ nil)))
    ;; Logout Facebook SDK session if signed in via Facebook
    (when (= active-provider "facebook")
      (try
        (when-let [^js fb (.-FB js/window)]
          (.logout fb (fn [] nil)))
        (catch :default _ nil)))
    ;; Disconnect Pera Wallet if connected
    (if pw
      (-> (.disconnect pw) (.catch (fn [_] nil)))
      (js/Promise.resolve nil))))

(defn- execute-effect!
  [eff]
  (when (map? eff)
    (case (:op eff)
      "show-modal"
      (show-modal!)

      "hide-modal"
      (hide-modal!)

      "sync-login"
      (let [{:keys [provider name email wallet token challenge]} eff]
        (hide-modal!)
        (swap! runtime-state assoc
               :active-provider provider
               :active-token token)
        (save-auth! {:provider provider :name name :email email
                     :wallet wallet :token (if (= provider "pera") "" token)
                     :lastActive (js/Date.now)})
        (let [bid (get-or-create-basket-id!)]
          (if (= provider "pera")
            (do
              (swap! runtime-state assoc :connected-address wallet)
              (try (.setItem js/localStorage wallet-storage-key wallet) (catch :default _ nil))
              (post-signals! {:act "wallet-connect"
                              :wallet wallet
                              :walletProof token
                              :walletChallenge challenge
                              :basketId bid}))
            (post-signals! {:act "social-login"
                            :provider provider
                            :accessToken token
                            :basketId bid
                            :userName name
                            :userEmail email}))))

      "sync-logout"
      (let [base (:base-path (get-config))
            target (if (str/blank? base) "/" base)
            finish! (fn [] (.replace (.-location js/window) target))]
        (hide-modal!)
        (save-auth! nil)
        (try (.setItem js/sessionStorage "dao.commerce.flash" "Signed out.") (catch :default _ nil))
        (-> (js/Promise.race
              #js [(-> (disconnect-providers!)
                       (.then (fn [_] (post-signals! {:act "logout"})))
                       (.catch (fn [_] nil)))
                   (js/Promise. (fn [resolve] (js/setTimeout resolve 350)))])
            (.finally finish!)))

      "idle-logout"
      (let [msg (or (:reason eff) "Signed out after 15 minutes of inactivity.")
            base (:base-path (get-config))
            target (if (str/blank? base) "/" base)
            finish! (fn [] (.replace (.-location js/window) target))]
        (hide-modal!)
        (save-auth! nil)
        (try (.setItem js/sessionStorage "dao.commerce.flash" msg) (catch :default _ nil))
        (-> (js/Promise.race
              #js [(-> (disconnect-providers!)
                       (.then (fn [_] (post-signals! {:act "idle-logout"})))
                       (.catch (fn [_] nil)))
                   (js/Promise. (fn [resolve] (js/setTimeout resolve 350)))])
            (.finally finish!)))

      nil)))

(defn dispatch-vm!
  "Append an event to the browser `yin.vm.debruijn.register` VM's `in` stream,
   step the register VM, drain `out`, and interpret any emitted effect."
  [event]
  (let [{:keys [vm vm-in vm-out out-cursor]} @runtime-state]
    (when (and vm vm-in vm-out)
      (stream/append! vm-in event)
      (let [next-vm (vm/run vm)
            {:keys [cursor values]} (lease/drain vm-out out-cursor)]
        (swap! runtime-state assoc :vm next-vm :out-cursor cursor)
        (doseq [out-msg values
                :when (map? out-msg)]
          (execute-effect! (:effect out-msg)))))))

;; ---------------------------------------------------------------------------
;; Real Provider Integrations (Google OAuth 2.0, Facebook Login, Pera Wallet)
;; ---------------------------------------------------------------------------

(defn- import-module
  [spec]
  ((js/Function. "s" "return import(s)") spec))

(defn- get-pera-wallet
  []
  (if-let [pw (:pera-wallet @runtime-state)]
    (js/Promise.resolve pw)
    (-> (import-module "@perawallet/connect")
        (.then (fn [^js mod]
                 (let [Ctor (.-PeraWalletConnect mod)
                       net (:network (get-config))
                       pw (new Ctor #js {:chainId (get chain-ids net 416002)
                                         :shouldShowSignTxnToast true})]
                   (swap! runtime-state assoc :pera-wallet pw)
                   pw))))))

(defn- load-external-script!
  [src]
  (js/Promise.
    (fn [resolve reject]
      (if (.querySelector js/document (str "script[src=\"" src "\"]"))
        (resolve true)
        (let [^js s (.createElement js/document "script")]
          (set! (.-src s) src)
          (set! (.-async s) true)
          (set! (.-defer s) true)
          (set! (.-onload s) (fn [] (resolve true)))
          (set! (.-onerror s) (fn [e] (reject e)))
          (.appendChild (.-head js/document) s))))))

(defn login-google!
  "Initiate a real Google OAuth 2.0 popup via Google Identity Services
   (`google.accounts.oauth2.initTokenClient`), fetch the verified Google profile,
   and feed the real OAuth token into the `yin.vm.debruijn.register` VM."
  []
  (set-modal-error! "")
  (let [cid (str/trim (:google-client-id (get-config)))]
    (if (str/blank? cid)
      (set-modal-error!
        "Google login is not configured. Set DAO_COMMERCE_GOOGLE_CLIENT_ID to your Google OAuth 2.0 Web Client ID and restart the server.")
      (-> (load-external-script! "https://accounts.google.com/gsi/client")
          (.then (fn [_]
                   (let [^js g (.-google js/window)
                         ^js accts (when g (.-accounts g))
                         ^js oauth2 (when accts (.-oauth2 accts))]
                     (if-not oauth2
                       (set-modal-error! "Google Identity Services failed to initialize.")
                       (let [^js client
                             (.initTokenClient
                               oauth2
                               #js {:client_id cid
                                    :scope "openid email profile"
                                    :callback
                                    (fn [^js resp]
                                      (if (or (nil? resp) (.-error resp) (str/blank? (.-access_token resp)))
                                        (set-modal-error!
                                          (str "Google sign-in failed: "
                                               (or (when resp (.-error_description resp))
                                                   (when resp (.-error resp))
                                                   "cancelled")))
                                        (let [tok (.-access_token resp)]
                                          (-> (js/fetch "https://www.googleapis.com/oauth2/v3/userinfo"
                                                        #js {:headers #js {"Authorization" (str "Bearer " tok)}})
                                              (.then (fn [^js r]
                                                       (if (.-ok r)
                                                         (.json r)
                                                         (js/Promise.reject (js/Error. "Unable to read Google profile")))))
                                              (.then (fn [^js profile]
                                                       (dispatch-vm! {:op "login"
                                                                      :provider "google"
                                                                      :name (or (.-name profile) "Google User")
                                                                      :email (or (.-email profile) "")
                                                                      :token tok
                                                                      :wallet ""
                                                                      :now-ms (js/Date.now)})))
                                              (.catch (fn [^js err]
                                                        (set-modal-error!
                                                          (str "Google profile lookup failed: "
                                                               (or (when err (.-message err)) "network error")))))))))
                                    :error_callback
                                    (fn [^js err]
                                      (let [t (when err (.-type err))]
                                        (when (not= t "popup_closed")
                                          (set-modal-error!
                                            (str "Google sign-in popup error: " (or t "blocked"))))))})]
                         (.requestAccessToken client #js {:prompt "select_account"}))))))
          (.catch (fn [_]
                    (set-modal-error! "Could not load Google Identity Services (https://accounts.google.com/gsi/client).")))))))

(defn login-facebook!
  "Initiate a real Facebook Login dialog via the official Facebook JS SDK,
   fetch the user's profile via Graph API `/me`, and feed the real access token
   into the `yin.vm.debruijn.register` VM."
  []
  (set-modal-error! "")
  (let [app-id (str/trim (:facebook-app-id (get-config)))]
    (if (str/blank? app-id)
      (set-modal-error!
        "Facebook login is not configured. Set DAO_COMMERCE_FACEBOOK_APP_ID to your Meta App ID and restart the server.")
      (-> (load-external-script! "https://connect.facebook.net/en_US/sdk.js")
          (.then (fn [_]
                   (let [^js fb (.-FB js/window)]
                     (if-not fb
                       (set-modal-error! "Facebook SDK failed to initialize.")
                       (do
                         (when-not (:fb-inited? @runtime-state)
                           (.init fb #js {:appId app-id
                                          :cookie true
                                          :xfbml false
                                          :version "v21.0"})
                           (swap! runtime-state assoc :fb-inited? true))
                         (.login fb
                                 (fn [^js resp]
                                   (let [^js auth-resp (when resp (.-authResponse resp))
                                         tok (when auth-resp (.-accessToken auth-resp))]
                                     (if (str/blank? tok)
                                       (set-modal-error! "Facebook login was cancelled or not authorized.")
                                       (.api fb "/me" #js {:fields "id,name,email"}
                                             (fn [^js profile]
                                               (if (or (nil? profile) (.-error profile))
                                                 (set-modal-error! "Could not retrieve Facebook profile.")
                                                 (dispatch-vm! {:op "login"
                                                                :provider "facebook"
                                                                :name (or (.-name profile) "Facebook User")
                                                                :email (or (.-email profile) "")
                                                                :token tok
                                                                :wallet ""
                                                                :now-ms (js/Date.now)})))))))
                                 #js {:scope "public_profile,email"}))))))
          (.catch (fn [_]
                    (set-modal-error! "Could not load Facebook Login SDK (https://connect.facebook.net/en_US/sdk.js).")))))))

(defn- bytes->base64
  [^js u8]
  (let [n (.-length u8)
        chunks #js []]
    (dotimes [i n]
      (.push chunks (.fromCharCode js/String (aget u8 i))))
    (js/btoa (.join chunks ""))))

(defn- sign-wallet-challenge!
  [^js pw addr]
  (let [challenge (get-wallet-challenge)]
    (cond
      (str/blank? challenge)
      (js/Promise.reject (js/Error. "Missing session wallet login challenge."))

      (not (fn? (.-signData pw)))
      (js/Promise.reject (js/Error. "Connected Pera Wallet does not support signData ownership proof."))

      :else
      (let [data-bytes (.encode (js/TextEncoder.) challenge)]
        (set-status-banner! "Please approve the sign-in ownership proof in Pera Wallet...")
        (-> (.signData pw #js [#js {:data data-bytes :message "Sign in to dao.commerce"}] addr)
            (.then (fn [^js sigs]
                     (if (and sigs (pos? (.-length sigs)))
                       {:challenge challenge :proof (bytes->base64 (aget sigs 0))}
                       (js/Promise.reject (js/Error. "Pera Wallet returned an empty signature.")))))))))) 

(defn login-pera!
  []
  (set-modal-error! "")
  (set-status-banner! "Opening Pera Wallet Connect...")
  (-> (get-pera-wallet)
      (.then (fn [^js pw]
               (-> (.connect pw)
                   (.then (fn [^js accounts]
                            (when-let [^js conn (.-connector pw)]
                              (.on conn "disconnect" (fn [] (dispatch-vm! {:op "logout" :now-ms (js/Date.now)}))))
                            (when (and accounts (pos? (.-length accounts)))
                              (let [addr (aget accounts 0)]
                                (-> (sign-wallet-challenge! pw addr)
                                    (.then (fn [{:keys [challenge proof]}]
                                             (set-status-banner! "")
                                             (dispatch-vm! {:op "login"
                                                            :provider "pera"
                                                            :name ""
                                                            :email ""
                                                            :token proof
                                                            :challenge challenge
                                                            :wallet addr
                                                            :now-ms (js/Date.now)})))))))))))
      (.catch (fn [^js err]
                (let [^js data (when err (.-data err))
                      closed? (= "CONNECT_MODAL_CLOSED" (when data (.-type data)))]
                  (set-status-banner! "")
                  (when-not closed?
                    (set-modal-error! (str "Could not verify Pera Wallet: "
                                           (or (when err (.-message err)) "cancelled")))))))))

(defn pay-and-submit-order-with-deps!
  "Execute Algorand payment and order submission with injectable dependencies
   for deterministic browser-host testing. Verifies the server-confirmed session
   wallet both on entry and again after Pera `signTransaction` resolves before
   broadcasting `sendRawTransaction`."
  [total-micro-algo summary-text {:keys [get-pera-wallet-fn import-algosdk-fn post-signals-fn set-status-fn]
                                  :or {get-pera-wallet-fn get-pera-wallet
                                       import-algosdk-fn #(import-module "algosdk")
                                       post-signals-fn post-signals!
                                       set-status-fn set-status-banner!}}]
  (let [{:keys [network merchant-wallet]} (get-config)
        expected-addr (:connected-address @runtime-state)
        verified-wallet (get-verified-wallet)
        expected-action-url (get-action-url)
        session-still-authorized? (fn []
                                    (and (not (str/blank? expected-addr))
                                         (not (str/blank? expected-action-url))
                                         (= expected-addr (:connected-address @runtime-state))
                                         (= expected-addr (get-verified-wallet))
                                         (= expected-action-url (get-action-url))))
        ^js r-el (.getElementById js/document "order-recipient")
        ^js p-el (.getElementById js/document "order-phone")
        ^js a-el (.getElementById js/document "order-area")
        ^js ad-el (.getElementById js/document "order-address")
        ^js n-el (.getElementById js/document "order-notes")
        recipient (str/trim (or (when r-el (.-value r-el)) ""))
        phone (str/trim (or (when p-el (.-value p-el)) ""))
        area (or (when a-el (.-value a-el)) "Da Lat — Xuan Truong")
        address (str/trim (or (when ad-el (.-value ad-el)) ""))
        notes (str/trim (or (when n-el (.-value n-el)) ""))]
    (cond
      (or (str/blank? expected-addr)
          (str/blank? verified-wallet)
          (str/blank? expected-action-url)
          (not= expected-addr verified-wallet))
      (do
        (set-status-fn "Please verify your Pera Wallet sign-in before paying." true)
        (js/Promise.resolve {:broadcasted? false :reason :unverified-entry}))

      (or (str/blank? recipient) (str/blank? phone) (str/blank? address))
      (do
        (set-status-fn "Please fill in your recipient name, phone number, and Da Lat delivery address." true)
        (js/Promise.resolve {:broadcasted? false :reason :missing-delivery}))

      :else
      (do
        (set-status-fn "Preparing Algorand payment transaction...")
        (-> (js/Promise.all #js [(get-pera-wallet-fn) (import-algosdk-fn)])
            (.then (fn [arr]
                     (if-not (session-still-authorized?)
                       (do
                         (set-status-fn "Wallet session changed before signing. Payment cancelled." true)
                         {:broadcasted? false :reason :session-changed-before-sign})
                       (let [^js pw (aget arr 0)
                             ^js mod (aget arr 1)
                             ^js algosdk (or (.-default mod) mod)
                             algod-url (get algod-urls network (get algod-urls "testnet"))
                             Algodv2 (.-Algodv2 algosdk)
                             ^js algod (new Algodv2 "" algod-url "")
                             ^js req (.getTransactionParams algod)]
                         (-> (.do req)
                             (.then (fn [params]
                                      (if-not (session-still-authorized?)
                                        (do
                                          (set-status-fn "Wallet session changed before signing. Payment cancelled." true)
                                          {:broadcasted? false :reason :session-changed-before-sign})
                                        (let [note-bytes (.encode (js/TextEncoder.) (str "dao.commerce: " summary-text))
                                              txn (.makePaymentTxnWithSuggestedParamsFromObject
                                                    algosdk
                                                    #js {:from expected-addr
                                                         :to merchant-wallet
                                                         :amount (js/Number total-micro-algo)
                                                         :note note-bytes
                                                         :suggestedParams params})]
                                          (set-status-fn "Please approve the payment in your Pera Wallet app...")
                                          (-> (.signTransaction pw #js [#js [#js {:txn txn :signers #js [expected-addr]}]])
                                              (.then (fn [signed]
                                                       (if-not (session-still-authorized?)
                                                         (do
                                                           (set-status-fn "Wallet session changed during signing. Payment broadcast aborted." true)
                                                           {:broadcasted? false :reason :session-changed-before-broadcast})
                                                         (do
                                                           (set-status-fn (str "Broadcasting payment to Algorand " network "..."))
                                                           (let [^js send-req (.sendRawTransaction algod signed)]
                                                             (-> (.do send-req)
                                                                 (.then (fn [^js res]
                                                                          (let [tx-id (.-txId res)]
                                                                            (set-status-fn "")
                                                                            (post-signals-fn {:act "submit-order"
                                                                                              :wallet expected-addr
                                                                                              :txId tx-id
                                                                                              :recipient recipient
                                                                                              :phone phone
                                                                                              :deliveryArea area
                                                                                              :deliveryAddress address
                                                                                              :notes notes})
                                                                            {:broadcasted? true :tx-id tx-id})))))))))))))))))))
            (.catch (fn [^js err]
                      (set-status-fn
                        (str "Payment was not completed: " (or (when err (.-message err)) "rejected in Pera Wallet"))
                        true)
                      {:broadcasted? false :reason :error})))))))

(defn pay-and-submit-order!
  [total-micro-algo summary-text]
  (pay-and-submit-order-with-deps! total-micro-algo summary-text {}))

(defn- restore-session!
  []
  (let [saved (load-saved-auth)
        idle-limit (:idle-timeout-ms (get-config))
        now (js/Date.now)
        bid (get-or-create-basket-id!)
        attach-guest! (fn [] (post-signals! {:act "attach-basket" :basketId bid}))]
    (if (and saved (:provider saved))
      (if (and (:lastActive saved) (>= (- now (:lastActive saved)) idle-limit))
        (do (save-auth! nil)
            (attach-guest!))
        (if (= "pera" (:provider saved))
          (-> (get-pera-wallet)
              (.then (fn [^js pw]
                       (-> (.reconnectSession pw)
                           (.then (fn [^js accounts]
                                    (if (and accounts (pos? (.-length accounts)))
                                      (let [addr (aget accounts 0)]
                                        (-> (sign-wallet-challenge! pw addr)
                                            (.then (fn [{:keys [challenge proof]}]
                                                     (set-status-banner! "")
                                                     (dispatch-vm! {:op "login"
                                                                    :provider "pera"
                                                                    :name ""
                                                                    :email ""
                                                                    :token proof
                                                                    :challenge challenge
                                                                    :wallet addr
                                                                    :now-ms (js/Date.now)}))) 
                                            (.catch (fn [_]
                                                      (set-status-banner! "")
                                                      (attach-guest!)))))
                                      (attach-guest!)))))))
              (.catch (fn [_] (attach-guest!))))
          (if-not (str/blank? (:token saved))
            (dispatch-vm! {:op "login"
                           :provider (:provider saved)
                           :name (or (:name saved) "")
                           :email (or (:email saved) "")
                           :token (:token saved)
                           :wallet ""
                           :now-ms (js/Date.now)})
            (attach-guest!))))
      (attach-guest!))))

(defn- wire-activity-and-idle-timer!
  []
  (let [on-activity
        (fn [_ev]
          (let [now (js/Date.now)
                last-sent (:last-activity-dispatch @runtime-state)]
            (when (>= (- now last-sent) 5000)
              (swap! runtime-state assoc :last-activity-dispatch now)
              (dispatch-vm! {:op "activity" :now-ms now}))))]
    (doseq [evt ["mousemove" "keydown" "click" "touchstart" "scroll"]]
      (.addEventListener js/window evt on-activity #js {:passive true}))
    (js/setInterval
      (fn []
        (dispatch-vm! {:op "tick" :now-ms (js/Date.now)}))
      10000)))

(defn ^:export init
  "Boot the `yin.vm.debruijn.register` client VM in the browser."
  []
  (let [vm-in (ring! 64)
        vm-out (ring! 64)
        {:keys [idle-timeout-ms]} (get-config)
        {:keys [machine]} (client-program/make-client-vm
                            {:in vm-in
                             :out vm-out
                             :idle-timeout-ms idle-timeout-ms})]
    (swap! runtime-state assoc
           :vm machine
           :vm-in vm-in
           :vm-out vm-out
           :out-cursor (lease/oldest-cursor vm-out))
    (set! (.-DaoCommerceAuth js/window)
          #js {:openModal (fn [] (dispatch-vm! {:op "open-modal" :now-ms (js/Date.now)}))
               :closeModal (fn [] (dispatch-vm! {:op "close-modal" :now-ms (js/Date.now)}))
               :loginGoogle login-google!
               :loginFacebook login-facebook!
               :loginPera login-pera!
               :logout (fn [] (dispatch-vm! {:op "logout" :now-ms (js/Date.now)}))})
    (set! (.-DaoCommercePera js/window)
          #js {:connect login-pera!
               :disconnect (fn [] (dispatch-vm! {:op "logout" :now-ms (js/Date.now)}))
               :payAndSubmitOrder pay-and-submit-order!})
    (try
      (when-let [flash (.getItem js/sessionStorage "dao.commerce.flash")]
        (.removeItem js/sessionStorage "dao.commerce.flash")
        (set-status-banner! flash))
      (catch :default _ nil))
    (wire-activity-and-idle-timer!)
    (when (get-action-url)
      (restore-session!))))
