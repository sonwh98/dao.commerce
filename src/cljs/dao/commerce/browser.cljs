(ns dao.commerce.browser
  "Browser host for Flourish (`dao.commerce`).
   Runs `dao.commerce.client-program` inside `yin.vm.debruijn.register` in the
   browser and interprets its emitted stream effects into DOM updates,
   Google/Facebook/Pera Wallet Connect flows, 15-minute idle auto-logout, and
   Datastar POST `/k/<token>` signals."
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

(def ^:private storage-key "flourish.auth")
(def ^:private wallet-storage-key "flourish.wallet")

(defonce ^:private runtime-state
  (atom {:vm nil
         :vm-in nil
         :vm-out nil
         :out-cursor nil
         :pera-wallet nil
         :connected-address nil
         :dev-provider nil
         :last-activity-dispatch 0}))

(defn- ring!
  [cap]
  (:dao.stream/handle (ring/create! {:dao.stream/type ring/transport-type
                                     ring/capacity-key cap})))

(defn- get-config
  []
  (let [^js root (.getElementById js/document "flourish-config")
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

(defn- post-signals!
  [signals]
  (if-let [url (get-action-url)]
    (js/fetch url #js {:method "POST"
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
  (set-modal-error! "")
  (when-let [^js providers (.getElementById js/document "login-providers")]
    (set! (.. providers -style -display) "flex"))
  (when-let [^js dev-form (.getElementById js/document "social-dev-form")]
    (set! (.. dev-form -style -display) "none")))

(defn- hide-modal!
  []
  (when-let [^js modal (.getElementById js/document "login-modal")]
    (set! (.. modal -style -display) "none")))

(defn- save-auth!
  [auth]
  (try
    (if auth
      (.setItem js/localStorage storage-key (js/JSON.stringify (clj->js auth)))
      (.removeItem js/localStorage storage-key))
    (catch :default _ nil)))

(defn- load-saved-auth
  []
  (try
    (when-let [raw (.getItem js/localStorage storage-key)]
      (js->clj (js/JSON.parse raw) :keywordize-keys true))
    (catch :default _ nil)))

(defn- disconnect-pera-sdk!
  []
  (let [^js pw (:pera-wallet @runtime-state)]
    (swap! runtime-state assoc :connected-address nil)
    (try (.removeItem js/localStorage wallet-storage-key) (catch :default _ nil))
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
      (let [{:keys [provider name email wallet]} eff]
        (hide-modal!)
        (save-auth! {:provider provider :name name :email email :wallet wallet
                     :lastActive (js/Date.now)})
        (if (= provider "pera")
          (do
            (swap! runtime-state assoc :connected-address wallet)
            (try (.setItem js/localStorage wallet-storage-key wallet) (catch :default _ nil))
            (post-signals! {:act "wallet-connect" :wallet wallet}))
          (post-signals! {:act "social-login"
                          :provider provider
                          :userName name
                          :userEmail email})))

      "sync-logout"
      (do
        (hide-modal!)
        (save-auth! nil)
        (-> (disconnect-pera-sdk!)
            (.then (fn [_] (post-signals! {:act "logout"})))))

      "idle-logout"
      (do
        (hide-modal!)
        (save-auth! nil)
        (-> (disconnect-pera-sdk!)
            (.then (fn [_]
                     (set-status-banner! (or (:reason eff) "Signed out after 15 minutes of inactivity."))
                     (post-signals! {:act "idle-logout"})))))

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
;; Provider Integrations (Google, Facebook, Pera Wallet Connect)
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

(defn- open-dev-social-form!
  [provider]
  (swap! runtime-state assoc :dev-provider provider)
  (when-let [^js providers (.getElementById js/document "login-providers")]
    (set! (.. providers -style -display) "none"))
  (when-let [^js dev-form (.getElementById js/document "social-dev-form")]
    (set! (.. dev-form -style -display) "block"))
  (when-let [^js hint (.getElementById js/document "social-dev-hint")]
    (set! (.-textContent hint)
          (str "Continue with " (str/capitalize provider)
               " (dev mode — set FLOURISH_" (str/upper-case provider)
               (if (= provider "google") "_CLIENT_ID" "_APP_ID")
               " for live OAuth).")))
  (when-let [^js name-el (.getElementById js/document "social-name")]
    (.focus name-el)))

(defn- load-external-script!
  [src]
  (js/Promise.
    (fn [resolve reject]
      (if (.querySelector js/document (str "script[src=\"" src "\"]"))
        (resolve true)
        (let [^js s (.createElement js/document "script")]
          (set! (.-src s) src)
          (set! (.-async s) true)
          (set! (.-onload s) (fn [] (resolve true)))
          (set! (.-onerror s) (fn [e] (reject e)))
          (.appendChild (.-head js/document) s))))))

(defn- decode-jwt-payload
  [jwt]
  (try
    (let [part (second (str/split (str jwt) #"\."))
          padded (-> part (str/replace "-" "+") (str/replace "_" "/"))]
      (js->clj (js/JSON.parse (js/atob padded)) :keywordize-keys true))
    (catch :default _ {})))

(defn login-google!
  []
  (set-modal-error! "")
  (let [cid (:google-client-id (get-config))]
    (if (str/blank? cid)
      (open-dev-social-form! "google")
      (-> (load-external-script! "https://accounts.google.com/gsi/client")
          (.then (fn [_]
                   (let [^js g-id (.. js/window -google -accounts -id)]
                     (.initialize g-id #js {:client_id cid
                                            :callback (fn [^js resp]
                                                        (let [claims (decode-jwt-payload (.-credential resp))]
                                                          (dispatch-vm! {:op "login"
                                                                         :provider "google"
                                                                         :name (or (:name claims) "Google User")
                                                                         :email (or (:email claims) "")
                                                                         :wallet ""
                                                                         :now-ms (js/Date.now)})))})
                     (.prompt g-id))))
          (.catch (fn [_]
                    (set-modal-error! "Could not load Google Sign-In. Falling back to local login.")
                    (open-dev-social-form! "google")))))))

(defn login-facebook!
  []
  (set-modal-error! "")
  (let [app-id (:facebook-app-id (get-config))]
    (if (str/blank? app-id)
      (open-dev-social-form! "facebook")
      (-> (load-external-script! "https://connect.facebook.net/en_US/sdk.js")
          (.then (fn [_]
                   (let [^js fb (.-FB js/window)]
                     (.init fb #js {:appId app-id :cookie true :xfbml false :version "v19.0"})
                     (.login fb
                             (fn [^js resp]
                               (if (.-authResponse resp)
                                 (.api fb "/me" #js {:fields "name,email"}
                                       (fn [^js profile]
                                         (dispatch-vm! {:op "login"
                                                        :provider "facebook"
                                                        :name (or (.-name profile) "Facebook User")
                                                        :email (or (.-email profile) "")
                                                        :wallet ""
                                                        :now-ms (js/Date.now)})))
                                 (set-modal-error! "Facebook login was cancelled.")))
                             #js {:scope "public_profile,email"}))))
          (.catch (fn [_]
                    (set-modal-error! "Could not load Facebook SDK. Falling back to local login.")
                    (open-dev-social-form! "facebook")))))))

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
                            (set-status-banner! "")
                            (when (and accounts (pos? (.-length accounts)))
                              (let [addr (aget accounts 0)]
                                (dispatch-vm! {:op "login"
                                               :provider "pera"
                                               :name ""
                                               :email ""
                                               :wallet addr
                                               :now-ms (js/Date.now)}))))))))
      (.catch (fn [^js err]
                (let [^js data (when err (.-data err))
                      closed? (= "CONNECT_MODAL_CLOSED" (when data (.-type data)))]
                  (set-status-banner! "")
                  (when-not closed?
                    (set-modal-error! (str "Could not connect to Pera Wallet: "
                                           (or (when err (.-message err)) "cancelled")))))))))

(defn submit-dev-social!
  []
  (let [provider (or (:dev-provider @runtime-state) "google")
        ^js name-el (.getElementById js/document "social-name")
        ^js email-el (.getElementById js/document "social-email")
        name-val (str/trim (or (when name-el (.-value name-el)) ""))
        email-val (str/trim (or (when email-el (.-value email-el)) ""))]
    (if (str/blank? email-val)
      (set-modal-error! "Please enter an email address to sign in.")
      (dispatch-vm! {:op "login"
                     :provider provider
                     :name (if (str/blank? name-val) (first (str/split email-val #"@")) name-val)
                     :email email-val
                     :wallet ""
                     :now-ms (js/Date.now)}))))

(defn back-to-providers!
  []
  (set-modal-error! "")
  (when-let [^js providers (.getElementById js/document "login-providers")]
    (set! (.. providers -style -display) "flex"))
  (when-let [^js dev-form (.getElementById js/document "social-dev-form")]
    (set! (.. dev-form -style -display) "none")))

(defn pay-and-submit-order!
  [total-micro-algo summary-text]
  (let [{:keys [network merchant-wallet]} (get-config)
        addr (:connected-address @runtime-state)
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
      (str/blank? addr)
      (set-status-banner! "Please connect your Pera Wallet first to pay." true)

      (or (str/blank? recipient) (str/blank? phone) (str/blank? address))
      (set-status-banner! "Please fill in your recipient name, phone number, and Da Lat delivery address." true)

      :else
      (do
        (set-status-banner! "Preparing Algorand payment transaction...")
        (-> (js/Promise.all #js [(get-pera-wallet) (import-module "algosdk")])
            (.then (fn [arr]
                     (let [^js pw (aget arr 0)
                           ^js mod (aget arr 1)
                           ^js algosdk (or (.-default mod) mod)
                           algod-url (get algod-urls network (get algod-urls "testnet"))
                           Algodv2 (.-Algodv2 algosdk)
                           ^js algod (new Algodv2 "" algod-url "")
                           ^js req (.getTransactionParams algod)]
                       (-> (.do req)
                           (.then (fn [params]
                                    (let [note-bytes (.encode (js/TextEncoder.) (str "Flourish Bakery: " summary-text))
                                          txn (.makePaymentTxnWithSuggestedParamsFromObject
                                                algosdk
                                                #js {:from addr
                                                     :to merchant-wallet
                                                     :amount (js/Number total-micro-algo)
                                                     :note note-bytes
                                                     :suggestedParams params})]
                                      (set-status-banner! "Please approve the payment in your Pera Wallet app...")
                                      (-> (.signTransaction pw #js [#js [#js {:txn txn :signers #js [addr]}]])
                                          (.then (fn [signed]
                                                   (set-status-banner! (str "Broadcasting payment to Algorand " network "..."))
                                                   (let [^js send-req (.sendRawTransaction algod signed)]
                                                     (.do send-req))))
                                          (.then (fn [^js res]
                                                   (let [tx-id (.-txId res)]
                                                     (set-status-banner! "")
                                                     (post-signals! {:act "submit-order"
                                                                     :wallet addr
                                                                     :txId tx-id
                                                                     :recipient recipient
                                                                     :phone phone
                                                                     :deliveryArea area
                                                                     :deliveryAddress address
                                                                     :notes notes}))))))))))))
            (.catch (fn [^js err]
                      (set-status-banner!
                        (str "Payment was not completed: " (or (when err (.-message err)) "rejected in Pera Wallet"))
                        true))))))))

(defn- restore-session!
  []
  (let [saved (load-saved-auth)
        idle-limit (:idle-timeout-ms (get-config))
        now (js/Date.now)]
    (when (and saved (:provider saved))
      (if (and (:lastActive saved) (>= (- now (:lastActive saved)) idle-limit))
        (save-auth! nil)
        (if (= "pera" (:provider saved))
          (-> (get-pera-wallet)
              (.then (fn [^js pw] (.reconnectSession pw)))
              (.then (fn [^js accounts]
                       (when (and accounts (pos? (.-length accounts)))
                         (dispatch-vm! {:op "login"
                                        :provider "pera"
                                        :name ""
                                        :email ""
                                        :wallet (aget accounts 0)
                                        :now-ms (js/Date.now)}))))
              (.catch (fn [_] nil)))
          (dispatch-vm! {:op "login"
                         :provider (:provider saved)
                         :name (or (:name saved) "")
                         :email (or (:email saved) "")
                         :wallet ""
                         :now-ms (js/Date.now)}))))))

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
    (set! (.-FlourishAuth js/window)
          #js {:openModal (fn [] (dispatch-vm! {:op "open-modal" :now-ms (js/Date.now)}))
               :closeModal (fn [] (dispatch-vm! {:op "close-modal" :now-ms (js/Date.now)}))
               :loginGoogle login-google!
               :loginFacebook login-facebook!
               :loginPera login-pera!
               :submitDevSocial submit-dev-social!
               :backToProviders back-to-providers!
               :logout (fn [] (dispatch-vm! {:op "logout" :now-ms (js/Date.now)}))})
    (set! (.-FlourishPera js/window)
          #js {:connect login-pera!
               :disconnect (fn [] (dispatch-vm! {:op "logout" :now-ms (js/Date.now)}))
               :payAndSubmitOrder pay-and-submit-order!})
    (wire-activity-and-idle-timer!)
    (js/setTimeout
      (fn []
        (when (get-action-url)
          (restore-session!)))
      450)))
