(ns dao.commerce.chp-sync
  "Thin authoring CLI (`bb chp:sync`) for syncing `resources/views/*.chp` to a
   running `dao.commerce` peer via `GET /admin/chp/status` and `POST /admin/chp/publish`.

   Preserves the r6 single-minting-boundary and origin-recovery invariants:
   - Retains each minted immutable event envelope + blob locally BEFORE sending
     via atomic temp-file write + fsync + `ATOMIC_MOVE` rename.
   - Fails closed on corrupt/malformed local journal files (never silently resets
     pending work or origin clock).
   - Serializes concurrent local CLI invocations via per-journal JVM + OS file lock.
   - Recovers the origin's Lamport clock floor from BOTH its own retained mint
     history AND the peer's observed clock floor across all origins.
   - On retry of a pending/unacknowledged view, replays the exact retained
     envelope (never reminting a higher clock on transport retry).
   - Skips unchanged active views (idempotent no-op) while still allowing
     intentional republication after a withdrawal."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [dao.commerce.chp :as chp])
  (:import [java.io File]
           [java.net HttpURLConnection URL]
           [java.nio ByteBuffer]
           [java.nio.channels FileChannel]
           [java.nio.charset StandardCharsets]
           [java.nio.file CopyOption Files OpenOption StandardCopyOption StandardOpenOption]
           [java.util UUID]
           [java.util.concurrent ConcurrentHashMap]
           [java.util.concurrent.locks ReentrantLock])
  (:gen-class))

(def ^:private ^ConcurrentHashMap jvm-journal-locks
  (ConcurrentHashMap.))

(defn- jvm-lock-for
  ^ReentrantLock [^File lock-file]
  (let [k (.getCanonicalPath lock-file)]
    (.computeIfAbsent jvm-journal-locks k
                      (reify java.util.function.Function
                        (apply [_ _] (ReentrantLock.))))))

(defn- with-journal-lock
  "Serialize access to `state-file` across both threads in the same JVM and
   concurrent OS CLI processes using a sibling `.lock` file."
  [state-file f]
  (let [sf (io/file state-file)
        parent (or (.getParentFile sf) (io/file "."))
        _ (.mkdirs parent)
        lock-file (File. parent (str (.getName sf) ".lock"))
        jlock (jvm-lock-for lock-file)]
    (.lock jlock)
    (try
      (with-open [ch (FileChannel/open (.toPath lock-file)
                                       (into-array OpenOption
                                                   [StandardOpenOption/CREATE
                                                    StandardOpenOption/WRITE]))]
        (let [fl (.lock ch)]
          (try
            (f)
            (finally
              (.release fl)))))
      (finally
        (.unlock jlock)))))

(defn- valid-pending-entry?
  [own-clock [view-name entry]]
  (and (string? view-name)
       (not (str/blank? view-name))
       (map? entry)
       (try
         (let [ev (chp/validate-event (:event entry))
               blob (:blob entry)]
           (and (= view-name (:view-name ev))
                (<= (:clock ev) own-clock)
                (if (= :publish (:op ev))
                  (and (map? blob)
                       (= 1 (:chp/version blob))
                       (= "application/vnd.dao.chp+edn" (:chp/media-type blob))
                       (string? (:chp/source blob))
                       (= (:address ev) (chp/blob-address blob)))
                  (nil? blob))))
         (catch Throwable _ false))))

(defn- valid-sync-state?
  [m]
  (and (map? m)
       (chp/valid-clock? (:own-clock m))
       (map? (:pending m))
       (every? #(valid-pending-entry? (:own-clock m) %) (:pending m))))

(defn load-sync-state
  "Load the origin sync journal from `state-file`.
   - Returns `{:own-clock 0 :pending {}}` ONLY when the file does not exist.
   - Fails closed (`ex-info :reason :corrupt-sync-state`) when the file exists
     but is unreadable, unparseable, or contains any malformed pending entry."
  [state-file]
  (let [f (io/file state-file)]
    (if-not (.exists f)
      {:own-clock 0 :pending {}}
      (let [parsed (try
                     (chp/read-bounded-edn (slurp f :encoding "UTF-8")
                                           {:max-source-bytes (* 1024 1024)
                                            :max-nesting-depth 64
                                            :max-ast-nodes 32768})
                     (catch Throwable t
                       (throw (ex-info (str "Corrupt CHP origin journal: " (.getAbsolutePath f))
                                       {:reason :corrupt-sync-state
                                        :state-file (.getAbsolutePath f)}
                                       t))))]
        (when-not (valid-sync-state? parsed)
          (throw (ex-info (str "Malformed CHP origin journal: " (.getAbsolutePath f))
                          {:reason :corrupt-sync-state
                           :state-file (.getAbsolutePath f)})))
        parsed))))

(defn ^:private atomic-move!
  [src dst]
  (Files/move src dst
              (into-array CopyOption
                          [StandardCopyOption/ATOMIC_MOVE
                           StandardCopyOption/REPLACE_EXISTING])))

(defn save-sync-state!
  "Persist `state` atomically: write UTF-8 bytes to a sibling temp file, fsync
   via `FileChannel/force`, and atomically replace `state-file`. Fails closed
   if the filesystem refuses `ATOMIC_MOVE` (never falls back to non-atomic copy)."
  [state-file state]
  (when-not (valid-sync-state? state)
    (throw (ex-info "Refusing to persist malformed sync state"
                    {:reason :invalid-sync-state})))
  (let [f (io/file state-file)
        parent (or (.getParentFile f) (io/file "."))
        _ (.mkdirs parent)
        tmp (File. parent (str "." (.getName f) "." (UUID/randomUUID) ".tmp"))
        bs (.getBytes (pr-str state) StandardCharsets/UTF_8)]
    (try
      (with-open [ch (FileChannel/open (.toPath tmp)
                                       (into-array OpenOption
                                                   [StandardOpenOption/CREATE_NEW
                                                    StandardOpenOption/WRITE]))]
        (let [buf (ByteBuffer/wrap bs)]
          (while (.hasRemaining buf)
            (.write ch buf)))
        (.force ch true))
      (try
        (atomic-move! (.toPath tmp) (.toPath f))
        (catch java.nio.file.AtomicMoveNotSupportedException e
          (throw (ex-info (str "Atomic move unsupported for CHP journal: " (.getAbsolutePath f))
                          {:reason :atomic-move-unsupported
                           :state-file (.getAbsolutePath f)}
                          e))))
      state
      (catch Throwable t
        (when (.exists tmp)
          (.delete tmp))
        (throw t)))))

(defn http-request!
  "Minimal stdlib HTTP client returning `{:status int :body str}`."
  [{:keys [method url headers body timeout-ms]
    :or {timeout-ms 5000}}]
  (let [^HttpURLConnection conn (.openConnection (URL. url))]
    (.setRequestMethod conn (str/upper-case (name method)))
    (.setConnectTimeout conn timeout-ms)
    (.setReadTimeout conn timeout-ms)
    (doseq [[k v] headers]
      (.setRequestProperty conn (str k) (str v)))
    (when body
      (.setDoOutput conn true)
      (with-open [os (.getOutputStream conn)]
        (.write os (.getBytes (str body) StandardCharsets/UTF_8))))
    (let [code (.getResponseCode conn)
          stream (if (< code 400) (.getInputStream conn) (.getErrorStream conn))
          resp-body (if stream (slurp stream :encoding "UTF-8") "")]
      {:status code :body resp-body})))

(defn sync-views!
  "Sync `.chp` views from `views-dir` (or explicit `:views [{:name :source}]`)
   to a peer via `request-fn` (defaults to `http-request!`).
   Serializes local journal access across threads and OS processes.

   Supports `:op :publish` (default) or `:op :withdraw` (with `:withdraw-views [...]`)."
  [{:keys [base-url token origin views-dir state-file request-fn views withdraw-views]
    :or {base-url "http://localhost:3000"
         token "dev-token"
         origin "admin/cli"
         views-dir "resources/views"
         state-file "target/chp-sync-state.edn"
         request-fn http-request!}}]
  (with-journal-lock state-file
    (fn []
      (let [headers {"Authorization" (str "Bearer " token)
                     "X-Chp-Origin" origin
                     "Content-Type" "application/edn; charset=utf-8"}
            status-res (request-fn {:method :get
                                    :url (str base-url "/admin/chp/status")
                                    :headers headers})
            _ (when-not (= 200 (:status status-res))
                (throw (ex-info "Failed to query /admin/chp/status" {:response status-res})))
            peer-status (chp/read-bounded-edn (:body status-res)
                                              {:max-source-bytes (* 1024 1024)
                                               :max-nesting-depth 64
                                               :max-ast-nodes 32768})
            peer-clock (long (or (:clock-floor peer-status) 0))
            active-views (or (:views peer-status) {})
            winners (or (:view-winners peer-status) {})
            state (atom (load-sync-state state-file))
            retried-addr (atom {})
            withdrawn-this-run (atom (set withdraw-views))
            results (atom [])]
        ;; 1. Replay any pending retained envelopes first (exact original event-id & blob!)
        (doseq [[view-name {:keys [event blob]}] (:pending @state)]
          (let [res (request-fn {:method :post
                                 :url (str base-url "/admin/chp/publish")
                                 :headers headers
                                 :body (pr-str {:event event :blob blob})})]
            (if (= 200 (:status res))
              (do
                (swap! state update :pending dissoc view-name)
                (save-sync-state! state-file @state)
                (if (= :publish (:op event))
                  (swap! retried-addr assoc view-name (:address event))
                  (swap! withdrawn-this-run conj view-name))
                (swap! results conj {:view-name view-name :action :retried :event-id (:id event) :address (:address event)}))
              (swap! results conj {:view-name view-name :action :retry-failed :response res}))))
        ;; 2. Sync requested withdrawals
        (doseq [view-name withdraw-views]
          (when-not (contains? (:pending @state) view-name)
            (let [prev-winner (get winners view-name)
                  clk (chp/next-causal-clock (:own-clock @state) peer-clock)
                  ev (chp/mint-event {:schema-version 1
                                      :view-name view-name
                                      :op :withdraw
                                      :tier 1
                                      :clock clk
                                      :origin origin
                                      :address :view/none
                                      :observed-prev (or (:id prev-winner) :view/none)})]
              (swap! state #(-> %
                                (assoc :own-clock clk)
                                (assoc-in [:pending view-name] {:event ev :blob nil})))
              (save-sync-state! state-file @state)
              (let [res (request-fn {:method :post
                                     :url (str base-url "/admin/chp/publish")
                                     :headers headers
                                     :body (pr-str {:event ev :blob nil})})]
                (if (= 200 (:status res))
                  (do
                    (swap! state update :pending dissoc view-name)
                    (save-sync-state! state-file @state)
                    (swap! results conj {:view-name view-name :action :withdrawn :event-id (:id ev)}))
                  (swap! results conj {:view-name view-name :action :failed :event-id (:id ev) :response res}))))))
        ;; 3. Sync `.chp` files from views-dir (or explicit :views), excluding withdrawn views
        (let [entries (or views
                          (let [dir (io/file views-dir)]
                            (when (.isDirectory dir)
                              (->> (.listFiles dir)
                                   (filter #(and (.isFile ^File %) (str/ends-with? (.getName ^File %) ".chp")))
                                   (sort-by #(.getName ^File %))
                                   (mapv (fn [^File f]
                                           (let [fname (.getName f)
                                                 vname (subs fname 0 (- (count fname) 4))]
                                             {:name vname :source (slurp f)})))))))]
          (doseq [{:keys [name source]} entries]
            (when-not (or (contains? (:pending @state) name)
                          (contains? @withdrawn-this-run name))
              (let [blob (chp/make-chp-blob source)
                    addr (chp/blob-address blob)
                    active (get active-views name)
                    effective-addr (or (get @retried-addr name) (:address active))]
                (if (= addr effective-addr)
                  (swap! results conj {:view-name name :action :unchanged :address addr})
                  (let [prev-winner (get winners name)
                        clk (chp/next-causal-clock (:own-clock @state) peer-clock)
                        ev (chp/mint-event {:schema-version 1
                                            :view-name name
                                            :op :publish
                                            :tier 1
                                            :clock clk
                                            :origin origin
                                            :address addr
                                            :observed-prev (or (:id prev-winner) :view/none)})]
                    (swap! state #(-> %
                                      (assoc :own-clock clk)
                                      (assoc-in [:pending name] {:event ev :blob blob})))
                    (save-sync-state! state-file @state)
                    (let [res (request-fn {:method :post
                                           :url (str base-url "/admin/chp/publish")
                                           :headers headers
                                           :body (pr-str {:event ev :blob blob})})]
                      (if (= 200 (:status res))
                        (do
                          (swap! state update :pending dissoc name)
                          (save-sync-state! state-file @state)
                          (swap! results conj {:view-name name :action :published :event-id (:id ev) :address addr}))
                        (swap! results conj {:view-name name :action :failed :event-id (:id ev) :response res})))))))))
        @results))))

(defn -main
  [& args]
  (let [opts (loop [xs args m {}]
               (if (empty? xs)
                 m
                 (let [[k v & more] xs]
                   (case k
                     "--url"        (recur more (assoc m :base-url v))
                     "--token"      (recur more (assoc m :token v))
                     "--origin"     (recur more (assoc m :origin v))
                     "--dir"        (recur more (assoc m :views-dir v))
                     "--state"      (recur more (assoc m :state-file v))
                     "--withdraw"   (recur more (update m :withdraw-views (fnil conj []) v))
                     (recur (rest xs) m)))))
        res (sync-views! opts)]
    (doseq [r res]
      (println (pr-str r)))))
