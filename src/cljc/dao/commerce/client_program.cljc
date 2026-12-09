(ns dao.commerce.client-program
  "Client-side Clojure program compiled to `yin.vm.debruijn.register` bytecode.
   Runs in the browser (via ClojureScript host `dao.commerce.browser`) and is
   equally executable on the JVM for deterministic unit tests.

   Manages:
   - Login modal state (`open-modal`, `close-modal`)
   - Multi-provider login (`google`, `facebook`, `pera`) and `logout`
   - 15-minute (900,000 ms) idle auto-logout via `activity` and `tick` events"
  (:require [clojure.walk :as walk]
            [dao.jing :as jing]
            [yang.clojure :as clj]
            [yin.vm :as vm]
            [yin.vm.debruijn.register :as register]
            [yin.vm.engine :as engine]
            [yin.vm.semantic :as semantic]
            [yin.vm.semantic.code :as code]
            [yin.vm.semantic.layout :as layout]
            [yin.vm.semantic.linearize :as linearize]))

(def default-idle-timeout-ms
  "15 minutes in milliseconds."
  (* 15 60 1000))

(def client-forms
  "Pure Clojure client state machine compiled to `yin.vm.debruijn.register`.
   Reads events from `in` stream cursor and writes `{:logged-in :modal-open :effect ...}`
   records to `out` stream."
  '(let [ic (stream/cursor in)]
     (loop [logged-in false
            provider ""
            user-name ""
            user-email ""
            wallet ""
            modal-open false
            last-active 0]
       (let [ev (stream/next! ic)
             op (get ev :op)
             now-ms (get ev :now-ms 0)]
         (if (= op "open-modal")
           (do
             (stream/put! out
               (assoc
                 (assoc
                   (assoc {} :logged-in logged-in)
                   :modal-open true)
                 :effect (assoc {} :op "show-modal")))
             (recur logged-in provider user-name user-email wallet true last-active))
           (if (= op "close-modal")
             (do
               (stream/put! out
                 (assoc
                   (assoc
                     (assoc {} :logged-in logged-in)
                     :modal-open false)
                   :effect (assoc {} :op "hide-modal")))
               (recur logged-in provider user-name user-email wallet false last-active))
             (if (= op "login")
               (let [p (get ev :provider "")
                     n (get ev :name "")
                     e (get ev :email "")
                     w (get ev :wallet "")
                     tok (get ev :token "")
                     ch (get ev :challenge "")
                     eff (assoc
                           (assoc
                             (assoc
                               (assoc
                                 (assoc
                                   (assoc
                                     (assoc {} :op "sync-login")
                                     :provider p)
                                   :name n)
                                 :email e)
                               :wallet w)
                             :token tok)
                           :challenge ch)]
                 (do
                   (stream/put! out
                     (assoc
                       (assoc
                         (assoc
                           (assoc
                             (assoc
                               (assoc
                                 (assoc
                                   (assoc {} :logged-in true)
                                   :modal-open false)
                                 :provider p)
                               :name n)
                             :email e)
                           :wallet w)
                         :last-active now-ms)
                       :effect eff))
                   (recur true p n e w false now-ms)))
               (if (= op "activity")
                 (if logged-in
                   (do
                     (stream/put! out
                       (assoc
                         (assoc
                           (assoc
                             (assoc {} :logged-in true)
                             :modal-open modal-open)
                           :last-active now-ms)
                         :effect nil))
                     (recur true provider user-name user-email wallet modal-open now-ms))
                   (do
                     (stream/put! out
                       (assoc
                         (assoc
                           (assoc {} :logged-in false)
                           :modal-open modal-open)
                         :effect nil))
                     (recur false provider user-name user-email wallet modal-open last-active)))
                 (if (= op "tick")
                   (if logged-in
                     (if (>= (- now-ms last-active) idle-limit)
                       (do
                         (stream/put! out
                           (assoc
                             (assoc
                               (assoc
                                 (assoc {} :logged-in false)
                                 :modal-open false)
                               :last-active 0)
                             :effect (assoc
                                       (assoc {} :op "idle-logout")
                                       :reason "Signed out after 15 minutes of inactivity.")))
                         (recur false "" "" "" "" false 0))
                       (do
                         (stream/put! out
                           (assoc
                             (assoc
                               (assoc
                                 (assoc {} :logged-in true)
                                 :modal-open modal-open)
                               :last-active last-active)
                             :effect nil))
                         (recur true provider user-name user-email wallet modal-open last-active)))
                     (do
                       (stream/put! out
                         (assoc
                           (assoc
                             (assoc {} :logged-in false)
                             :modal-open modal-open)
                           :effect nil))
                       (recur false provider user-name user-email wallet modal-open last-active)))
                   (if (= op "logout")
                     (do
                       (stream/put! out
                         (assoc
                           (assoc
                             (assoc
                               (assoc {} :logged-in false)
                               :modal-open false)
                             :last-active 0)
                           :effect (assoc {} :op "sync-logout")))
                       (recur false "" "" "" "" false 0))
                     (do
                       (stream/put! out
                         (assoc
                           (assoc
                             (assoc {} :logged-in logged-in)
                             :modal-open modal-open)
                           :effect nil))
                       (recur logged-in provider user-name user-email wallet modal-open last-active))))))))))))

(defn- lower-stream-ops
  "Lower `stream/cursor`, `stream/next!`, and `stream/put!` application nodes
   into canonical `:stream/cursor`, `:stream/next`, and `:stream/put` AST nodes."
  [ast]
  (walk/postwalk
    (fn [node]
      (if (and (map? node)
               (= :application (:type node))
               (= :variable (get-in node [:operator :type])))
        (let [op (get-in node [:operator :name])
              args (:operands node)]
          (case op
            stream/cursor {:type :stream/cursor :source (first args)}
            stream/next! {:type :stream/next :source (first args)}
            stream/put! {:type :stream/put :target (first args) :val (second args)}
            node))
        node))
    ast))

(defn compile-client-source
  "Compile `client-forms` into a canonical semantic program vector and source index."
  []
  (let [ast (lower-stream-ops (clj/compile client-forms))
        v (:vector (linearize/project ast))]
    {:vector v
     :source-index {(jing/segment-key v) #{(jing/segment-key [:yin/tree ast])}}}))

(defn make-client-vm
  "Create a parked `yin.vm.debruijn.register` VM running `client-forms`,
   wired with local `in` and `out` dao.stream handles and `idle-timeout-ms`."
  [{:keys [in out idle-timeout-ms]
    :or {idle-timeout-ms default-idle-timeout-ms}}]
  (let [{:keys [vector source-index]} (compile-client-source)
        vm0 (assoc (semantic/create-vm {:primitives vm/primitives})
                   :capability-secret (str (random-uuid)))
        in-ref (engine/issue-ref vm0 :stream-ref :client/in)
        out-ref (engine/issue-ref vm0 :stream-ref :client/out)
        free {'in in-ref
              'out out-ref
              'idle-limit idle-timeout-ms}
        vm1 (-> vm0
                (assoc-in [:resources :client/in] in)
                (assoc-in [:resources :client/out] out)
                (assoc :env free :free-env free))
        parked (vm/run (semantic/load-vector vm1 vector code/contract))
        reg-receiver (register/create-vm {:bodies [] :instructions []}
                                         {:primitives vm/primitives})
        [space] (layout/machine-space parked)]
    {:machine (layout/kernel-task parked reg-receiver)
     :kernel :register
     :kernel-space space
     :semantic-template parked
     :source-index source-index}))
