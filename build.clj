(ns build
  (:require [clojure.tools.build.api :as b]))

(def class-dir "target/classes")
(def uber-file "target/app.jar")

(defn clean
  [_]
  (b/delete {:path "target"}))

(defn uber
  [_]
  (let [basis (b/create-basis {:project "deps.edn"})]
    (b/delete {:path class-dir})
    (b/copy-dir {:src-dirs ["src/clj" "src/cljc" "resources"]
                 :target-dir class-dir})
    (b/compile-clj {:basis basis
                    :ns-compile '[dao.commerce.main]
                    :class-dir class-dir})
    (b/uber {:class-dir class-dir
             :uber-file uber-file
             :basis basis
             :main 'dao.commerce.main})
    (println "Built" uber-file)))
