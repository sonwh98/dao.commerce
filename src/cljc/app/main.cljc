(ns app.main
  "Minimal dao.star application entrypoint."
  (:require [dao.star.router]
            [dao.stream :as stream]
            [dao.stream.http :as http]
            [dao.stream.ringbuffer :as ring]
            #?(:jolt [dao.stream.http.jolt :as httpd]
               :clj [dao.stream.http.jvm :as httpd]))
  #?(:clj (:gen-class)))

(defn handler
  [_req]
  {:status 200
   :headers {"Content-Type" "text/html; charset=utf-8"}
   :body "<h1>Hello, dao.star!</h1>"})

(defn- start! [port]
  (let [ingress-ch (:dao.stream/handle (ring/create! {:dao.stream/type :dao.stream/ringbuffer
                                                      :dao.stream.ringbuffer/capacity 64}))
        egress-ch  (:dao.stream/handle (ring/create! {:dao.stream/type :dao.stream/ringbuffer
                                                      :dao.stream.ringbuffer/capacity 64}))
        boundary   (http/make-boundary
                    {:ingress {:dao.stream/handle ingress-ch
                               :dao.stream/surface #{:writer}}
                     :ingress-admission {:retention :evict-oldest
                                         :capacity 64
                                         :value-domain :portable-values
                                         :lifetime :outlives-boundary}
                     :egress {:dao.stream/handle egress-ch
                              :dao.stream/surface #{:reader}}
                     :http/max-open 128
                     :http/max-body-bytes 1048576})
        server     (httpd/listen! boundary {:host "127.0.0.1" :port port})
        bound-port #?(:jolt (:port server)
                      :clj  (:http.jvm/port server))
        init-cur   (:dao.stream/cursor (stream/cursor ingress-ch stream/anchor-newest))]
    (println (str "dao.star app listening on http://localhost:" bound-port))
    (loop [cursor init-cur]
      #?(:jolt (httpd/step! server))
      (http/egress-step boundary)
      (let [r (stream/next ingress-ch cursor)]
        (if (= :dao.stream/ok (:dao.stream/outcome r))
          (let [ev (:dao.stream/value r)]
            (when (= :http/request (:http/event ev))
              (let [xid  (:http/exchange ev)
                    resp (handler ev)]
                (stream/append! egress-ch {:http/exchange xid
                                           :http/effect :http/head
                                           :http/status (:status resp)
                                           :http/headers (:headers resp)})
                (when-let [body (:body resp)]
                  (stream/append! egress-ch {:http/exchange xid
                                             :http/effect :http/chunk
                                             :http/body body}))
                (stream/append! egress-ch {:http/exchange xid
                                           :http/effect :http/end})
                (http/egress-step boundary)))
            (recur (:dao.stream/cursor r)))
          (do
            #?(:clj (Thread/sleep 1))
            (recur cursor)))))))

(defn -main
  [& _args]
  (let [port (or #?(:clj (some-> (System/getenv "PORT") parse-long)) 3000)]
    (start! port)))
