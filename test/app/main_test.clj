(ns app.main-test
  (:require [clojure.test :refer [deftest is testing]]
            [app.main :as main]))

(deftest handler-smoke-test
  (testing "root handler returns 200 OK"
    (let [resp (main/handler {:request-method :get :uri "/"})]
      (is (= 200 (:status resp))))))
