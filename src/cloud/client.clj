(ns cloud.client
  (:require [cloud.http :as http]))

(defn -main [& [worker-url mode]]
  (let [worker-url (or worker-url "http://127.0.0.1:8081")
        task {:version 1 :id "example-1" :encoding :edn
              :code (if (= mode "error")
                      "(fn [x] (/ x 0))"
                      "(fn [x] (* x x))")
              :args [7]}]
    (prn (http/request "GET" (str worker-url "/health") nil))
    (prn (http/request "POST" (str worker-url "/tasks") task))))
