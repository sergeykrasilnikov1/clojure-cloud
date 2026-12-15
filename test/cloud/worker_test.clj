(ns cloud.worker-test
  (:require [clojure.test :refer [deftest is]]
            [cloud.protocol :as protocol]
            [cloud.http :as http]
            [cloud.worker :as worker])
  (:import [com.sun.net.httpserver HttpServer HttpHandler]
           [java.net InetSocketAddress]))

(def task {:version 1 :id "task-1" :encoding :edn
           :code "(fn [x] (* x x))" :args [7]})

(defn with-worker [test-function]
  (let [node (worker/start-worker "127.0.0.1" 0)]
    (try
      (test-function (str "http://127.0.0.1:" (:port node)) node)
      (finally (worker/stop-worker node)))))

(deftest executes-transferred-code
  (is (= {:version 1 :id "task-1" :encoding :edn :status :done :result 49}
         (worker/execute-task task)))
  (is (= 12 (:result (worker/execute-task
                      (assoc task :code "(fn [a b] (+ a b))" :args [5 7]))))))

(deftest preserves-edn-results
  (doseq [code ["(fn [] nil)" "(fn [] false)" "(fn [] {:text \"Привет\"})"
                "(fn [] (map inc [1 2 3]))"]]
    (is (= :done (:status (worker/execute-task (assoc task :code code :args [])))))))

(deftest reports-execution-errors
  (doseq [code ["(fn [x] (/ x 0))" "(fn [x] missing-name)"
                "(fn [x]" "42" "(fn [x] x) (fn [x] x)"
                "(fn [x] (Object.))" "(fn [] 1)"]]
    (let [response (worker/execute-task (assoc task :code code))]
      (is (= "task-1" (:id response)))
      (is (= :failed (:status response)))
      (is (string? (get-in response [:error :message]))))))

(deftest rejects-invalid-envelopes
  (doseq [bad-task [nil {} (dissoc task :id) (assoc task :id " ")
                    (assoc task :version 2) (assoc task :args 7)
                    (assoc task :encoding :java-base64)]]
    (is (thrown? clojure.lang.ExceptionInfo (worker/execute-task bad-task)))))

(deftest reads-only-data-in-the-envelope
  (doseq [text ["" "{} {}" "#=(+ 1 2)" "{"]]
    (is (thrown? Exception (protocol/read-edn text)))))

(deftest worker-over-http
  (with-worker
    (fn [url _]
      (let [health (http/request "GET" (str url "/health") nil)
            result (http/request "POST" (str url "/tasks") task)
            failure (http/request "POST" (str url "/tasks")
                                  (assoc task :code "(fn [x] (/ x 0))"))]
        (is (= 200 (:status health)))
        (is (= :ready (get-in health [:body :status])))
        (is (pos? (get-in health [:body :processors])))
        (is (= 200 (:status result)))
        (is (= 49 (get-in result [:body :result])))
        (is (= 200 (:status failure)))
        (is (= :failed (get-in failure [:body :status])))))))

(deftest http-errors-and-recovery
  (with-worker
    (fn [url _]
      (is (= 400 (:status (http/request "POST" (str url "/tasks") {}))))
      (is (= 405 (:status (http/request "GET" (str url "/tasks") nil))))
      (is (= 404 (:status (http/request "GET" (str url "/tasks/unknown") nil))))
      (is (= :done (get-in (http/request "POST" (str url "/tasks") task)
                           [:body :status]))))))

(deftest registers-with-dispatcher
  (let [received (atom nil)
        dispatcher (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)]
    (.createContext dispatcher "/workers"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (with-open [in (.getRequestBody exchange)]
                          (reset! received
                                  (protocol/read-edn (slurp in :encoding "UTF-8"))))
                        (let [bytes (.getBytes "{:version 1 :status :registered}" "UTF-8")]
                          (.sendResponseHeaders exchange 200 (alength bytes))
                          (with-open [out (.getResponseBody exchange)] (.write out bytes)))
                        (.close exchange))))
    (.start dispatcher)
    (try
      (with-worker
        (fn [url node]
          (let [dispatcher-url (str "http://127.0.0.1:" (.getPort (.getAddress dispatcher)))
                response (worker/register-worker! node dispatcher-url url)]
            (is (= :registered (get-in response [:body :status])))
            (is (= (assoc (:info node) :url url) @received)))))
      (finally (.stop dispatcher 0)))))
