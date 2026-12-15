(ns cloud.worker-test
  (:require [clojure.test :refer [deftest is]]
            [cloud.codec :as codec]
            [cloud.cache :as cache]
            [cloud.runtime :as runtime]
            [cloud.jobs-test]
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
                    (assoc task :encoding :unknown)]]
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
                                  (assoc task :id "error-1" :code "(fn [x] (/ x 0))"))]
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
            (is (= (assoc (worker/worker-info node) :url url) @received)))))
      (finally (.stop dispatcher 0)))))

(deftest java-objects-round-trip-over-http
  (with-worker
    (fn [url _]
      (let [value (doto (java.util.ArrayList.) (.add "hello"))
            request (assoc task :encoding :java-base64
                           :args (codec/encode :java-base64 [value])
                           :code "(fn [xs] (.add xs \"world\") xs)")
            result (http/request "POST" (str url "/tasks") request)
            object (codec/decode :java-base64 (get-in result [:body :result]))]
        (is (= 200 (:status result)))
        (is (instance? java.util.ArrayList object))
        (is (= ["hello" "world"] (vec object)))
        (is (= ["hello"] (vec value)))))))

(deftest code-and-data-cache
  (with-worker
    (fn [url _]
      (let [code {:version 1 :code "(fn [x] (* x x))"}
            data {:version 1 :args [9]}
            request {:version 1 :id "cached-job" :code-id "square" :data-id "input"}]
        (is (= 201 (:status (http/request "PUT" (str url "/code/square") code))))
        (is (= 200 (:status (http/request "PUT" (str url "/code/square") code))))
        (is (= 409 (:status (http/request "PUT" (str url "/code/square")
                                        (assoc code :code "(fn [x] x)")))))
        (is (= 201 (:status (http/request "PUT" (str url "/data/input") data))))
        (is (= 200 (:status (http/request "PUT" (str url "/data/input") data))))
        (is (= {:version 1 :code-ids #{"square"} :data-ids #{"input"}}
               (:body (http/request "GET" (str url "/cache") nil))))
        (is (= 81 (get-in (http/request "POST" (str url "/tasks") request) [:body :result])))
        (http/request "DELETE" (str url "/code/square") nil)
        (http/request "DELETE" (str url "/data/input") nil)
        ;; Повтор принятого задания работает даже после удаления кеша.
        (is (= 81 (get-in (http/request "POST" (str url "/tasks") request) [:body :result])))
        (is (= 404 (:status (http/request "POST" (str url "/tasks")
                                        (assoc request :id "missing-cache")))))
        (is (= 409 (:status (http/request "POST" (str url "/tasks")
                                        (assoc task :id "cached-job")))))
        (is (= 200 (:status (http/request "DELETE" (str url "/tasks/cached-job") nil))))
        (is (= 404 (:status (http/request "GET" (str url "/tasks/cached-job") nil))))))))

(deftest java-cache-is-decoded-for-every-execution
  (with-worker
    (fn [url _]
      (let [value (doto (java.util.ArrayList.) (.add "first"))
            data {:version 1 :encoding :java-base64
                  :args (codec/encode :java-base64 [value])}]
        (http/request "PUT" (str url "/data/java-input") data)
        (doseq [id ["java-a" "java-b"]]
          (let [reply (http/request "POST" (str url "/tasks")
                                   {:version 1 :id id :data-id "java-input"
                                    :code "(fn [xs] (.add xs \"second\") xs)"})]
            (is (= ["first" "second"]
                   (vec (codec/decode :java-base64 (get-in reply [:body :result])))))))))))

(deftest async-api-remains-responsive
  (with-worker
    (fn [url _]
      (let [request (assoc task :async true
                           :code "(fn [x] (cloud.runtime/report-progress! 0.5) (Thread/sleep 30000) x)")
            accepted (http/request "POST" (str url "/tasks") request)]
        (is (= 202 (:status accepted)))
        (is (cloud.jobs-test/wait-for
             #(= 0.5 (get-in (http/request "GET" (str url "/tasks/task-1") nil)
                             [:body :progress]))))
        (is (= :ready (get-in (http/request "GET" (str url "/health") nil) [:body :status])))
        (is (= 409 (:status (http/request "DELETE" (str url "/tasks/task-1") nil))))
        (is (= :cancelled (get-in (http/request "POST" (str url "/tasks/task-1/cancel") nil)
                                  [:body :status])))
        (is (= 200 (:status (http/request "DELETE" (str url "/tasks/task-1") nil))))))))

(deftest rejects-invalid-cache-and-java-payloads
  (with-worker
    (fn [url _]
      (is (= 400 (:status (http/request "PUT" (str url "/code/bad")
                                      {:version 1 :code "(fn [x]"}))))
      (is (= 400 (:status (http/request "PUT" (str url "/data/bad")
                                      {:version 1 :encoding :java-base64 :args "not-base64"}))))
      (is (= :failed (get-in (http/request "POST" (str url "/tasks")
                                         (assoc task :encoding :java-base64 :args "not-base64"))
                             [:body :status]))))))

(deftest heartbeat-retries-and-publishes-load-and-cache
  (let [attempts (atom 0)
        received (atom nil)
        dispatcher (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)]
    (.createContext dispatcher "/workers"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (with-open [in (.getRequestBody exchange)]
                          (reset! received (protocol/read-edn (slurp in :encoding "UTF-8"))))
                        (let [status (if (= 1 (swap! attempts inc)) 503 200)
                              bytes (.getBytes "{:version 1 :status :registered}" "UTF-8")]
                          (.sendResponseHeaders exchange status (alength bytes))
                          (with-open [out (.getResponseBody exchange)] (.write out bytes)))
                        (.close exchange))))
    (.start dispatcher)
    (try
      (with-worker
        (fn [url node]
          (worker/connect-dispatcher!
           node (str "http://127.0.0.1:" (.getPort (.getAddress dispatcher))) url 30)
          (is (cloud.jobs-test/wait-for #(true? (:connected? @(:registration node)))))
          (is (>= @attempts 2))
          (http/request "PUT" (str url "/code/square") {:version 1 :code (:code task)})
          (is (cloud.jobs-test/wait-for #(= #{"square"} (:code-ids @received))))
          (is (pos? (:threads @received)))
          (is (= url (:url @received)))))
      (finally (.stop dispatcher 0)))))

(deftest cache-capacity-is-explicit
  (let [node (worker/start-worker "127.0.0.1" 0 {:max-cache 1})
        url (str "http://127.0.0.1:" (:port node))]
    (try
      (is (= 201 (:status (http/request "PUT" (str url "/data/a") {:version 1 :args [1]}))))
      (is (= 503 (:status (http/request "PUT" (str url "/data/b") {:version 1 :args [2]}))))
      (http/request "DELETE" (str url "/data/a") nil)
      (is (= 201 (:status (http/request "PUT" (str url "/data/b") {:version 1 :args [2]}))))
      (finally (worker/stop-worker node)))))

(deftest accepted-task-keeps-its-cache-snapshot
  (let [store (atom {:code {} :data {}})]
    (cache/put-entry! store 10 :code "square" {:version 1 :code (:code task)})
    (cache/put-entry! store 10 :data "input" {:version 1 :args [9]})
    (let [prepared (cache/prepare store {:version 1 :id "snapshot"
                                         :code-id "square" :data-id "input"})]
      (cache/remove-entry! store :code "square")
      (cache/remove-entry! store :data "input")
      (is (= 81 (:result (runtime/execute prepared (fn [_]))))))))

(deftest mutable-edn-values-do-not-change-cached-input
  (with-worker
    (fn [url _]
      (http/request "PUT" (str url "/data/date") {:version 1 :args [(java.util.Date. 0)]})
      (doseq [id ["date-a" "date-b"]]
        (let [reply (http/request "POST" (str url "/tasks")
                                 {:version 1 :id id :data-id "date"
                                  :code "(fn [d] (.setTime d (+ 1000 (.getTime d))) (.getTime d))"})]
          (is (= 1000 (get-in reply [:body :result]))))))))
