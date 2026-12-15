(ns cloud.client
  (:require [cloud.http :as http]
            [cloud.codec :as codec]))

(defn checked-request
  "Отправляет запрос; неуспешный HTTP-код становится исключением."
  [method url body]
  (let [{:keys [status body] :as response} (http/request method url body)]
    (when-not (<= 200 status 299)
      (throw (ex-info "Worker отклонил запрос" response)))
    body))

(defn await-result
  "Опрос задания до результата или таймаута. on-status получает каждое состояние."
  [url id timeout-ms on-status]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [reply (checked-request "GET" (str url "/tasks/" id) nil)]
        (on-status reply)
        (cond
          (#{:done :failed :cancelled} (:status reply)) reply
          (> (System/currentTimeMillis) deadline)
          (throw (ex-info "Истекло время ожидания; задание продолжает выполняться" {:id id}))
          :else (do (Thread/sleep 100) (recur)))))))

(defn -main [& [worker-url mode]]
  (let [url (or worker-url "http://127.0.0.1:8081")
        id (str "demo-" (java.util.UUID/randomUUID))
        square "(fn [x] (* x x))"
        task (merge
              {:version 1 :id id :async true}
              (case mode
                "error" {:code "(fn [x] (/ x 0))" :args [7]}
                "async" {:code (str "(fn [x] (dotimes [i 5] (Thread/sleep 100) "
                                     "(cloud.runtime/report-progress! (/ (inc i) 5))) (* x x))")
                         :args [7]}
                "java" {:code "(fn [xs] (.add xs 4) xs)" :encoding :java-base64
                        :args (codec/encode :java-base64 [(java.util.ArrayList. [1 2 3])])}
                "cache" (do
                          (checked-request "PUT" (str url "/code/demo-square")
                                           {:version 1 :code square})
                          (checked-request "PUT" (str url "/data/demo-input")
                                           {:version 1 :args [7]})
                          {:code-id "demo-square" :data-id "demo-input"})
                {:code square :args [7]}))]
    (prn (checked-request "POST" (str url "/tasks") task))
    (let [reply (await-result url id 30000
                              #(println "Состояние:" (:status %) "прогресс:" (:progress %)))]
      (prn (cond-> reply
             (= :done (:status reply)) (update :result #(codec/decode (:encoding reply) %))))
      (checked-request "DELETE" (str url "/tasks/" id) nil))))
