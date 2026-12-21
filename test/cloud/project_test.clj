(ns cloud.project-test
  (:require [clojure.test :refer [deftest is testing]]
            [cloud.dispatcher :as dispatcher]
            [cloud.worker :as worker]
            [cloud.http :as http]
            [cloud.codec :as codec]
            [cloud.remote :as remote :refer [defremote]]
            [cloud.dmap :as dmap]))

(defn- start-env []
  (let [d (dispatcher/start-dispatcher "127.0.0.1" 0)
        w (worker/start-worker "127.0.0.1" 0 {:threads 2})
        d-url (str "http://127.0.0.1:" (:port d))
        w-url (str "http://127.0.0.1:" (:port w))]
    (http/request "POST" (str d-url "/workers")
                  (assoc (worker/worker-info w) :url w-url))
    {:d d :w w :d-url d-url :w-url w-url}))

(defn- stop-env [{:keys [d w]}]
  (worker/stop-worker w)
  (dispatcher/stop-dispatcher d))

(defn- wait-task [d-url id]
  (loop [i 0]
    (let [body (:body (http/request "GET" (str d-url "/tasks/" id) nil))]
      (if (or (#{:done :failed :cancelled} (:status body)) (>= i 100))
        body
        (do (Thread/sleep 50) (recur (inc i)))))))

(defn- wait-group [d-url gid]
  (loop [i 0]
    (let [body (:body (http/request "GET" (str d-url "/groups/" gid) nil))]
      (if (or (#{:done :failed :cancelled} (:status body)) (>= i 100))
        body
        (do (Thread/sleep 50) (recur (inc i)))))))

(deftest basic-task
  (let [env (start-env)]
    (try
      (let [id "t-basic"
            resp (http/request "POST" (str (:d-url env) "/tasks")
                               {:version 1 :id id :async true
                                :code "(fn [x] (* x x))" :args [7]})]
        (is (= 202 (:status resp)))
        (let [body (wait-task (:d-url env) id)]
          (is (= :done (:status body)))
          (is (= 49 (:result body)))))
      (http/request "DELETE" (str (:d-url env) "/tasks/t-basic") nil)
      (finally (stop-env env)))))

(deftest group-progress
  (let [env (start-env)]
    (try
      (let [gid "g-test"]
        (doseq [[i x] [[0 2] [1 3]]]
          (http/request "POST" (str (:d-url env) "/tasks")
                        {:version 1 :id (str gid "-" i) :async true
                         :group-id gid :group-size 2
                         :code "(fn [x] (* x x))" :args [x]}))
        (let [body (wait-group (:d-url env) gid)]
          (is (= :done (:status body)))
          (is (= 1.0 (:progress body))))
        (let [r0 (wait-task (:d-url env) (str gid "-0"))
              r1 (wait-task (:d-url env) (str gid "-1"))]
          (is (= 4 (:result r0)))
          (is (= 9 (:result r1)))))
      (finally (stop-env env)))))

(deftest java-objects
  (let [env (start-env)]
    (try
      (let [id "j-test"
            args (codec/encode :java-base64 [(java.util.ArrayList. [1 2 3])])
            resp (http/request "POST" (str (:d-url env) "/tasks")
                               {:version 1 :id id :async true
                                :code "(fn [xs] (.add xs 4) xs)"
                                :encoding :java-base64 :args args})]
        (is (= 202 (:status resp)))
        (let [body (wait-task (:d-url env) id)
              obj (codec/decode :java-base64 (:result body))]
          (is (= :done (:status body)))
          (is (= [1 2 3 4] (vec obj)))))
      (finally (stop-env env)))))

(defremote square [x] (* x x))

(deftest remote-and-dmap
  (let [env (start-env)]
    (try
      (remote/set-dispatcher! (:d-url env))
      (is (= 49 (square 7)))
      (let [h (remote/submit-fn square [8])]
        (is (= 64 (remote/await-job h))))
      (let [progress (atom [])
            res (dmap/dmap square (range 6)
                           :chunk-size 2
                           :on-progress #(swap! progress conj (:progress %)))]
        (is (= [0 1 4 9 16 25] res))
        (is (seq @progress)))
      (finally (stop-env env)))))