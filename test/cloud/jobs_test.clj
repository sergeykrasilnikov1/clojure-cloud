(ns cloud.jobs-test
  (:require [clojure.test :refer [deftest is]]
            [cloud.jobs :as jobs]
            [cloud.runtime :as runtime])
  (:import [java.util.concurrent CountDownLatch TimeUnit]))

(defn wait-for [predicate]
  (let [deadline (+ (System/currentTimeMillis) 3000)]
    (loop []
      (cond (predicate) true
            (> (System/currentTimeMillis) deadline) false
            :else (do (Thread/sleep 5) (recur))))))

(defn prepared [function]
  {:function function :encoding :edn :args []})

(deftest computations-really-run-in-parallel
  (let [manager (jobs/create-manager 2 4 10)
        started (CountDownLatch. 2)
        release (CountDownLatch. 1)
        work #(prepared (fn [] (.countDown started) (.await release) 42))]
    (try
      (jobs/submit! manager {:id "a"} work)
      (jobs/submit! manager {:id "b"} work)
      (is (.await started 3 TimeUnit/SECONDS) "Оба вычисления начали работу до завершения первого")
      (is (= 2 (:active (jobs/load-info manager))))
      (.countDown release)
      (is (= 42 (:result (jobs/await-result manager "a"))))
      (is (= 42 (:result (jobs/await-result manager "b"))))
      (finally (.countDown release) (jobs/stop! manager)))))

(deftest progress-is-visible-and-monotonic
  (let [manager (jobs/create-manager 1 4 10)
        release (CountDownLatch. 1)]
    (try
      (jobs/submit! manager {:id "progress"}
                    #(prepared (fn []
                                 (runtime/report-progress! 0.5)
                                 (runtime/report-progress! 0.2)
                                 (.await release)
                                 :finished)))
      (is (wait-for #(= 0.5 (:progress (jobs/status manager "progress")))))
      (is (= :running (:status (jobs/status manager "progress"))))
      (.countDown release)
      (is (= 1.0 (:progress (jobs/await-result manager "progress"))))
      (finally (.countDown release) (jobs/stop! manager)))))

(deftest duplicate-and-conflicting-submissions
  (let [manager (jobs/create-manager 1 4 10)
        calls (atom 0)
        prepare #(prepared (fn [] (swap! calls inc)))]
    (try
      (jobs/submit! manager {:id "a" :async true} prepare)
      (jobs/submit! manager {:id "a" :async false} prepare)
      (is (= :done (:status (jobs/await-result manager "a"))))
      (is (= 1 @calls))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"уже занят"
                            (jobs/submit! manager {:id "a" :other 1} prepare)))
      (finally (jobs/stop! manager)))))

(deftest queue-capacity-and-cancellation
  (let [manager (jobs/create-manager 1 1 10)
        started (CountDownLatch. 1)
        release (CountDownLatch. 1)
        prepare #(prepared (fn [] (.countDown started) (.await release) :ok))]
    (try
      (jobs/submit! manager {:id "a"} prepare)
      (is (.await started 3 TimeUnit/SECONDS))
      (jobs/submit! manager {:id "b"} prepare)
      (is (= :queued (:status (jobs/status manager "b"))))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Очередь"
                            (jobs/submit! manager {:id "c"} prepare)))
      (is (= :cancelled (:status (jobs/cancel! manager "b"))))
      (jobs/submit! manager {:id "c"} prepare)
      (is (= :cancelled (:status (jobs/cancel! manager "a"))))
      (is (= :cancelled (:status (jobs/await-result manager "a"))))
      (.countDown release)
      (is (= :done (:status (jobs/await-result manager "c"))))
      (is (= :cancelled (:status (jobs/status manager "b"))))
      (finally (.countDown release) (jobs/stop! manager)))))

(deftest history-limit-and-cleanup
  (let [manager (jobs/create-manager 1 1 1)
        prepare #(prepared (fn [] :ok))]
    (try
      (jobs/submit! manager {:id "a"} prepare)
      (jobs/await-result manager "a")
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"История"
                            (jobs/submit! manager {:id "b"} prepare)))
      (jobs/forget! manager "a")
      (jobs/submit! manager {:id "b"} prepare)
      (is (= :done (:status (jobs/await-result manager "b"))))
      (is (thrown? clojure.lang.ExceptionInfo (jobs/status manager "a")))
      (finally (jobs/stop! manager)))))

(deftest shutdown-cancels-running-and-queued-work
  (let [manager (jobs/create-manager 1 2 10)
        started (CountDownLatch. 1)
        prepare #(prepared (fn [] (.countDown started) (Thread/sleep 30000)))]
    (try
      (jobs/submit! manager {:id "a"} prepare)
      (is (.await started 3 TimeUnit/SECONDS))
      (jobs/submit! manager {:id "b"} prepare)
      (jobs/stop! manager)
      (is (= :cancelled (:status (jobs/await-result manager "a"))))
      (is (= :cancelled (:status (jobs/await-result manager "b"))))
      (is (wait-for #(zero? (:active (jobs/load-info manager)))))
      (finally (jobs/stop! manager)))))

(deftest simultaneous-duplicate-submissions-execute-once
  (let [manager (jobs/create-manager 2 10 20)
        calls (atom 0)
        prepare #(prepared (fn [] (swap! calls inc)))]
    (try
      (let [requests (doall (repeatedly 8 #(future (jobs/submit! manager {:id "same"} prepare))))]
        (doseq [request requests] (is (not= :timeout (deref request 3000 :timeout))))
        (is (= :done (:status (jobs/await-result manager "same"))))
        (is (= 1 @calls)))
      (finally (jobs/stop! manager)))))
