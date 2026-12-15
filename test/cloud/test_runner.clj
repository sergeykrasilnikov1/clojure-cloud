(ns cloud.test-runner
  (:require [clojure.test :as test]
            [cloud.worker-test]))

(defn -main [& _]
  (let [{:keys [fail error]} (test/run-tests 'cloud.worker-test)]
    (System/exit (if (zero? (+ fail error)) 0 1))))
