(ns cloud.demo
  (:require [cloud.remote :as remote :refer [defremote]]
            [cloud.dmap :as dmap]))

(defremote square [x] (* x x))

(defn -main
  "Демонстрация возможностей: defremote, асинхронный прогресс,
   Java-объекты и распределённый map."
  [& [url]]
  (when url (remote/set-dispatcher! url))
  (println "Dispatcher:" (remote/dispatcher-url))
  (println "square 7 =" (square 7))

  (let [h (remote/submit-fn square [8])]
    (println "async square 8 =" (remote/await-job h)))

  (let [code "(fn [x] (dotimes [i 5] (Thread/sleep 50) (cloud.runtime/report-progress! (/ (inc i) 5))) (* x x))"
        h (remote/submit-async code [7]
                               :on-progress #(println "progress:" (:progress %)))]
    (println "progress result =" (remote/await-job h)))

  (let [h (remote/submit-async "(fn [xs] (.add xs 4) xs)"
                               [(java.util.ArrayList. [1 2 3])]
                               :encoding :java-base64)]
    (println "java result =" (remote/await-job h)))

  (println "dmap ="
           (dmap/dmap square (range 10)
                      :chunk-size 3
                      :on-progress #(println "group progress:" (:progress %)))))