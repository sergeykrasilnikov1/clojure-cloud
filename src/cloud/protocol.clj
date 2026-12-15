(ns cloud.protocol
  (:require [clojure.edn :as edn]
            [clojure.string :as str])
  (:import [java.io PushbackReader StringReader]))

(defn read-edn
  "Читает ровно одно EDN-значение. Сетевые данные не исполняются как код."
  [text]
  (with-open [reader (PushbackReader. (StringReader. text))]
    (let [end (Object.)
          value (edn/read {:eof end} reader)]
      (when (or (identical? value end)
                (not (identical? end (edn/read {:eof end} reader))))
        (throw (ex-info "Ожидалось одно EDN-значение" {})))
      value)))

(defn write-edn [value]
  (pr-str value))

(defn validate-task [task]
  (when-not (and (map? task)
                 (= 1 (:version task))
                 (string? (:id task)) (not (str/blank? (:id task)))
                 (string? (:code task))
                 (vector? (:args task))
                 (= :edn (get task :encoding :edn)))
    (throw (ex-info "Нужны :version 1, строковые :id и :code, вектор :args и :encoding :edn" {})))
  task)
