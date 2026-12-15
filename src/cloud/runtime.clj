(ns cloud.runtime
  (:require [cloud.codec :as codec])
  (:import [java.io PushbackReader StringReader]))

(def ^:dynamic *progress* (fn [_]))

(defn report-progress!
  "Функция задания сообщает долю выполнения от 0 до 1."
  [value]
  (when-not (and (number? value) (<= 0 value 1))
    (throw (ex-info "Прогресс должен быть числом от 0 до 1" {})))
  (*progress* (double value)))

(defn load-function
  "Компилирует одну самостоятельную fn, fn* или #(...)."
  [code]
  (binding [*read-eval* false *ns* (the-ns 'cloud.runtime)]
    (with-open [reader (PushbackReader. (StringReader. code))]
      (let [end (Object.)
            form (read {:eof end} reader)]
        (when-not (and (seq? form) (#{'fn 'fn* 'clojure.core/fn} (first form))
                       (identical? end (read {:eof end} reader)))
          (throw (ex-info "Код должен содержать одну функцию (fn [...] ...)" {})))
        (eval form)))))

(defn failure [error]
  {:status :failed
   :error {:type (.getName (class error))
           :message (or (.getMessage error) "Ошибка выполнения")}})

(defn execute
  "Исполняет подготовленное задание и кодирует результат."
  [{:keys [code function args encoding]} progress]
  (try
    (binding [*progress* progress]
      (let [function (or function (load-function code))
            arguments (codec/decode encoding args)]
        (when-not (vector? arguments)
          (throw (ex-info "Аргументы после декодирования должны быть вектором" {})))
        {:status :done :result (codec/encode encoding (apply function arguments))}))
    (catch Throwable error (failure error))))
