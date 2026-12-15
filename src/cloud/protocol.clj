(ns cloud.protocol
  (:require [clojure.edn :as edn])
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

(defn validate-id [id]
  (when-not (and (string? id) (re-matches #"[A-Za-z0-9._-]{1,80}" id))
    (throw (ex-info "id: 1–80 латинских букв, цифр, точек, _ или -" {:http-status 400})))
  id)

(defn validate-arguments [encoding args]
  (when-not (case encoding :edn (vector? args) :java-base64 (string? args) false)
    (throw (ex-info "Нужен вектор :args для EDN или Base64-строка для Java" {:http-status 400}))))

(defn validate-task [task]
  (when-not (and (map? task)
                 (= 1 (:version task))
                 (not= (contains? task :code) (contains? task :code-id))
                 (not= (contains? task :args) (contains? task :data-id))
                 (or (not (contains? task :async)) (boolean? (:async task))))
    (throw (ex-info "Нужны :version 1, один источник кода и один источник аргументов" {:http-status 400})))
  (validate-id (:id task))
  (if (contains? task :code-id)
    (validate-id (:code-id task))
    (when-not (string? (:code task))
      (throw (ex-info "Нужна строка :code" {:http-status 400}))))
  (if (contains? task :data-id)
    (do (validate-id (:data-id task))
        (when (contains? task :encoding)
          (throw (ex-info "Кодировка берётся из записи :data-id" {:http-status 400}))))
    (validate-arguments (get task :encoding :edn) (:args task)))
  (cond-> task
    (not (contains? task :data-id)) (update :encoding #(or % :edn))))
