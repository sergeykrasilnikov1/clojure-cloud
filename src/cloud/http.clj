(ns cloud.http
  (:require [cloud.protocol :as protocol])
  (:import [java.net URL HttpURLConnection]))

(defn request
  "Отправляет HTTP-запрос с EDN. Возвращает {:status число :body значение}."
  ([method url body] (request method url body {}))
  ([method url body {:keys [connect-timeout read-timeout]
                     :or {connect-timeout 3000 read-timeout 30000}}]
  (let [^HttpURLConnection connection (.openConnection (URL. url))]
    (try
      (.setRequestMethod connection method)
      (.setConnectTimeout connection connect-timeout)
      (.setReadTimeout connection read-timeout)
      (.setRequestProperty connection "Accept" "application/edn")
      (when (some? body)
        (.setDoOutput connection true)
        (.setRequestProperty connection "Content-Type" "application/edn; charset=utf-8")
        (with-open [out (.getOutputStream connection)]
          (.write out (.getBytes (protocol/write-edn body) "UTF-8"))))
      (let [status (.getResponseCode connection)
            stream (if (< status 400) (.getInputStream connection) (.getErrorStream connection))]
        {:status status
         :body (when stream
                 (with-open [in stream]
                   (protocol/read-edn (slurp in :encoding "UTF-8"))))})
      (finally (.disconnect connection))))))
