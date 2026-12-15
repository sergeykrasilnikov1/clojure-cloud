(ns cloud.codec
  (:require [cloud.protocol :as protocol])
  (:import [java.io ByteArrayInputStream ByteArrayOutputStream ObjectInputStream ObjectOutputStream]
           [java.util Base64]))

(defn encode
  "Превращает значение в EDN или Base64 от Java-сериализации."
  [encoding value]
  (case encoding
    :edn (protocol/read-edn (protocol/write-edn value))
    :java-base64
    (let [bytes (ByteArrayOutputStream.)]
      (with-open [out (ObjectOutputStream. bytes)] (.writeObject out value))
      (.encodeToString (Base64/getEncoder) (.toByteArray bytes)))
    (throw (ex-info "Неизвестная кодировка" {:http-status 400}))))

(defn decode
  "Восстанавливает значение; классы Java должны быть доступны на принимающей JVM."
  [encoding value]
  (case encoding
    :edn (protocol/read-edn (protocol/write-edn value))
    :java-base64
    (with-open [in (ObjectInputStream.
                    (ByteArrayInputStream. (.decode (Base64/getDecoder) ^String value)))]
      (.readObject in))
    (throw (ex-info "Неизвестная кодировка" {:http-status 400}))))
