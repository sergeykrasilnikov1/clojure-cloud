(ns cloud.dmap
  (:require [cloud.remote :as remote]))

(defn- wrap-code [f-code]
  (str "(fn [chunk] (mapv (fn [x] (" f-code " x)) chunk))"))

(defn- chunks [coll chunk-size]
  (mapv vec (partition-all chunk-size coll)))

(defn dmap
  "Распределённый параллельный map. Делит коллекцию на чанки, отправляет
   каждый чанк отдельным заданием в группе, отслеживает общий прогресс,
   возвращает вектор результатов в исходном порядке и удаляет записи
   заданий группы после сбора результатов."
  [f coll & {:keys [chunk-size on-progress timeout-ms dispatcher-url]
             :or {chunk-size 64 timeout-ms 120000}}]
  (let [f-code (remote/remote-code f)
        code (wrap-code f-code)
        parts (chunks coll chunk-size)]
    (if (empty? parts)
      []
      (let [group-id (str "group-" (java.util.UUID/randomUUID))
            n (count parts)
            handles (vec (map-indexed
                          (fn [i chunk]
                            (remote/submit-async
                             code [chunk]
                             :id (str group-id "-" i)
                             :group-id group-id
                             :group-size n
                             :dispatcher-url dispatcher-url
                             :timeout-ms timeout-ms))
                          parts))]
        (remote/await-group group-id {:dispatcher-url dispatcher-url
                                      :timeout-ms timeout-ms
                                      :on-progress on-progress})
        (let [results (mapv remote/await-job handles)]
          (doseq [h handles]
            (try
              (remote/delete-job (:id h) (:dispatcher-url h))
              (catch Exception _ nil)))
          (vec (apply concat results)))))))