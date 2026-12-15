(ns cloud.cache
  (:require [cloud.protocol :as protocol]
            [cloud.codec :as codec]
            [cloud.runtime :as runtime]))

(defn inventory
  "Идентификаторы кода и данных для планировщика диспетчера."
  [cache]
  (let [snapshot @cache]
    {:code-ids (set (keys (:code snapshot)))
     :data-ids (set (keys (:data snapshot)))}))

(defn put-entry!
  "Сохраняет неизменяемую запись. Повтор допустим только с тем же содержимым."
  [cache limit kind id payload]
  (protocol/validate-id id)
  (when-not (= 1 (:version payload))
    (throw (ex-info "Неверная версия" {:http-status 400})))
  (let [payload (cond-> payload
                  (and (= kind :data) (not (contains? payload :encoding))) (assoc :encoding :edn))]
   (locking cache
    (if-let [old (get-in @cache [kind id])]
      (if (= (:payload old) payload)
        200
        (throw (ex-info "Идентификатор кеша уже занят" {:http-status 409})))
      (do
        (when (>= (+ (count (:code @cache)) (count (:data @cache))) limit)
          (throw (ex-info "Кеш заполнен, удалите ненужные записи" {:http-status 503})))
        (let [entry
              (case kind
                :code (do
                        (when-not (string? (:code payload))
                          (throw (ex-info "Нужна строка :code" {:http-status 400})))
                        {:payload payload :function (runtime/load-function (:code payload))})
                :data (let [encoding (get payload :encoding :edn)]
                        (protocol/validate-arguments encoding (:args payload))
                        (when-not (vector? (codec/decode encoding (:args payload)))
                          (throw (ex-info "Данные должны содержать вектор аргументов" {:http-status 400})))
                        {:payload (assoc payload :encoding encoding)}))]
          (swap! cache assoc-in [kind id] entry)
          201))))))

(defn remove-entry! [cache kind id]
  (locking cache
    (when-not (get-in @cache [kind id])
      (throw (ex-info "Запись кеша не найдена" {:http-status 404})))
    (swap! cache update kind dissoc id)))

(defn prepare
  "Снимает ссылки на кеш до запуска: удаление записи не ломает принятое задание."
  [cache task]
  (let [task (protocol/validate-task task)
        snapshot @cache
        code (when (:code-id task)
               (or (get-in snapshot [:code (:code-id task)])
                   (throw (ex-info "Код отсутствует в кеше" {:http-status 404}))))
        data (when (:data-id task)
               (or (get-in snapshot [:data (:data-id task) :payload])
                   (throw (ex-info "Данные отсутствуют в кеше" {:http-status 404}))))]
    (merge task
           (when code {:function (:function code)})
           (when data (select-keys data [:args :encoding])))))
