(ns cloud.remote
  (:require [cloud.http :as http]
            [cloud.codec :as codec]))

(defonce ^:private dispatcher-url-atom (atom "http://127.0.0.1:8080"))
(def ^:dynamic *dispatcher-url* nil)

(defn set-dispatcher!
  "Устанавливает URL диспетчера по умолчанию для последующих удалённых вызовов."
  [url]
  (reset! dispatcher-url-atom url))

(defn dispatcher-url
  "Возвращает текущий URL диспетчера (из *dispatcher-url* или глобального атома)."
  []
  (or *dispatcher-url* @dispatcher-url-atom))

(defn- checked-request [method url body]
  (let [{:keys [status body]} (http/request method url body)]
    (when-not (<= 200 status 299)
      (throw (ex-info "Dispatcher отклонил запрос" {:status status :body body})))
    body))

(defn remote-code
  "Извлекает исходный код удалённой функции из метаданных :remote-code
   или принимает строку с кодом напрямую."
  [f]
  (or (:remote-code (meta f))
      (when (string? f) f)
      (throw (ex-info "Функция не объявлена как удалённая (используйте defremote)" {}))))

(defn submit-async
  "Отправляет задание диспетчеру с :async true. Возвращает handle с :id,
   :encoding, :dispatcher-url, :timeout-ms и :on-progress.
   Поддерживает :encoding :java-base64."
  [code args & {:keys [encoding id group-id group-size timeout-ms on-progress]
                :as opts
                :or {encoding :edn timeout-ms 60000}}]
  (let [url (or (:dispatcher-url opts) (dispatcher-url))
        id (or id (str "job-" (java.util.UUID/randomUUID)))
        enc (keyword encoding)
        payload (if (= enc :java-base64)
                  (codec/encode :java-base64 args)
                  args)
        task (cond-> {:version 1 :id id :async true :code code :args payload}
               (not= enc :edn) (assoc :encoding enc)
               group-id (assoc :group-id group-id)
               group-size (assoc :group-size group-size))]
    (checked-request "POST" (str url "/tasks") task)
    {:id id :encoding enc :dispatcher-url url
     :timeout-ms timeout-ms :on-progress on-progress}))

(defn job-status
  "Запрашивает состояние задания GET /tasks/:id."
  [id & [url]]
  (checked-request "GET" (str (or url (dispatcher-url)) "/tasks/" id) nil))

(defn await-job
  "Ожидает завершения задания по handle от submit-async. Опрашивает
   GET /tasks/:id, вызывает on-progress и декодирует результат."
  [handle]
  (let [{:keys [id timeout-ms on-progress encoding] :as handle} handle
        d-url (or (:dispatcher-url handle) (dispatcher-url))
        deadline (+ (System/currentTimeMillis) (or timeout-ms 60000))]
    (loop []
      (let [reply (job-status id d-url)]
        (when on-progress (on-progress reply))
        (cond
          (= :done (:status reply))
          (codec/decode (or (:encoding reply) encoding :edn) (:result reply))

          (= :failed (:status reply))
          (throw (ex-info "Удалённое вычисление завершилось ошибкой"
                          {:id id :error (:error reply)}))

          (= :cancelled (:status reply))
          (throw (ex-info "Удалённое вычисление отменено" {:id id}))

          (> (System/currentTimeMillis) deadline)
          (throw (ex-info "Таймаут ожидания задания" {:id id}))

          :else (do (Thread/sleep 100) (recur)))))))

(defn delete-job
  "Удаляет запись задания на диспетчере (и через него на worker).
   Возвращает ответ диспетчера."
  [id & [url]]
  (checked-request "DELETE" (str (or url (dispatcher-url)) "/tasks/" id) nil))

(defn call-remote
  "Синхронно выполняет удалённый код с аргументами через submit-async и await-job."
  [code args & opts]
  (await-job (apply submit-async code args opts)))

(defn submit-fn
  "Отправляет асинхронное задание для функции, объявленной через defremote."
  [f args & opts]
  (apply submit-async (remote-code f) args opts))

(defn make-remote-fn
  "Создаёт вызываемую функцию-обёртку с метаданными :remote-code
   для удалённого исполнения."
  [name code]
  (with-meta
    (fn [& args]
      (call-remote code (vec args)))
    {:remote-code code :remote-name name}))

(defmacro defremote
  "Макрос объявления удалённой функции. Захватывает исходный код тела
   функции и создаёт def с метаданными :remote-code."
  [name args & body]
  (let [code (pr-str (list* 'fn args body))]
    `(def ~name (cloud.remote/make-remote-fn '~name ~code))))

(defn group-status
  "Запрашивает состояние группы заданий GET /groups/:id."
  [group-id & [url]]
  (checked-request "GET" (str (or url (dispatcher-url)) "/groups/" group-id) nil))

(defn await-group
  "Ожидает завершения группы заданий, опрашивая GET /groups/:id.
   Вызывает on-progress на каждом опросе. Возвращает финальный статус
   группы или бросает исключение при ошибке/таймауте."
  [group-id opts]
  (let [{:keys [timeout-ms on-progress] :as opts} (or opts {})
        url (or (:dispatcher-url opts) (dispatcher-url))
        deadline (+ (System/currentTimeMillis) (or timeout-ms 60000))]
    (loop []
      (let [reply (group-status group-id url)]
        (when on-progress (on-progress reply))
        (cond
          (= :done (:status reply)) reply
          (#{:failed :cancelled} (:status reply))
          (throw (ex-info "Группа завершилась ошибкой" {:group reply}))
          (> (System/currentTimeMillis) deadline)
          (throw (ex-info "Таймаут группы" {:group-id group-id}))
          :else (do (Thread/sleep 100) (recur)))))))