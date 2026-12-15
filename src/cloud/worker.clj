(ns cloud.worker
  (:require [cloud.http :as http]
            [cloud.protocol :as protocol]
            [cloud.runtime :as runtime]
            [cloud.cache :as cache]
            [cloud.jobs :as jobs])
  (:import [com.sun.net.httpserver HttpServer HttpHandler]
           [java.net InetSocketAddress]
           [java.util.concurrent Executors ExecutorService ScheduledExecutorService TimeUnit]))

(defn execute-task
  "Синхронно выполняет самостоятельное задание без сервера и кеша."
  [task]
  (let [task (protocol/validate-task task)]
    (merge {:version 1 :id (:id task) :encoding (:encoding task)}
           (runtime/execute task (fn [_])))))

(defn worker-info
  "Регистрация и heartbeat: адрес, нагрузка и содержимое кеша."
  [worker]
  (merge (:info worker) (jobs/load-info (:manager worker))
         (cache/inventory (:cache worker))))

(defn- body [exchange]
  (with-open [in (.getRequestBody exchange)]
    (protocol/read-edn (slurp in :encoding "UTF-8"))))

(defn- route [worker method path exchange]
  (let [[_ kind id action] (re-matches #"/(tasks|code|data)(?:/([^/]+))?(?:/(cancel))?" path)
        manager (:manager worker)]
    (cond
      (and (= path "/health") (= method "GET"))
      [200 (assoc (worker-info worker) :status :ready :dispatcher @(:registration worker))]

      (and (= path "/cache") (= method "GET"))
      [200 (assoc (cache/inventory (:cache worker)) :version 1)]

      (and (= path "/tasks") (= method "POST"))
      (let [task (protocol/validate-task (body exchange))
            reply (jobs/submit! manager task #(cache/prepare (:cache worker) task))]
        (if (:async task)
          [202 reply]
          [200 (jobs/await-result manager (:id task))]))

      (and (= kind "tasks") id (nil? action) (= method "GET"))
      [200 (jobs/status manager id)]

      (and (= kind "tasks") id (= action "cancel") (= method "POST"))
      [200 (jobs/cancel! manager id)]

      (and (= kind "tasks") id (nil? action) (= method "DELETE"))
      (do (jobs/forget! manager id) [200 {:version 1 :status :deleted}])

      (and (#{"code" "data"} kind) id (nil? action) (= method "PUT"))
      [(cache/put-entry! (:cache worker) (:max-cache worker) (keyword kind) id (body exchange))
       {:version 1 :id id :status :cached}]

      (and (#{"code" "data"} kind) id (nil? action) (= method "DELETE"))
      (do (cache/remove-entry! (:cache worker) (keyword kind) id)
          [200 {:version 1 :status :deleted}])

      (or (#{"/health" "/cache" "/tasks"} path)
          (and id (or (= kind "tasks") (and (#{"code" "data"} kind) (nil? action)))))
      [405 {:version 1 :error "Метод не поддерживается"}]

      :else [404 {:version 1 :error "Путь не найден"}])))

(defn- respond [exchange status value]
  (let [bytes (.getBytes (protocol/write-edn value) "UTF-8")]
    (.set (.getResponseHeaders exchange) "Content-Type" "application/edn; charset=utf-8")
    (.sendResponseHeaders exchange status (alength bytes))
    (with-open [out (.getResponseBody exchange)] (.write out bytes))))

(defn start-worker
  "Запускает worker. Опции: :threads, :queue-size, :max-jobs, :max-cache.
  Порт 0 выбирает свободный порт. HTTP обслуживается отдельным пулом."
  ([host port] (start-worker host port {}))
  ([host port options]
   (let [settings (merge {:threads (.availableProcessors (Runtime/getRuntime))
                          :queue-size 128 :max-jobs 1024 :max-cache 128} options)]
     (doseq [[key value] settings]
       (when-not (and (integer? value) (pos? value))
         (throw (ex-info "Настройки должны быть положительными целыми числами" {:key key}))))
     (let [{:keys [threads queue-size max-jobs max-cache]} settings
           server (HttpServer/create (InetSocketAddress. host port) 0)
           http-pool (Executors/newFixedThreadPool 8)
           worker {:server server :http-pool http-pool
                   :manager (jobs/create-manager threads queue-size max-jobs)
                   :cache (atom {:code {} :data {}}) :max-cache max-cache
                   :registration (atom {:connected? false})
                   :heartbeat (atom nil)
                   :info {:version 1 :id (str "worker-" (java.util.UUID/randomUUID))
                          :processors (.availableProcessors (Runtime/getRuntime))}
                   :port (.getPort (.getAddress server))}]
       (.createContext server "/"
                       (reify HttpHandler
                         (handle [_ exchange]
                           (try
                             (let [[status reply]
                                   (try
                                     (route worker (.getRequestMethod exchange)
                                            (.getPath (.getRequestURI exchange)) exchange)
                                     (catch Exception error
                                       [(or (:http-status (ex-data error)) 400)
                                        {:version 1 :error (or (.getMessage error) "Ошибка запроса")}]))]
                               (respond exchange status reply))
                             (finally (.close exchange))))))
       (.setExecutor server http-pool)
       (.start server)
       worker))))

(defn stop-worker
  "Останавливает регистрацию, сервер и пулы; активным заданиям посылает interrupt."
  [worker]
  (when-let [heartbeat @(:heartbeat worker)]
    (.shutdownNow ^ExecutorService heartbeat))
  (jobs/stop! (:manager worker))
  (.stop ^HttpServer (:server worker) 0)
  (.shutdownNow ^ExecutorService (:http-pool worker)))

(defn register-worker!
  "POST /workers используется как регистрация и периодическое обновление нагрузки."
  [worker dispatcher-url worker-url]
  (let [response (http/request "POST" (str dispatcher-url "/workers")
                               (assoc (worker-info worker) :url worker-url)
                               {:connect-timeout 1000 :read-timeout 2000})]
    (when-not (and (= 200 (:status response))
                   (= 1 (get-in response [:body :version]))
                   (= :registered (get-in response [:body :status])))
      (throw (ex-info "Диспетчер отклонил регистрацию" response)))
    response))

(defn connect-dispatcher!
  "Повторяет регистрацию и heartbeat, включая восстановление после сетевого сбоя."
  ([worker dispatcher-url worker-url]
   (connect-dispatcher! worker dispatcher-url worker-url 5000))
  ([worker dispatcher-url worker-url interval-ms]
   (when-not (pos? interval-ms) (throw (ex-info "Интервал должен быть положительным" {})))
   (locking (:heartbeat worker)
     (when-let [old @(:heartbeat worker)] (.shutdownNow ^ExecutorService old))
     (let [scheduler (Executors/newSingleThreadScheduledExecutor)]
       (reset! (:heartbeat worker) scheduler)
       (.scheduleWithFixedDelay
        ^ScheduledExecutorService scheduler
        ^Runnable
        (fn []
          (try
            (register-worker! worker dispatcher-url worker-url)
            (reset! (:registration worker) {:connected? true :updated-at (System/currentTimeMillis)})
            (catch Exception error
              (reset! (:registration worker) {:connected? false :error (.getMessage error)}))))
        0 interval-ms TimeUnit/MILLISECONDS)))))

(defn -main [& [port dispatcher-url worker-url threads]]
  (let [host (or (System/getenv "WORKER_HOST") "127.0.0.1")
        options (into {} (for [[key name] {:threads "WORKER_THREADS" :queue-size "WORKER_QUEUE_SIZE"
                                           :max-jobs "WORKER_MAX_JOBS" :max-cache "WORKER_MAX_CACHE"}
                               :let [value (System/getenv name)] :when value]
                           [key (Integer/parseInt value)]))
        options (if threads (assoc options :threads (Integer/parseInt threads)) options)
        worker (start-worker host (Integer/parseInt (or port "8081")) options)]
    (.addShutdownHook (Runtime/getRuntime) (Thread. #(stop-worker worker)))
    (when dispatcher-url
      (connect-dispatcher! worker dispatcher-url
                           (or worker-url (str "http://127.0.0.1:" (:port worker)))))
    (println "Worker:" (worker-info worker) "host:" host "port:" (:port worker))))
