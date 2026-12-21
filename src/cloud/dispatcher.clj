(ns cloud.dispatcher
  (:require [cloud.http :as http]
            [cloud.protocol :as protocol])
  (:import [com.sun.net.httpserver HttpServer HttpHandler]
           [java.net InetSocketAddress]
           [java.util.concurrent Executors ExecutorService]
           [java.security MessageDigest]))

(defn- now [] (System/currentTimeMillis))
(defn- uuid [] (str (java.util.UUID/randomUUID)))

(defn- sha256-hex [s]
  (let [md (MessageDigest/getInstance "SHA-256")
        bytes (.digest md (.getBytes (str s) "UTF-8"))]
    (apply str (map #(format "%02x" (bit-and (int %) 0xff)) bytes))))

(defn- stable-id [prefix s]
  (str prefix "-" (subs (sha256-hex s) 0 32)))

(defn- read-body [exchange]
  (with-open [in (.getRequestBody exchange)]
    (protocol/read-edn (slurp in :encoding "UTF-8"))))

(defn- respond [exchange status value]
  (let [bytes (.getBytes (protocol/write-edn value) "UTF-8")]
    (.set (.getResponseHeaders exchange) "Content-Type" "application/edn; charset=utf-8")
    (.sendResponseHeaders exchange status (alength bytes))
    (with-open [out (.getResponseBody exchange)] (.write out bytes))))

(defn- alive? [w]
  (> (+ (or (:last-seen w) 0) 30000) (now)))

(defn- alive-workers [state]
  (for [[_ w] (:workers state) :when (alive? w)] w))

(defn- cache-miss [w code-id data-id]
  (+ (if (and code-id (not (contains? (:code-ids w) code-id))) 1 0)
     (if (and data-id (not (contains? (:data-ids w) data-id))) 1 0)))

(defn- worker-load [w]
  (+ (or (:active w) 0) (or (:queued w) 0)))

(defn- select-worker [state code-id data-id]
  (let [workers (alive-workers state)]
    (when (seq workers)
      (first (sort-by (fn [w]
                        [(+ (worker-load w)
                            (* 2 (cache-miss w code-id data-id)))
                         (:id w)])
                      workers)))))

(defn- worker-has? [state worker-id kind id]
  (contains? (get-in @state [:workers worker-id
                             (if (= kind :code) :code-ids :data-ids)]) id))

(defn- mark-cached! [state worker-id kind id]
  (swap! state update-in [:workers worker-id
                          (if (= kind :code) :code-ids :data-ids)]
         (fnil conj #{}) id))

(defn- put-cache! [state worker kind id body]
  (when (and id (not (worker-has? state (:id worker) kind id)))
    (let [path (if (= kind :code) "/code/" "/data/")
          resp (http/request "PUT" (str (:url worker) path id) body)]
      (when-not (<= 200 (:status resp) 299)
        (throw (ex-info "Не удалось закешировать"
                        {:http-status 503 :response resp})))
      (mark-cached! state (:id worker) kind id))))

(defn- cacheable? [task]
  (and (contains? task :code) (contains? task :args)))

(defn- prepare-task [state task]
  (let [id (or (:id task) (str "job-" (uuid)))
        task (assoc task :id id :version 1)
        encoding (or (:encoding task) :edn)
        code (:code task)
        args (:args task)
        cacheable (cacheable? task)
        code-id (when cacheable (stable-id "code" code))
        data-id (when cacheable (stable-id "data" (pr-str encoding args)))
        select-code-id (or code-id (:code-id task))
        select-data-id (or data-id (:data-id task))
        worker (select-worker @state select-code-id select-data-id)]
    (when-not worker
      (throw (ex-info "Нет доступных worker" {:http-status 503})))
    (if cacheable
      (let [code-body {:version 1 :code code}
            data-body {:version 1 :encoding encoding :args args}]
        (put-cache! state worker :code code-id code-body)
        (put-cache! state worker :data data-id data-body)
        {:worker worker
         :task (-> task
                   (dissoc :code :args :encoding)
                   (assoc :code-id code-id :data-id data-id))})
      {:worker worker :task task})))

(defn- submit-task! [state task]
  (let [group-id (:group-id task)
        group-size (:group-size task)
        task (dissoc task :group-id :group-size)
        {:keys [worker task]} (prepare-task state task)
        id (:id task)
        response (http/request "POST" (str (:url worker) "/tasks") task)]
    (if (<= 200 (:status response) 299)
      (do
        (swap! state assoc-in [:jobs id]
               {:id id :worker-id (:id worker) :worker-url (:url worker)
                :submitted-at (now)})
        (when group-id
          (swap! state update-in [:groups group-id]
                 (fn [g]
                   (let [g (or g {:id group-id :job-ids #{} :total (or group-size 0)})]
                     (-> g
                         (assoc :total (or group-size (:total g)))
                         (update :job-ids conj id))))))
        {:status (:status response) :body (:body response)})
      {:status (:status response) :body (:body response)})))

(defn- refresh-job! [state id]
  (when-let [job (get-in @state [:jobs id])]
    (try
      (let [resp (http/request "GET" (str (:worker-url job) "/tasks/" id) nil)]
        (when (<= 200 (:status resp) 299)
          (swap! state assoc-in [:jobs id :state] (:body resp))
          (:body resp)))
      (catch Exception _ nil))))

(defn- group-status [state group-id]
  (when-let [group (get-in @state [:groups group-id])]
    (let [job-ids (:job-ids group)
          replies (mapv (fn [jid]
                          (or (refresh-job! state jid)
                              {:id jid :status :unknown :progress 0.0}))
                        job-ids)
          total (max (or (:total group) 0) (count job-ids) 1)
          progress (if (empty? replies)
                     0.0
                     (/ (reduce + 0.0 (map #(or (:progress %) 0.0) replies))
                        total))
          statuses (map :status replies)
          status (cond
                   (some #(= :failed %) statuses) :failed
                   (some #(= :cancelled %) statuses) :cancelled
                   (and (seq replies)
                        (= (count job-ids) total)
                        (every? #(= :done %) statuses)) :done
                   :else :running)]
      {:version 1 :id group-id :status status :progress progress :total total
       :jobs (into {} (map (fn [r] [(:id r) (:status r)]) replies))})))

(defn- route [state method path exchange]
  (let [[_ kind id action] (re-matches #"/(workers|tasks|groups)(?:/([^/]+))?(?:/(cancel))?" path)]
    (cond
      (and (= path "/health") (= method "GET"))
      [200 {:version 1 :status :ready :workers (count (alive-workers @state))}]

      (and (= path "/workers") (= method "POST"))
      (let [body (read-body exchange)]
        (when-not (and (= 1 (:version body)) (:id body) (:url body))
          (throw (ex-info "Неверная регистрация" {:http-status 400})))
        (swap! state assoc-in [:workers (:id body)] (assoc body :last-seen (now)))
        [200 {:version 1 :status :registered}])

      (and (= path "/workers") (= method "GET"))
      [200 {:version 1 :workers (vals (:workers @state))}]

      (and (= kind "tasks") (nil? id) (= method "POST"))
      (let [task (read-body exchange)
            result (submit-task! state task)]
        [(:status result) (:body result)])

      (and (= kind "tasks") id (nil? action) (= method "GET"))
      (let [reply (refresh-job! state id)]
        (if reply
          [200 reply]
          [404 {:version 1 :error "Задание не найдено"}]))

      (and (= kind "tasks") id (= action "cancel") (= method "POST"))
      (let [job (get-in @state [:jobs id])]
        (if job
          (let [resp (http/request "POST" (str (:worker-url job) "/tasks/" id "/cancel") nil)]
            [200 (:body resp)])
          [404 {:version 1 :error "Задание не найдено"}]))

      (and (= kind "tasks") id (nil? action) (= method "DELETE"))
      (let [job (get-in @state [:jobs id])]
        (if job
          (do
            (try
              (http/request "DELETE" (str (:worker-url job) "/tasks/" id) nil)
              (catch Exception _ nil))
            (swap! state update :jobs dissoc id)
            [200 {:version 1 :status :deleted}])
          [404 {:version 1 :error "Задание не найдено"}]))

      (and (= kind "groups") id (nil? action) (= method "GET"))
      (let [reply (group-status state id)]
        (if reply
          [200 reply]
          [404 {:version 1 :error "Группа не найдена"}]))

      (or (#{"/workers" "/health" "/tasks"} path)
          (and id (or (= kind "tasks") (= kind "groups"))))
      [405 {:version 1 :error "Метод не поддерживается"}]

      :else [404 {:version 1 :error "Путь не найден"}])))

(defn start-dispatcher
  "Запускает HTTP-сервер диспетчера. Принимает host и port (0 выбирает свободный порт).
   Возвращает map с :server, :pool, :state и :port."
  ([host port] (start-dispatcher host port {}))
  ([host port _options]
   (let [server (HttpServer/create (InetSocketAddress. host port) 0)
         pool (Executors/newFixedThreadPool 8)
         state (atom {:workers {} :jobs {} :groups {}})
         dispatcher {:server server :pool pool :state state
                     :port (.getPort (.getAddress server))}]
     (.createContext server "/"
                     (reify HttpHandler
                       (handle [_ exchange]
                         (try
                           (let [[status reply]
                                 (try
                                   (route state (.getRequestMethod exchange)
                                          (.getPath (.getRequestURI exchange)) exchange)
                                   (catch Exception error
                                     [(or (:http-status (ex-data error)) 400)
                                      {:version 1 :error (or (.getMessage error) "Ошибка запроса")}]))]
                             (respond exchange status reply))
                           (finally (.close exchange))))))
     (.setExecutor server pool)
     (.start server)
     dispatcher)))

(defn stop-dispatcher
  "Останавливает HTTP-сервер и пул потоков диспетчера."
  [dispatcher]
  (.stop ^HttpServer (:server dispatcher) 0)
  (.shutdownNow ^ExecutorService (:pool dispatcher)))

(defn -main
  "Запускает диспетчер. Аргумент: порт (по умолчанию 8080).
   Хост берётся из DISPATCHER_HOST или равен 127.0.0.1."
  [& [port]]
  (let [host (or (System/getenv "DISPATCHER_HOST") "127.0.0.1")
        dispatcher (start-dispatcher host (Integer/parseInt (or port "8080")))]
    (.addShutdownHook (Runtime/getRuntime) (Thread. #(stop-dispatcher dispatcher)))
    (println "Dispatcher:" (str "http://" host ":" (:port dispatcher)))))