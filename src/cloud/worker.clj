(ns cloud.worker
  (:require [cloud.http :as http]
            [cloud.protocol :as protocol])
  (:import [com.sun.net.httpserver HttpServer HttpHandler]
           [java.net InetSocketAddress]
           [java.io PushbackReader StringReader]
           [java.util.concurrent Executors ExecutorService]))

(defn- load-function [code]
  ;; Код задания исполняется намеренно. Принимаем одну самостоятельную fn.
  (binding [*read-eval* false *ns* (the-ns 'cloud.worker)]
    (with-open [reader (PushbackReader. (StringReader. code))]
      (let [end (Object.)
            form (read {:eof end} reader)]
        (when-not (and (seq? form) (#{'fn 'fn* 'clojure.core/fn} (first form))
                       (identical? end (read {:eof end} reader)))
          (throw (ex-info "Код должен содержать одну функцию (fn [...] ...)" {})))
        (eval form)))))

(defn execute-task
  "Исполняет задание. Ошибки кода и результата становятся ответом :failed."
  [task]
  (protocol/validate-task task)
  (let [reply {:version 1 :id (:id task) :encoding :edn}]
    (try
      (let [function (load-function (:code task))
            result (apply function (:args task))
            ;; Заодно вычисляем ленивый результат и проверяем, что он передаётся в EDN.
            result (protocol/read-edn (protocol/write-edn result))]
        (assoc reply :status :done :result result))
      (catch Exception error
        (assoc reply :status :failed
               :error {:type (.getName (class error))
                       :message (or (.getMessage error) "Ошибка выполнения")})))))

(defn- respond [exchange status body]
  (let [bytes (.getBytes (protocol/write-edn body) "UTF-8")]
    (.set (.getResponseHeaders exchange) "Content-Type" "application/edn; charset=utf-8")
    (.sendResponseHeaders exchange status (alength bytes))
    (with-open [out (.getResponseBody exchange)]
      (.write out bytes))))

(defn start-worker
  "Запускает однопоточный worker. Порт 0 выбирает свободный порт для тестов."
  [host port]
  (let [server (HttpServer/create (InetSocketAddress. host port) 0)
        executor (Executors/newSingleThreadExecutor)
        actual-port (.getPort (.getAddress server))
        info {:version 1 :id (str "worker-" (java.util.UUID/randomUUID))
              :processors (.availableProcessors (Runtime/getRuntime))}]
    (.createContext
     server "/"
     (reify HttpHandler
       (handle [_ exchange]
         (try
           (let [path (.getPath (.getRequestURI exchange))
                 method (.getRequestMethod exchange)]
             (cond
               (and (= path "/health") (= method "GET"))
               (respond exchange 200 (assoc info :status :ready))

               (and (= path "/tasks") (= method "POST"))
               (let [task (with-open [in (.getRequestBody exchange)]
                            (protocol/read-edn (slurp in :encoding "UTF-8")))]
                 (respond exchange 200 (execute-task task)))

               (#{"/health" "/tasks"} path)
               (respond exchange 405 {:version 1 :error "Метод не поддерживается"})

               :else (respond exchange 404 {:version 1 :error "Путь не найден"})))
           (catch Exception error
             (respond exchange 400 {:version 1 :error (.getMessage error)}))
           (finally (.close exchange))))))
    (.setExecutor server executor)
    (.start server)
    {:server server :executor executor :info info :port actual-port}))

(defn stop-worker [{:keys [server executor]}]
  (.stop ^HttpServer server 0)
  (.shutdownNow ^ExecutorService executor))

(defn register-worker!
  "Регистрирует уже запущенный worker в будущем диспетчере через POST /workers."
  [worker dispatcher-url worker-url]
  (let [response (http/request "POST" (str dispatcher-url "/workers")
                               (assoc (:info worker) :url worker-url))]
    (when-not (= 200 (:status response))
      (throw (ex-info "Диспетчер отклонил регистрацию" response)))
    response))

(defn -main [& [port dispatcher-url worker-url]]
  (let [host (or (System/getenv "WORKER_HOST") "127.0.0.1")
        worker (start-worker host (Integer/parseInt (or port "8081")))]
    (.addShutdownHook (Runtime/getRuntime) (Thread. #(stop-worker worker)))
    (try
      (when dispatcher-url
        (register-worker! worker dispatcher-url
                          (or worker-url (str "http://127.0.0.1:" (:port worker)))))
      (println "Worker:" (:info worker) "host:" host "port:" (:port worker))
      (catch Exception error
        (stop-worker worker)
        (throw error)))))
