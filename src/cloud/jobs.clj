(ns cloud.jobs
  (:require [cloud.runtime :as runtime])
  (:import [java.util.concurrent ThreadPoolExecutor ArrayBlockingQueue TimeUnit
            FutureTask Callable CancellationException RejectedExecutionException]))

(def terminal? #{:done :failed :cancelled})

(defn create-manager [threads queue-size max-jobs]
  {:pool (ThreadPoolExecutor. threads threads 0 TimeUnit/MILLISECONDS
                               (ArrayBlockingQueue. queue-size))
   :entries (atom {}) :max-jobs max-jobs})

(defn- entry [manager id]
  (or (get @(:entries manager) id)
      (throw (ex-info "Задание не найдено" {:http-status 404}))))

(defn status
  "Состояние задания без внутренних объектов Java."
  [manager id]
  @(:reply (entry manager id)))

(defn- run-job! [reply prepared]
  (swap! reply #(if (= :queued (:status %))
                  (assoc % :status :running :started-at (System/currentTimeMillis)) %))
  (when (= :running (:status @reply))
    (let [result (runtime/execute
                  prepared
                  (fn [value]
                    (swap! reply #(if (= :running (:status %))
                                    (update % :progress max value) %))))]
      (swap! reply #(if (terminal? (:status %)) %
                      (merge % result {:finished-at (System/currentTimeMillis)}
                             (when (= :done (:status result)) {:progress 1.0})))))))

(defn submit!
  "Принимает задание один раз. Тот же id с другим запросом даёт конфликт."
  [{:keys [pool entries max-jobs] :as manager} task prepare]
  (locking entries
    (if-let [old (get @entries (:id task))]
      (when-not (= (:request old) (dissoc task :async))
        (throw (ex-info "Идентификатор задания уже занят" {:http-status 409})))
      (do
        (when (>= (count @entries) max-jobs)
          (throw (ex-info "История заполнена, удалите завершённые задания" {:http-status 503})))
        (let [prepared (prepare)
              reply (atom {:version 1 :id (:id task) :encoding (:encoding prepared)
                           :status :queued :progress 0.0 :submitted-at (System/currentTimeMillis)})
              work (FutureTask. ^Callable (reify Callable
                                            (call [_] (run-job! reply prepared))))]
          (swap! entries assoc (:id task) {:request (dissoc task :async) :reply reply :future work})
          (try
            (.execute ^ThreadPoolExecutor pool work)
            (catch RejectedExecutionException _
              (swap! entries dissoc (:id task))
              (throw (ex-info "Очередь worker заполнена или worker остановлен" {:http-status 503})))))))
    (status manager (:id task))))

(defn await-result [manager id]
  (let [{:keys [future reply]} (entry manager id)]
    (try (.get ^FutureTask future) (catch CancellationException _))
    @reply))

(defn cancel!
  "Запрашивает прерывание. Пользовательский код должен реагировать на interrupt."
  [manager id]
  (let [{:keys [reply future]} (entry manager id)]
    (swap! reply #(if (terminal? (:status %)) %
                    (assoc % :status :cancelled :finished-at (System/currentTimeMillis))))
    (when (= :cancelled (:status @reply))
      (.cancel ^FutureTask future true)
      (.remove ^ThreadPoolExecutor (:pool manager) future))
    @reply))

(defn forget! [manager id]
  (locking (:entries manager)
    (when-not (terminal? (:status (status manager id)))
      (throw (ex-info "Сначала дождитесь завершения или отмените задание" {:http-status 409})))
    (swap! (:entries manager) dissoc id)))

(defn load-info [manager]
  (let [^ThreadPoolExecutor pool (:pool manager)]
    {:threads (.getCorePoolSize pool) :active (.getActiveCount pool)
     :queued (.size (.getQueue pool)) :retained (count @(:entries manager))}))

(defn stop! [manager]
  (locking (:entries manager)
    (.shutdown ^ThreadPoolExecutor (:pool manager))
    (doseq [id (keys @(:entries manager))] (cancel! manager id))
    (.shutdownNow ^ThreadPoolExecutor (:pool manager))))
