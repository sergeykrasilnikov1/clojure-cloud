# API проекта

Сгенерировано из docstring функций.

## cloud.worker/-main

```clojure
([& [port dispatcher-url worker-url threads]])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.worker/connect-dispatcher!

```clojure
([worker dispatcher-url worker-url] [worker dispatcher-url worker-url interval-ms])
```

Повторяет регистрацию и heartbeat, включая восстановление после сетевого сбоя.

## cloud.worker/execute-task

```clojure
([task])
```

Синхронно выполняет самостоятельное задание без сервера и кеша.

## cloud.worker/register-worker!

```clojure
([worker dispatcher-url worker-url])
```

POST /workers используется как регистрация и периодическое обновление нагрузки.

## cloud.worker/start-worker

```clojure
([host port] [host port options])
```

Запускает worker. Опции: :threads, :queue-size, :max-jobs, :max-cache.
  Порт 0 выбирает свободный порт. HTTP обслуживается отдельным пулом.

## cloud.worker/stop-worker

```clojure
([worker])
```

Останавливает регистрацию, сервер и пулы; активным заданиям посылает interrupt.

## cloud.worker/worker-info

```clojure
([worker])
```

Регистрация и heartbeat: адрес, нагрузка и содержимое кеша.

## cloud.client/-main

```clojure
([& [worker-url mode]])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.client/await-result

```clojure
([url id timeout-ms on-status])
```

Опрос задания до результата или таймаута. on-status получает каждое состояние.

## cloud.client/checked-request

```clojure
([method url body])
```

Отправляет запрос; неуспешный HTTP-код становится исключением.

## cloud.jobs/await-result

```clojure
([manager id])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.jobs/cancel!

```clojure
([manager id])
```

Запрашивает прерывание. Пользовательский код должен реагировать на interrupt.

## cloud.jobs/create-manager

```clojure
([threads queue-size max-jobs])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.jobs/forget!

```clojure
([manager id])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.jobs/load-info

```clojure
([manager])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.jobs/status

```clojure
([manager id])
```

Состояние задания без внутренних объектов Java.

## cloud.jobs/stop!

```clojure
([manager])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.jobs/submit!

```clojure
([{:keys [pool entries max-jobs], :as manager} task prepare])
```

Принимает задание один раз. Тот же id с другим запросом даёт конфликт.

## cloud.cache/inventory

```clojure
([cache])
```

Идентификаторы кода и данных для планировщика диспетчера.

## cloud.cache/prepare

```clojure
([cache task])
```

Снимает ссылки на кеш до запуска: удаление записи не ломает принятое задание.

## cloud.cache/put-entry!

```clojure
([cache limit kind id payload])
```

Сохраняет неизменяемую запись. Повтор допустим только с тем же содержимым.

## cloud.cache/remove-entry!

```clojure
([cache kind id])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.runtime/execute

```clojure
([{:keys [code function args encoding]} progress])
```

Исполняет подготовленное задание и кодирует результат.

## cloud.runtime/failure

```clojure
([error])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.runtime/load-function

```clojure
([code])
```

Компилирует одну самостоятельную fn, fn* или #(...).

## cloud.runtime/report-progress!

```clojure
([value])
```

Функция задания сообщает долю выполнения от 0 до 1.

## cloud.codec/decode

```clojure
([encoding value])
```

Восстанавливает значение; классы Java должны быть доступны на принимающей JVM.

## cloud.codec/encode

```clojure
([encoding value])
```

Превращает значение в EDN или Base64 от Java-сериализации.

## cloud.protocol/read-edn

```clojure
([text])
```

Читает ровно одно EDN-значение. Сетевые данные не исполняются как код.

## cloud.protocol/validate-arguments

```clojure
([encoding args])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.protocol/validate-id

```clojure
([id])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.protocol/validate-task

```clojure
([task])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.protocol/write-edn

```clojure
([value])
```

Служебная функция; контракт описан в PROTOCOL.md.

## cloud.http/request

```clojure
([method url body] [method url body {:keys [connect-timeout read-timeout], :or {connect-timeout 3000, read-timeout 30000}}])
```

Отправляет HTTP-запрос с EDN. Возвращает {:status число :body значение}.

## cloud.dispatcher/-main

```clojure
([& [port]])
```

Запускает диспетчер. Аргумент: порт (по умолчанию 8080).
   Хост берётся из DISPATCHER_HOST или равен 127.0.0.1.

## cloud.dispatcher/start-dispatcher

```clojure
([host port] [host port _options])
```

Запускает HTTP-сервер диспетчера. Принимает host и port (0 выбирает свободный порт).
   Возвращает map с :server, :pool, :state и :port.

## cloud.dispatcher/stop-dispatcher

```clojure
([dispatcher])
```

Останавливает HTTP-сервер и пул потоков диспетчера.

## cloud.remote/await-group

```clojure
([group-id opts])
```

Ожидает завершения группы заданий, опрашивая GET /groups/:id.
   Вызывает on-progress на каждом опросе. Возвращает финальный статус
   группы или бросает исключение при ошибке/таймауте.

## cloud.remote/await-job

```clojure
([handle])
```

Ожидает завершения задания по handle от submit-async. Опрашивает
   GET /tasks/:id, вызывает on-progress и декодирует результат.

## cloud.remote/call-remote

```clojure
([code args & opts])
```

Синхронно выполняет удалённый код с аргументами через submit-async и await-job.

## cloud.remote/defremote

```clojure
([name args & body])
```

Макрос объявления удалённой функции. Захватывает исходный код тела
   функции и создаёт def с метаданными :remote-code.

## cloud.remote/delete-job

```clojure
([id & [url]])
```

Удаляет запись задания на диспетчере (и через него на worker).
   Возвращает ответ диспетчера.

## cloud.remote/dispatcher-url

```clojure
([])
```

Возвращает текущий URL диспетчера (из *dispatcher-url* или глобального атома).

## cloud.remote/group-status

```clojure
([group-id & [url]])
```

Запрашивает состояние группы заданий GET /groups/:id.

## cloud.remote/job-status

```clojure
([id & [url]])
```

Запрашивает состояние задания GET /tasks/:id.

## cloud.remote/make-remote-fn

```clojure
([name code])
```

Создаёт вызываемую функцию-обёртку с метаданными :remote-code
   для удалённого исполнения.

## cloud.remote/remote-code

```clojure
([f])
```

Извлекает исходный код удалённой функции из метаданных :remote-code
   или принимает строку с кодом напрямую.

## cloud.remote/set-dispatcher!

```clojure
([url])
```

Устанавливает URL диспетчера по умолчанию для последующих удалённых вызовов.

## cloud.remote/submit-async

```clojure
([code args & {:keys [encoding id group-id group-size timeout-ms on-progress], :as opts, :or {encoding :edn, timeout-ms 60000}}])
```

Отправляет задание диспетчеру с :async true. Возвращает handle с :id,
   :encoding, :dispatcher-url, :timeout-ms и :on-progress.
   Поддерживает :encoding :java-base64.

## cloud.remote/submit-fn

```clojure
([f args & opts])
```

Отправляет асинхронное задание для функции, объявленной через defremote.

## cloud.dmap/dmap

```clojure
([f coll & {:keys [chunk-size on-progress timeout-ms dispatcher-url], :or {chunk-size 64, timeout-ms 120000}}])
```

Распределённый параллельный map. Делит коллекцию на чанки, отправляет
   каждый чанк отдельным заданием в группе, отслеживает общий прогресс,
   возвращает вектор результатов в исходном порядке и удаляет записи
   заданий группы после сбора результатов.

## cloud.demo/-main

```clojure
([& [url]])
```

Демонстрация возможностей: defremote, асинхронный прогресс,
   Java-объекты и распределённый map.
