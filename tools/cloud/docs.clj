(ns cloud.docs
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [cloud.worker] [cloud.client] [cloud.codec]
            [cloud.dispatcher] [cloud.remote] [cloud.dmap] [cloud.demo]))

(defn -main [& _]
  (io/make-parents "docs/API.md")
  (spit "docs/API.md"
        (str "# API проекта\n\nСгенерировано из docstring функций.\n\n"
             (str/join
              "\n"
              (for [space '[cloud.worker cloud.client cloud.jobs cloud.cache cloud.runtime
                            cloud.codec cloud.protocol cloud.http
                            cloud.dispatcher cloud.remote cloud.dmap cloud.demo]
                    [name function] (sort-by key (ns-publics space))
                    :let [{:keys [arglists doc]} (meta function)]
                    :when arglists]
                (str "## " space "/" name "\n\n```clojure\n" arglists "\n```\n\n"
                     (or doc "Служебная функция; контракт описан в PROTOCOL.md.") "\n")))))
  (println "Создан docs/API.md"))