CLOJURE ?= clojure

.PHONY: test docs worker

test:
	$(CLOJURE) -cp src:test -m cloud.test-runner

docs:
	$(CLOJURE) -cp src:tools -m cloud.docs

worker:
	$(CLOJURE) -cp src -m cloud.worker 8081
