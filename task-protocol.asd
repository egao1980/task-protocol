(defsystem "task-protocol"
  :version "0.10.1"
  :description "CLOS durable-task journal protocol for cl-stack (Temporal-shaped, not a DSL)"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ("datetime-protocol" (:version "serdes-protocol" "0.4.0")
               (:version "concurrency-protocol" "0.1.0")
               (:version "redaction-protocol" "0.1.0"))
  :properties (:cl-repo
               (:ci (:with ("task-protocol/telemetry" "task-protocol/queue"))))
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "conditions")
               (:file "events")
               (:file "codec")
               (:file "protocol")
               (:file "journal")
               (:file "lock")
               (:file "jobs")
               (:file "queue-memory"))
  :in-order-to ((test-op (test-op "task-protocol/tests"))))

(defsystem "task-protocol/telemetry"
  :version "0.6.1"
  :description "Span events for durable-task steps and timers"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ("task-protocol" "telemetry-protocol")
  :serial t
  :pathname "src/telemetry"
  :components ((:file "package")
               (:file "instrument"))
  :in-order-to ((test-op (test-op "task-protocol/tests"))))

(defsystem "task-protocol/queue"
  :version "0.6.1"
  :description "Task-queue layer (Celery / RQ role): deftask, delay / apply-async over mq-protocol, workers, retries, ETA, results on cache-protocol"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ("task-protocol" "mq-protocol" "cache-protocol" "encoding-protocol"
               ;; Safe reader for broker bodies and stored results (#22).
               (:version "sexp-protocol" "0.7.0"))
  :serial t
  :pathname "src/queue"
  :components ((:file "package")
               (:file "conditions")
               (:file "codec")
               (:file "app")
               (:file "worker"))
  :in-order-to ((test-op (test-op "task-protocol/tests"))))

(defsystem "task-protocol/tests"
  ;; concurrency-protocol: the queue tests claim from several threads.
  :depends-on ("task-protocol" "task-protocol/telemetry" "task-protocol/queue" (:version "rove" "0.15.1")
               (:version "rove-fixtures" "0.1.2")
               "concurrency-protocol")
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "protocol-test")
               (:file "identity-test")
               (:file "codec-test")
               (:file "payload-test")
               (:file "restarts-test")
               (:file "telemetry-test")
               (:file "runtime-test")
               (:file "job-support")
               (:file "job-queue-test")
               (:file "job-admission-test")
               (:file "job-progress-test")
               (:file "job-conditions-test")
               (:file "job-retention-test")
               (:file "queue-test")
               (:file "review-fixes-test")
               (:file "redaction-test")
               (:file "journal-test"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))

(defsystem "task-protocol/queue-live-tests"
  ;; RabbitMQ round-trip through mq-backend-amqp. Skips without a broker;
  ;; the live-rabbitmq CI job runs it against one.
  :depends-on ("task-protocol/queue" "mq-backend-amqp" (:version "rove" "0.15.1") (:version "rove-fixtures" "0.1.2"))
  :pathname "tests"
  :serial t
  :components ((:file "queue-live-test"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))
