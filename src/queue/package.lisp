(defpackage #:task-protocol/queue
  (:use #:cl)
  (:nicknames #:stack-task-queue)
  (:export #:task-queue-error
           #:unregistered-task
           #:unregistered-task-name
           #:task-message-error
           #:task-message-error-message
           #:task-message-error-cause
           #:remote-task-error
           #:remote-task-error-task-id
           #:remote-task-error-task-name
           #:remote-task-error-type
           #:remote-task-error-report
           #:task-result-timeout
           #:task-result-timeout-task-id
           #:task-result-timeout-seconds
           #:result-store-missing
           #:max-retries-exceeded
           #:max-retries-exceeded-task-id
           #:max-retries-exceeded-retries
           #:bad-task-message
           #:bad-task-message-cause
           #:bad-task-message-message
           #:requeue-message
           #:reject-message

           #:make-task-id
           #:encode-task-body
           #:decode-task-body

           #:task-definition
           #:task-definition-p
           #:task-name
           #:task-function
           #:task-queue
           #:task-max-retries
           #:task-default-retry-delay
           #:task-retry-backoff
           #:task-retry-backoff-max
           #:task-retry-jitter
           #:task-autoretry-for
           #:task-acks-late
           #:task-ignore-result
           #:task-track-started
           #:register-task
           #:unregister-task
           #:find-task
           #:list-tasks
           #:deftask
           #:retry-countdown

           #:task-app
           #:task-app-p
           #:make-task-app
           #:*task-app*
           #:task-app-broker
           #:task-app-result-store
           #:task-app-default-queue
           #:task-app-result-expires
           #:task-app-body-encoder
           #:task-app-body-decoder

           #:apply-async
           #:delay
           #:async-result
           #:async-result-p
           #:async-result-id
           #:async-result-app
           #:make-async-result
           #:result-meta
           #:result-state
           #:result-ready-p
           #:result-successful-p
           #:result-failed-p
           #:result-get
           #:forget-result

           #:retry-task
           #:current-task-request
           #:current-task-id
           #:current-task-retries

           #:task-worker
           #:task-worker-p
           #:make-task-worker
           #:task-worker-app
           #:task-worker-queues
           #:task-worker-id
           #:worker-held-count
           #:worker-step
           #:run-worker))

(in-package #:task-protocol/queue)
