(defpackage #:task-protocol/queue-live-tests
  (:use #:cl #:rove))

(in-package #:task-protocol/queue-live-tests)

;;; Task queue over a real RabbitMQ (mq-backend-amqp). Skips without one:
;;;   docker run -d -p 127.0.0.1:15673:5672 rabbitmq:3
;;; MQ_AMQP_TEST_HOST / _PORT / _USER / _PASSWORD as in mq-backend-amqp.

(defun %env (name default)
  (let ((v (uiop:getenv name)))
    (if (and v (plusp (length v))) v default)))

(defun %connect ()
  "An AMQP backend, or NIL when no broker answers."
  (handler-case
      (mq-backend-amqp:connect-amqp-backend
       :host (%env "MQ_AMQP_TEST_HOST" "127.0.0.1")
       :port (parse-integer (%env "MQ_AMQP_TEST_PORT" "15673"))
       :user (%env "MQ_AMQP_TEST_USER" "guest")
       :password (%env "MQ_AMQP_TEST_PASSWORD" "guest"))
    (stack-mq:mq-connection-error () nil)))

(defmacro with-rabbit ((broker queue) &body body)
  `(let ((,broker (%connect))
         (,queue (format nil "task-protocol.live.~d.~d" (get-universal-time) (random 1000000))))
     (if (null ,broker)
         (skip "no RabbitMQ at MQ_AMQP_TEST_HOST:MQ_AMQP_TEST_PORT (see tests/queue-live-test.lisp)")
         (unwind-protect
              (progn
                (mq-backend-amqp:amqp-declare-queue ,broker ,queue :auto-delete t)
                ,@body)
           (close ,broker)))))

(defvar *runs* 0)

(stack-task-queue:deftask (live-add :retry-jitter nil) (x y)
  (incf *runs*)
  (when (= *runs* 1)
    (stack-task-queue:retry-task :countdown 0))
  (+ x y))

(stack-task-queue:deftask (live-late :acks-late t) (x)
  (incf *runs*)
  (when (= *runs* 1)
    (throw 'worker-lost :lost))
  (* 2 x))

(defun %drain (worker &key (rounds 50))
  (loop repeat rounds
        sum (stack-task-queue:worker-step worker :timeout 1/5)))

(deftest live-rabbitmq-round-trip-with-retry
  (with-rabbit (broker queue)
    (let* ((app (stack-task-queue:make-task-app
                 :broker broker :default-queue queue
                 :result-store (stack-cache:make-in-memory-ttl-cache)))
           (worker (stack-task-queue:make-task-worker :app app))
           (*runs* 0)
           (r (stack-task-queue:apply-async 'live-add '(2 3) :app app)))
      (loop repeat 50 until (stack-task-queue:result-ready-p r)
            do (stack-task-queue:worker-step worker :timeout 1/5))
      (ok (= 5 (stack-task-queue:result-get r :timeout 0)))
      (ok (= 2 *runs*) "one retry through the broker")
      (ok (= 1 (getf (stack-task-queue:result-meta r) :retries)))
      (ok (null (stack-mq:poll-messages broker queue)) "every message acked"))))

(deftest live-rabbitmq-acks-late-redelivery
  (with-rabbit (broker queue)
    (let* ((app (stack-task-queue:make-task-app
                 :broker broker :default-queue queue
                 :result-store (stack-cache:make-in-memory-ttl-cache)))
           (worker (stack-task-queue:make-task-worker :app app))
           (*runs* 0)
           (r (stack-task-queue:apply-async 'live-late '(21) :app app)))
      (ok (eq :lost (catch 'worker-lost
                      (loop repeat 50 do (stack-task-queue:worker-step worker :timeout 1/5)))))
      (%drain worker :rounds 10)
      (ok (= 42 (stack-task-queue:result-get r :timeout 0)) "redelivered after the nack")
      (ok (= 2 *runs*))
      (ok (null (stack-mq:poll-messages broker queue)) "acked after the run"))))
