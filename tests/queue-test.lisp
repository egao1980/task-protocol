(in-package #:task-protocol/tests)

;;; 0.5.0 task-queue layer (issue #12): deftask / delay over mq-protocol,
;;; workers, retries with backoff, ETA / countdown, expires, ack
;;; semantics, results on cache-protocol. In-memory broker and cache; the
;;; RabbitMQ round-trip is tests/queue-live-test.lisp.

(define-condition flaky-error (error) ())

(defvar *calls* 0)

(stack-task-queue:deftask q-add (x y)
  (+ x y))

(stack-task-queue:deftask (q-math-mul :queue "math" :name "tests.mul") (x y)
  (* x y))

(stack-task-queue:deftask q-boom (what)
  (error "boom: ~a" what))

(stack-task-queue:deftask (q-flaky :autoretry-for (flaky-error)
                                   :max-retries 2 :retry-backoff 2
                                   :retry-jitter nil)
    (succeed-on)
  (incf *calls*)
  (if (>= (stack-task-queue:current-task-retries) succeed-on)
      :ok
      (error 'flaky-error)))

(stack-task-queue:deftask (q-retry-self :default-retry-delay 5) ()
  (incf *calls*)
  (if (< (stack-task-queue:current-task-retries) 1)
      (stack-task-queue:retry-task)
      (stack-task-queue:current-task-id)))

(stack-task-queue:deftask (q-retry-limit :max-retries 1 :default-retry-delay 0) ()
  (stack-task-queue:retry-task))

(stack-task-queue:deftask (q-late :acks-late t) (n)
  (incf *calls*)
  (when (= *calls* 1)
    ;; a worker lost mid-run: leave without finishing
    (throw 'worker-lost :lost))
  n)

(stack-task-queue:deftask q-unserializable ()
  (make-hash-table))

(defun %qapp ()
  (stack-task-queue:make-task-app
   :broker (stack-mq:make-in-memory-mq-backend)
   :result-store (stack-cache:make-in-memory-ttl-cache)))

(defmacro with-qapp ((app &optional worker) &body body)
  `(let* ((,app (%qapp))
          (stack-task-queue:*task-app* ,app)
          (*calls* 0)
          ,@(when worker
              `((,worker (stack-task-queue:make-task-worker :app ,app)))))
     ,@body))

(defun %pending (app queue)
  "Messages waiting on QUEUE (polled and nacked back)."
  (let* ((broker (stack-task-queue:task-app-broker app))
         (msgs (stack-mq:poll-messages broker queue :n 100)))
    (dolist (m msgs) (stack-mq:nack broker m :requeue t))
    (length msgs)))

(deftest queue-task-registry
  (ok (equal "TASK-PROTOCOL/TESTS:Q-ADD"
             (stack-task-queue:task-name (stack-task-queue:find-task 'q-add))))
  (ok (eq (stack-task-queue:find-task 'q-math-mul)
          (stack-task-queue:find-task "tests.mul"))
      ":name sets the wire name; the symbol still finds it")
  (ok (equal "math" (stack-task-queue:task-queue (stack-task-queue:find-task 'q-math-mul))))
  (ok (= 5 (q-add 2 3)) "a task is still an ordinary function")
  (ok (member "tests.mul" (stack-task-queue:list-tasks) :test #'equal))
  (ok (typep (%catch (lambda () (stack-task-queue:find-task 'no-such-task)))
             'stack-task-queue:unregistered-task))
  (ok (eq (stack-task-queue:find-task 'q-add)
          (handler-bind ((stack-task-queue:unregistered-task
                           (lambda (c) (declare (ignore c)) (%invoke 'use-value 'q-add))))
            (stack-task-queue:find-task 'no-such-task)))
      "use-value looks up another task"))

(deftest queue-delay-round-trip
  (with-qapp (app w)
    (let ((r (stack-task-queue:delay 'q-add 2 3)))
      (ok (stack-task-queue:async-result-p r))
      (ok (eq :pending (stack-task-queue:result-state r)) "nothing stored before a worker runs it")
      (ok (null (stack-task-queue:result-ready-p r)))
      (ok (= 1 (stack-task-queue:worker-step w)))
      (ok (stack-task-queue:result-successful-p r))
      (ok (= 5 (stack-task-queue:result-get r :timeout 0)))
      (ok (= 0 (%pending app "celery")) "acked: nothing left")
      (ok (stack-task-queue:forget-result r))
      (ok (eq :pending (stack-task-queue:result-state r))))))

(deftest queue-routes-to-task-queue
  (with-qapp (app)
    (let ((r (stack-task-queue:apply-async 'q-math-mul '(6 7)))
          (default (stack-task-queue:make-task-worker))
          (math (stack-task-queue:make-task-worker :queues '("math"))))
      (ok (= 0 (stack-task-queue:worker-step default)) "not on the default queue")
      (ok (= 1 (stack-task-queue:worker-step math)))
      (ok (= 42 (stack-task-queue:result-get r :timeout 0))))
    (let ((r (stack-task-queue:apply-async 'q-add '(1 1) :queue "other")))
      (ok (= 1 (%pending app "other")) ":queue overrides")
      (ok (stack-task-queue:async-result-p r)))))

(deftest queue-send-by-name
  (with-qapp (app)
    (let ((r (stack-task-queue:apply-async "tests.mul" '(3 3))))
      (stack-task-queue:worker-step (stack-task-queue:make-task-worker :queues '("math")))
      (ok (= 9 (stack-task-queue:result-get r :timeout 0))))
    (ok (typep (%catch (lambda () (stack-task-queue:apply-async 'not-a-task '())))
               'stack-task-queue:unregistered-task)
        "an unregistered symbol is refused at send time")))

(deftest queue-failure-propagates
  (with-qapp (app w)
    (let ((r (stack-task-queue:delay 'q-boom "x")))
      (ok (= 1 (stack-task-queue:worker-step w)))
      (ok (stack-task-queue:result-failed-p r))
      (let ((c (%catch (lambda () (stack-task-queue:result-get r :timeout 0)))))
        (ok (typep c 'stack-task-queue:remote-task-error))
        (ok (equal "boom: x" (stack-task-queue:remote-task-error-report c)))
        (ok (equal "SIMPLE-ERROR" (stack-task-queue:remote-task-error-type c))))
      (ok (eq :fallback
              (handler-bind ((stack-task-queue:remote-task-error
                               (lambda (c) (declare (ignore c)) (%invoke 'use-value :fallback))))
                (stack-task-queue:result-get r :timeout 0))))
      (multiple-value-bind (v meta) (stack-task-queue:result-get r :timeout 0 :propagate nil)
        (ok (null v))
        (ok (eq :failure (getf meta :status)))))))

(deftest queue-result-timeout
  (with-qapp (app)
    (let* ((r (stack-task-queue:delay 'q-add 1 2))
           (c (%catch (lambda () (stack-task-queue:result-get r :timeout 0)))))
      (ok (typep c 'stack-task-queue:task-result-timeout))
      (ok (typep c 'stack-task:task-timeout) "also a task-timeout")
      (ok (eq :none (handler-bind ((stack-task-queue:task-result-timeout
                                     (lambda (c) (declare (ignore c)) (%invoke 'use-value :none))))
                      (stack-task-queue:result-get r :timeout 0)))))))

(deftest queue-no-result-store
  (let* ((app (stack-task-queue:make-task-app :broker (stack-mq:make-in-memory-mq-backend)))
         (r (stack-task-queue:apply-async 'q-add '(1 2) :app app)))
    (ok (= 1 (stack-task-queue:worker-step (stack-task-queue:make-task-worker :app app)))
        "runs without a store")
    (ok (typep (%catch (lambda () (stack-task-queue:result-state r)))
               'stack-task-queue:result-store-missing))))

(deftest queue-countdown-and-eta-are-held
  (with-qapp (app w)
    (let ((r (stack-task-queue:apply-async 'q-add '(1 2) :countdown 60 :now 1000))
          (e (stack-task-queue:apply-async 'q-add '(2 2) :eta 1030 :now 1000)))
      (ok (= 0 (stack-task-queue:worker-step w :now 1000 :prefetch 10)) "not due")
      (ok (= 2 (stack-task-queue:worker-held-count w)) "held by the worker")
      (ok (= 0 (%pending app "celery")) "received: not on the queue")
      (ok (= 1 (stack-task-queue:worker-step w :now 1030)) "eta reached")
      (ok (= 4 (stack-task-queue:result-get e :timeout 0)))
      (ok (eq :pending (stack-task-queue:result-state r)))
      (ok (= 1 (stack-task-queue:worker-step w :now 1060)) "countdown reached")
      (ok (= 3 (stack-task-queue:result-get r :timeout 0)))
      (ok (= 0 (stack-task-queue:worker-held-count w))))
    (ok (typep (%catch (lambda () (stack-task-queue:apply-async 'q-add '(1 2) :countdown 1 :eta 5)))
               'stack-task-queue:task-queue-error)
        "countdown and eta together are refused")))

(deftest queue-expired-is-revoked
  (with-qapp (app w)
    (let ((r (stack-task-queue:apply-async 'q-add '(1 2) :expires 10 :now 1000)))
      (ok (= 1 (stack-task-queue:worker-step w :now 1011)))
      (ok (eq :revoked (stack-task-queue:result-state r)))
      (ok (typep (%catch (lambda () (stack-task-queue:result-get r :timeout 0)))
                 'stack-task-queue:remote-task-error))
      (ok (= 0 (%pending app "celery")) "acked"))))

(deftest queue-autoretry-backoff
  ;; succeeds on retry 2 = third run; backoff 2 * 2^n: 2 s, then 4 s
  (with-qapp (app w)
    (let ((r (stack-task-queue:delay 'q-flaky 2)))
      (ok (= 1 (stack-task-queue:worker-step w :now 1000)))
      (ok (eq :retry (stack-task-queue:result-state r)))
      (ok (equal "TASK-PROTOCOL/TESTS::FLAKY-ERROR"
                 (getf (stack-task-queue:result-meta r) :error-type)))
      (ok (= 0 (stack-task-queue:worker-step w :now 1001)) "retry 1 held until 1002")
      (ok (= 1 (stack-task-queue:worker-step w :now 1002)))
      (ok (= 0 (stack-task-queue:worker-step w :now 1005)) "retry 2 held until 1006")
      (ok (= 1 (stack-task-queue:worker-step w :now 1006)))
      (ok (eq :ok (stack-task-queue:result-get r :timeout 0)))
      (ok (= 3 *calls*))
      (ok (= 2 (getf (stack-task-queue:result-meta r) :retries))))))

(deftest queue-autoretry-gives-up
  (with-qapp (app w)
    (let ((r (stack-task-queue:delay 'q-flaky 99)))
      (loop for now in '(1000 1002 1006 1100)
            do (stack-task-queue:worker-step w :now now))
      (ok (= 3 *calls*) "first run + max-retries 2")
      (ok (stack-task-queue:result-failed-p r))
      (ok (equal "TASK-PROTOCOL/TESTS::FLAKY-ERROR"
                 (getf (stack-task-queue:result-meta r) :error-type))
          "the last error is the failure")
      (ok (= 0 (%pending app "celery"))))))

(deftest queue-explicit-retry
  (with-qapp (app w)
    (let ((r (stack-task-queue:delay 'q-retry-self)))
      (ok (= 1 (stack-task-queue:worker-step w :now 1000)))
      (ok (eq :retry (stack-task-queue:result-state r)))
      (ok (= 0 (stack-task-queue:worker-step w :now 1004)) "default-retry-delay 5")
      (ok (= 1 (stack-task-queue:worker-step w :now 1005)))
      (ok (equal (stack-task-queue:async-result-id r)
                 (stack-task-queue:result-get r :timeout 0))
          "a retry keeps the task id"))
    (let ((r (stack-task-queue:delay 'q-retry-limit)))
      (loop for now from 2000 to 2003 do (stack-task-queue:worker-step w :now now))
      (ok (stack-task-queue:result-failed-p r))
      (ok (equal "TASK-PROTOCOL/QUEUE:MAX-RETRIES-EXCEEDED"
                 (getf (stack-task-queue:result-meta r) :error-type))))
    (ok (typep (%catch #'stack-task-queue:retry-task) 'stack-task-queue:task-queue-error)
        "retry-task outside a worker")))

(deftest queue-retry-countdown
  (let ((def (stack-task-queue:find-task 'q-flaky)))
    (ok (equal '(2 4 8) (loop for n below 3 collect (stack-task-queue:retry-countdown def n)))))
  (let ((def (stack-task-queue:register-task "tests.jitter" #'identity
                                             :retry-backoff t :retry-backoff-max 10)))
    (ok (loop repeat 50 always (<= 0 (stack-task-queue:retry-countdown def 5) 10))
        "full jitter in [0, retry-backoff-max]")
    (stack-task-queue:unregister-task "tests.jitter")
    (ok (null (stack-task-queue:find-task "tests.jitter" :errorp nil)))))

(deftest queue-acks-late-requeues-on-worker-lost
  (with-qapp (app w)
    (let ((r (stack-task-queue:delay 'q-late 7)))
      (ok (eq :lost (catch 'worker-lost (stack-task-queue:worker-step w))))
      (ok (= 1 (%pending app "celery")) "nacked back to the queue")
      (ok (= 1 (stack-task-queue:worker-step w)) "redelivered and run")
      (ok (= 7 (stack-task-queue:result-get r :timeout 0)))
      (ok (= 0 (%pending app "celery")) "acked after the run"))))

(deftest queue-acks-early-loses-on-worker-lost
  ;; Celery default: acked before the run, so a lost worker loses the call.
  (with-qapp (app w)
    (stack-task-queue:register-task 'q-early-lost
                                    (lambda () (throw 'worker-lost :lost)))
    (unwind-protect
         (progn
           (stack-task-queue:delay 'q-early-lost)
           (ok (eq :lost (catch 'worker-lost (stack-task-queue:worker-step w))))
           (ok (= 0 (%pending app "celery"))))
      (stack-task-queue:unregister-task 'q-early-lost))))

(deftest queue-bad-messages
  (with-qapp (app w)
    (let ((broker (stack-task-queue:task-app-broker app)))
      (stack-mq:publish broker "celery" (stack-mq:make-mq-message :payload "(not a body"))
      (let* ((seen nil)
             (ran (handler-bind ((stack-task-queue:bad-task-message
                                   (lambda (c)
                                     (push c seen)
                                     (%invoke (quote muffle-warning)))))
                    (stack-task-queue:worker-step w))))
        (ok (= 0 ran))
        (ok (= 1 (length seen)))
        (ok (typep (stack-task-queue:bad-task-message-cause (first seen))
                   'stack-task-queue:task-message-error))
        (ok (typep (stack-task-queue:task-message-error-cause
                    (stack-task-queue:bad-task-message-cause (first seen)))
                   'error)
            ":cause is the reader error"))
      (ok (= 0 (%pending app "celery")) "rejected by default")
      (stack-task-queue:apply-async "tests.nobody-knows" '(1))
      (handler-bind ((stack-task-queue:bad-task-message
                       (lambda (c)
                         (when (typep (stack-task-queue:bad-task-message-cause c)
                                      'stack-task-queue:unregistered-task)
                           (%invoke 'stack-task-queue:requeue-message)))))
        (stack-task-queue:worker-step w))
      (ok (= 1 (%pending app "celery")) "requeue-message puts it back"))))

(deftest queue-unserializable-result-fails
  (with-qapp (app w)
    (let ((r (stack-task-queue:delay 'q-unserializable)))
      (stack-task-queue:worker-step w)
      (ok (stack-task-queue:result-failed-p r))
      (ok (equal "TASK-PROTOCOL:TASK-SERIALIZATION-ERROR"
                 (getf (stack-task-queue:result-meta r) :error-type))))))

(deftest queue-body-codec
  (let* ((body (list :id "x" :task "t" :args (list 1 "ü" :k #(1 2) (cons 1 2) t nil)))
         (octets (stack-task-queue:encode-task-body body)))
    (ok (typep octets '(vector (unsigned-byte 8))))
    (ok (equalp body (stack-task-queue:decode-task-body octets)) "round-trips, UTF-8 included"))
  (ok (typep (%catch (lambda ()
                       (stack-task-queue:decode-task-body
                        (stack-encoding:encode-to-octets "#.(error \"no\")" :encoding :utf-8))))
             'stack-task-queue:task-message-error)
      "*read-eval* is off")
  (ok (typep (%catch (lambda () (stack-task-queue:encode-task-body (list :args (list (make-hash-table))))))
             'stack-task:task-serialization-error))
  (ok (typep (%catch (lambda () (stack-task-queue:encode-task-body (list :args (list 'q-add)))))
             'stack-task:task-serialization-error)
      "only keywords, T and NIL cross the wire (#22)")
  (let ((id (stack-task-queue:make-task-id)))
    (ok (= 36 (length id)))
    (ok (char= #\4 (char id 14)) "uuid version 4")
    (ok (not (equal id (stack-task-queue:make-task-id))))))

(defparameter *poison-bodies*
  '("#1=(:x 1 . #1#)"
    "(:id \"a\" :task \"TASK-PROTOCOL/TESTS:Q-ADD\" :args (zz-lane-probe-22))"
    "(:id \"a\" :task \"TASK-PROTOCOL/TESTS:Q-ADD\" :args (:zz-lane-probe-22k))"
    "(:id \"a\" :task \"TASK-PROTOCOL/TESTS:Q-ADD\" :args (cl-user::x))"
    "(:id \"a\" :task \"TASK-PROTOCOL/TESTS:Q-ADD\" :args (1 2) :eta \"x\")"
    "(:id \"a\" :task \"TASK-PROTOCOL/TESTS:Q-ADD\" :args (1 2) :expires \"y\")"
    "(:id \"a\" :task \"TASK-PROTOCOL/TESTS:Q-ADD\" :args (1 2) :retries -1)"
    "(:id \"a\" :task \"TASK-PROTOCOL/TESTS:Q-ADD\" :args (1 . 2))"
    ;; #27: a length prefix must not allocate (serdes-protocol#38).
    "(:id \"a\" :task \"TASK-PROTOCOL/TESTS:Q-ADD\" :args (#3000000(0)))"
    "(:id \"a\" :task \"TASK-PROTOCOL/TESTS:Q-ADD\" :args (#3000000*0))")
  "Bodies a worker must reject (#22, #27).")

(deftest queue-poison-bodies-are-rejected
  (dolist (text *poison-bodies*)
    (testing text
      (ok (typep (%catch (lambda ()
                           (stack-task-queue:decode-task-body
                            (stack-encoding:encode-to-octets text :encoding :utf-8))))
                 'stack-task-queue:task-message-error))))
  (ok (null (find-symbol "ZZ-LANE-PROBE-22" :cl-user)) "nothing interned")
  (ok (null (find-symbol "ZZ-LANE-PROBE-22K" :keyword)) "nothing interned")
  (with-qapp (app w)
    (let ((broker (stack-task-queue:task-app-broker app))
          (seen 0))
      (dolist (text *poison-bodies*)
        (stack-mq:publish broker "celery" (stack-mq:make-mq-message :payload text)))
      (let ((r (stack-task-queue:delay 'q-add 2 3)))
        (handler-bind ((stack-task-queue:bad-task-message
                         (lambda (c)
                           (declare (ignore c))
                           (incf seen)
                           (%invoke 'muffle-warning))))
          (ok (= 1 (stack-task-queue:worker-step w :prefetch 20))
              "the worker goes on to the good message"))
        (ok (= (length *poison-bodies*) seen))
        (ok (= 5 (stack-task-queue:result-get r :timeout 0))))
      (ok (= 0 (%pending app "celery")) "all rejected"))))

(deftest queue-custom-decoder-output-is-checked
  ;; #22: a body from a custom decoder is checked too, and any decoder
  ;; error rejects the message.
  (let ((app (stack-task-queue:make-task-app
              :broker (stack-mq:make-in-memory-mq-backend)
              :result-store (stack-cache:make-in-memory-ttl-cache)
              :body-decoder (lambda (octets)
                              (declare (ignore octets))
                              (list :id "a" :task "TASK-PROTOCOL/TESTS:Q-ADD"
                                    :args '(1 2) :eta "soon")))))
    (let ((w (stack-task-queue:make-task-worker :app app))
          (seen '()))
      (stack-mq:publish (stack-task-queue:task-app-broker app) "celery"
                        (stack-mq:make-mq-message :payload "x"))
      (handler-bind ((stack-task-queue:bad-task-message
                       (lambda (c) (push c seen) (%invoke 'muffle-warning))))
        (ok (= 0 (stack-task-queue:worker-step w))))
      (ok (= 1 (length seen)))
      (ok (typep (stack-task-queue:bad-task-message-cause (first seen))
                 'stack-task-queue:task-message-error))
      (ok (= 0 (%pending app "celery"))))))
