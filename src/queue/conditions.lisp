(in-package #:task-protocol/queue)

;;; Task-queue conditions: TASK-ERRORs (MESSAGE / TASK slots), plus the
;;; worker warning BAD-TASK-MESSAGE.
;;; Restarts, established by the signalling operation:
;;;   UNREGISTERED-TASK    APPLY-ASYNC / FIND-TASK: USE-VALUE (another designator).
;;;   BAD-TASK-MESSAGE     Worker (a WARNING, CAUSE: UNREGISTERED-TASK or
;;;                        TASK-MESSAGE-ERROR): REQUEUE-MESSAGE, REJECT-MESSAGE,
;;;                        MUFFLE-WARNING; unhandled, the message is rejected.
;;;   REMOTE-TASK-ERROR    RESULT-GET: USE-VALUE (the value to return).
;;;   TASK-RESULT-TIMEOUT  RESULT-GET: USE-VALUE, RETRY (wait another round).
;;;   RESULT-STORE-MISSING RESULT-GET / RESULT-META: USE-VALUE (the meta plist).

(define-condition task-queue-error (stack-task:task-error)
  ()
  (:report (lambda (c s)
             (format s "task queue error~@[: ~a~]" (stack-task:task-error-message c)))))

(define-condition unregistered-task (task-queue-error)
  ((name :initarg :name :reader unregistered-task-name :initform nil))
  (:report (lambda (c s)
             (format s "unregistered task ~s~@[: ~a~]"
                     (unregistered-task-name c) (stack-task:task-error-message c)))))

(define-condition task-message-error (task-queue-error)
  ((message-object :initarg :message-object :reader task-message-error-message
                   :initform nil)
   (cause :initarg :cause :reader task-message-error-cause :initform nil))
  (:report (lambda (c s)
             (format s "bad task message~@[: ~a~]~@[ (~a)~]"
                     (stack-task:task-error-message c)
                     (task-message-error-cause c)))))

(define-condition remote-task-error (task-queue-error)
  ((task-id :initarg :task-id :reader remote-task-error-task-id :initform nil)
   (task-name :initarg :task-name :reader remote-task-error-task-name :initform nil)
   (error-type :initarg :error-type :reader remote-task-error-type :initform nil)
   (report :initarg :report :reader remote-task-error-report :initform nil))
  (:report (lambda (c s)
             (format s "task ~a~@[ (~a)~] failed~@[ with ~a~]~@[: ~a~]"
                     (remote-task-error-task-id c)
                     (remote-task-error-task-name c)
                     (remote-task-error-type c)
                     (remote-task-error-report c)))))

(define-condition task-result-timeout (task-queue-error stack-task:task-timeout)
  ((task-id :initarg :task-id :reader task-result-timeout-task-id :initform nil)
   (seconds :initarg :seconds :reader task-result-timeout-seconds :initform nil))
  (:report (lambda (c s)
             (format s "no result for task ~a within ~a s"
                     (task-result-timeout-task-id c)
                     (task-result-timeout-seconds c)))))

(define-condition result-store-missing (task-queue-error)
  ()
  (:report (lambda (c s)
             (format s "the task app has no result store~@[: ~a~]"
                     (stack-task:task-error-message c)))))

(define-condition max-retries-exceeded (task-queue-error)
  ((task-id :initarg :task-id :reader max-retries-exceeded-task-id :initform nil)
   (retries :initarg :retries :reader max-retries-exceeded-retries :initform nil))
  (:report (lambda (c s)
             (format s "task ~a: max retries (~a) exceeded"
                     (max-retries-exceeded-task-id c)
                     (max-retries-exceeded-retries c)))))

(define-condition bad-task-message (warning)
  ((cause :initarg :cause :reader bad-task-message-cause :initform nil)
   (message-object :initarg :message-object :reader bad-task-message-message
                   :initform nil))
  (:report (lambda (c s)
             (format s "rejecting task message: ~a" (bad-task-message-cause c))))
  (:documentation "WARNed by a worker for a message it cannot run. CAUSE is
an UNREGISTERED-TASK or TASK-MESSAGE-ERROR. Restarts REQUEUE-MESSAGE,
REJECT-MESSAGE (the default once the warning returns) and MUFFLE-WARNING
(reject quietly)."))
