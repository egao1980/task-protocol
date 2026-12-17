(in-package #:task-protocol/queue)

;;; Worker: poll the app's queues, run due calls, hold ETA calls.
;;;
;;; Semantics (Celery defaults unless said):
;;; - Ack early: the message is acked before the task runs. With
;;;   :ACKS-LATE T it is acked after the run (success, failure or retry);
;;;   a run that unwinds without finishing (worker lost, thread killed,
;;;   restart taken outside) NACKs it with requeue, so the broker hands it
;;;   out again.
;;; - ETA / countdown: a message not due yet is held by the worker, not
;;;   acked, and runs on the first WORKER-STEP at or after its ETA.
;;; - Expires: a message run after its expiry is acked and marked :REVOKED.
;;; - Retry: RETRY-TASK in the body, or an error of a type in
;;;   :AUTORETRY-FOR, publishes a new message (same id, retries + 1, ETA =
;;;   now + countdown) to the same queue and stores :RETRY. Past
;;;   :MAX-RETRIES the task fails (the error, or MAX-RETRIES-EXCEEDED).
;;; - Other errors: :FAILURE with the condition's type and report.
;;; - Unknown task / undecodable body: UNREGISTERED-TASK /
;;;   TASK-MESSAGE-ERROR is the cause of a BAD-TASK-MESSAGE warning with
;;;   restarts REQUEUE-MESSAGE and REJECT-MESSAGE; unhandled, the message
;;;   is rejected (nack, no requeue).

(defvar *current-request* nil
  "Body plist of the task call running on this thread, or NIL.")

(defun current-task-request () *current-request*)
(defun current-task-id () (getf *current-request* :id))
(defun current-task-retries () (getf *current-request* :retries))

(defun retry-task (&key countdown eta (max-retries nil max-retries-p) condition)
  "From inside a running task: end this run and send it again. COUNTDOWN
   seconds (or ETA, universal time) override the task's backoff;
   MAX-RETRIES overrides the task's; CONDITION is stored as the reason
   (and becomes the failure once retries are used up). Does not return."
  (unless *current-request*
    (error 'task-queue-error :message "RETRY-TASK outside a running task"))
  (throw '%retry (list* :retry :countdown countdown :eta eta :condition condition
                        (and max-retries-p (list :max-retries max-retries)))))

(defclass task-worker ()
  ((app :initarg :app :reader task-worker-app)
   (queues :initarg :queues :reader task-worker-queues)
   (id :initarg :id :reader task-worker-id)
   (held :initform '() :accessor %worker-held
         :documentation "(eta body queue message) entries, ETA order."))
  (:documentation "One consumer of an app's queues. Not shared across threads:
run one worker per thread."))

(defun task-worker-p (object)
  (typep object 'task-worker))

(defun make-task-worker (&key (app *task-app*) queues id)
  "QUEUES: names to consume, default the app's default queue."
  (let ((app (%app app)))
    (make-instance 'task-worker
                   :app app
                   :queues (or queues (list (task-app-default-queue app)))
                   :id (or id (format nil "worker-~a" (subseq (make-task-id) 0 8))))))

(defun worker-held-count (worker)
  "Messages held for a later ETA (received, not acked)."
  (length (%worker-held worker)))

(defun %ack (worker message)
  (stack-mq:ack (%broker (task-worker-app worker)) message))

(defun %nack (worker message requeue)
  (stack-mq:nack (%broker (task-worker-app worker)) message :requeue requeue))

(defun %bad-message (worker message condition)
  "WARN BAD-TASK-MESSAGE for CONDITION; reject MESSAGE unless a handler
   requeues it (MUFFLE-WARNING rejects quietly).
   → :REJECTED or :REQUEUED."
  (restart-case
      (progn (warn (quote bad-task-message) :cause condition :message-object message)
             (%nack worker message nil)
             :rejected)
    (requeue-message ()
      :report "Put the message back on its queue"
      (%nack worker message t)
      :requeued)
    (reject-message ()
      :report "Drop the message (dead-letter it where the broker does)"
      (%nack worker message nil)
      :rejected)))

(defun %error-type (condition)
  (with-standard-io-syntax
    (prin1-to-string (type-of condition))))

(defun %failure-meta (body condition retries)
  (list :status :failure :task (getf body :task)
        :error-type (%error-type condition)
        :error (princ-to-string condition)
        :retries retries))

(defun %run-body (def body)
  "Run DEF on BODY's args. → (:success value) | (:retry . plist) |
   (:failure condition)."
  (let ((*current-request* body))
    (catch '%retry
      (handler-case (list :success (apply (task-function def) (getf body :args)))
        (error (c)
          (if (some (lambda (type) (typep c type)) (task-autoretry-for def))
              (list :retry :condition c)
              (list :failure c)))))))

(defun %finish (worker def body queue outcome now)
  "Store OUTCOME's result and send a retry when due."
  (let* ((app (task-worker-app worker))
         (id (getf body :id))
         (retries (getf body :retries 0)))
    (ecase (first outcome)
      (:success
       (unless (task-ignore-result def)
         (handler-case
             (%store-meta app id (list :status :success :task (task-name def)
                                       :result (second outcome)
                                       :retries retries :date-done now))
           (stack-task:task-serialization-error (c)
             (%store-meta app id (%failure-meta body c retries))))))
      (:failure
       (%store-meta app id (list* :date-done now
                                  (%failure-meta body (second outcome) retries))))
      (:retry
       (destructuring-bind (&key countdown eta (max-retries nil max-p) condition)
           (rest outcome)
         (let ((limit (if max-p max-retries (task-max-retries def))))
           (if (and limit (>= retries limit))
               (%store-meta app id
                            (list* :date-done now
                                   (%failure-meta body
                                                  (or condition
                                                      (make-condition 'max-retries-exceeded
                                                                      :task-id id
                                                                      :retries retries))
                                                  retries)))
               (let ((at (or eta (+ now (or countdown (retry-countdown def retries))))))
                 (%publish-body app queue (list* :retries (1+ retries) :eta at
                                                 (loop for (k v) on body by #'cddr
                                                       unless (member k '(:retries :eta))
                                                         append (list k v))))
                 (%store-meta app id (list :status :retry :task (task-name def)
                                           :retries retries
                                           :error-type (and condition (%error-type condition))
                                           :error (and condition (princ-to-string condition)))))))))))
  outcome)

(defun %execute (worker body queue message now)
  "Run one due call. → T when the task ran (or was revoked), NIL when the
   message was rejected / requeued."
  (let ((def (find-task (getf body :task) :errorp nil))
        (app (task-worker-app worker)))
    (cond
      ((null def)
       (%bad-message worker message
                     (make-condition 'unregistered-task :name (getf body :task)))
       nil)
      ((and (getf body :expires) (> now (getf body :expires)))
       (%ack worker message)
       (%store-meta app (getf body :id)
                    (list :status :revoked :task (task-name def)
                          :error-type "EXPIRED" :error "expired before it ran"
                          :retries (getf body :retries 0) :date-done now))
       t)
      (t
       (let ((late (task-acks-late def))
             (done nil))
         (unless late (%ack worker message))
         (when (task-track-started def)
           (%store-meta app (getf body :id)
                        (list :status :started :task (task-name def)
                              :worker (task-worker-id worker)
                              :retries (getf body :retries 0))))
         (unwind-protect
              (progn (%finish worker def body queue (%run-body def body) now)
                     (setf done t))
           (when late
             (if done
                 (%ack worker message)
                 (%nack worker message t))))
         t)))))

(defun worker-step (worker &key (now (get-universal-time)) (prefetch 1) timeout)
  "One round: run held calls now due, then poll each queue for up to
   PREFETCH messages (TIMEOUT seconds per poll, NIL: no wait); run the due
   ones and hold the rest. → number of calls run."
  (let ((ran 0)
        (app (task-worker-app worker)))
    (loop while (and (%worker-held worker)
                     (<= (first (first (%worker-held worker))) now))
          do (destructuring-bind (eta body queue message) (pop (%worker-held worker))
               (declare (ignore eta))
               (when (%execute worker body queue message now)
                 (incf ran))))
    (dolist (queue (task-worker-queues worker))
      (dolist (message (stack-mq:poll-messages (%broker app) queue
                                               :n prefetch :timeout timeout))
        (let ((body (handler-case
                        (%check-task-body
                         (funcall (task-app-body-decoder app)
                                  (stack-mq:mq-message-payload message)))
                      (task-message-error (c)
                        (%bad-message worker message c)
                        nil)
                      ;; Any decoder failure rejects the message instead of
                      ;; unwinding the worker (#22).
                      (error (c)
                        (%bad-message worker message
                                      (make-condition 'task-message-error
                                                      :message "body could not be decoded"
                                                      :cause c))
                        nil))))
          (when body
            (let ((eta (getf body :eta)))
              (if (and eta (> eta now))
                  (setf (%worker-held worker)
                        (merge 'list (list (list eta body queue message))
                               (%worker-held worker) #'< :key #'first))
                  (when (%execute worker body queue message now)
                    (incf ran))))))))
    ran))

(defun run-worker (worker &key (until (constantly nil)) (interval 1/2) max-tasks
                               (prefetch 1))
  "Loop WORKER-STEP until UNTIL (a function of no arguments) is true or
   MAX-TASKS calls ran; sleeps INTERVAL seconds after an idle round.
   → number of calls run."
  (let ((total 0))
    (loop until (or (funcall until)
                    (and max-tasks (>= total max-tasks)))
          do (let ((ran (worker-step worker :prefetch prefetch)))
               (incf total ran)
               (when (zerop ran) (sleep interval))))
    total))
