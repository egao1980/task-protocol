(in-package #:task-protocol/queue)

;;; Celery / RQ role: DEFTASK registers a function as a task; DELAY /
;;; APPLY-ASYNC publish a call to a queue on an mq-protocol broker and
;;; return an ASYNC-RESULT; a TASK-WORKER (worker.lisp) runs it. Results
;;; live in a cache-protocol store under "task-meta-<id>".

;;; ------------------------------------------------------------------
;;; Task definitions and the registry

(defclass task-definition ()
  ((name :initarg :name :reader task-name
         :documentation "Wire name (string).")
   (function :initarg :function :reader task-function)
   (queue :initarg :queue :initform nil :reader task-queue
          :documentation "Queue name, NIL: the app's default queue.")
   (max-retries :initarg :max-retries :initform 3 :reader task-max-retries
                :documentation "Retries after the first run; NIL: no limit.")
   (default-retry-delay :initarg :default-retry-delay :initform 180
                        :reader task-default-retry-delay
                        :documentation "Seconds before a retry without backoff.")
   (retry-backoff :initarg :retry-backoff :initform nil :reader task-retry-backoff
                  :documentation "NIL, T (factor 1) or a factor in seconds:
countdown = min(retry-backoff-max, factor * 2^retries).")
   (retry-backoff-max :initarg :retry-backoff-max :initform 600
                      :reader task-retry-backoff-max)
   (retry-jitter :initarg :retry-jitter :initform t :reader task-retry-jitter
                 :documentation "Full jitter on backoff: random in [0, countdown].")
   (autoretry-for :initarg :autoretry-for :initform nil :reader task-autoretry-for
                  :documentation "Condition type specifiers that retry instead of failing.")
   (acks-late :initarg :acks-late :initform nil :reader task-acks-late
              :documentation "NIL: ack before running. T: ack after; a run
that unwinds without finishing (worker lost) requeues the message.")
   (ignore-result :initarg :ignore-result :initform nil :reader task-ignore-result)
   (track-started :initarg :track-started :initform nil :reader task-track-started))
  (:documentation "One registered task: a function plus its delivery options."))

(defmethod print-object ((def task-definition) stream)
  (print-unreadable-object (def stream :type t)
    (format stream "~a" (task-name def))))

(defun task-definition-p (object)
  (typep object 'task-definition))

(defvar *task-registry* (make-hash-table :test #'equal)
  "Wire name → TASK-DEFINITION.")

(defun %symbol-task-name (symbol)
  (format nil "~a:~a"
          (if (symbol-package symbol) (package-name (symbol-package symbol)) "")
          (symbol-name symbol)))

(defun register-task (designator function &rest options
                      &key name queue max-retries default-retry-delay retry-backoff
                        retry-backoff-max retry-jitter autoretry-for acks-late
                        ignore-result track-started)
  "Register FUNCTION as a task. DESIGNATOR is a symbol (wire name
   \"PACKAGE:SYMBOL\" unless :NAME) or a string. OPTIONS are the
   TASK-DEFINITION slots. Replaces a prior registration of that name.
   → TASK-DEFINITION."
  (declare (ignore queue max-retries default-retry-delay retry-backoff
                   retry-backoff-max retry-jitter autoretry-for acks-late
                   ignore-result track-started))
  (check-type designator (or symbol string))
  (check-type function (or function symbol))
  (let* ((wire (or name (if (stringp designator)
                            designator
                            (%symbol-task-name designator))))
         (initargs (loop for (k v) on options by #'cddr
                         unless (eq k :name) append (list k v)))
         (def (apply #'make-instance 'task-definition
                     :name wire :function function initargs)))
    (check-type wire string)
    (setf (gethash wire *task-registry*) def)
    (when (symbolp designator)
      (setf (get designator 'task-definition) def))
    def))

(defun unregister-task (designator)
  "Remove the task named by DESIGNATOR. → the removed definition or NIL."
  (let ((def (find-task designator :errorp nil)))
    (when def
      (remhash (task-name def) *task-registry*)
      (when (symbolp designator)
        (remprop designator 'task-definition)))
    def))

(defun find-task (designator &key (errorp t))
  "The TASK-DEFINITION for DESIGNATOR (a definition, a symbol given to
   DEFTASK, or a wire name). Missing: UNREGISTERED-TASK with USE-VALUE
   (another designator, looked up again) when ERRORP, else NIL."
  (let ((def (typecase designator
               (task-definition designator)
               (symbol (or (get designator 'task-definition)
                           (gethash (%symbol-task-name designator) *task-registry*)))
               (string (gethash designator *task-registry*)))))
    (cond (def)
          ((not errorp) nil)
          (t (restart-case (error 'unregistered-task :name designator)
               (use-value (other)
                 :report "Use another task"
                 (find-task other)))))))

(defun list-tasks ()
  "Registered wire names, sorted."
  (sort (loop for k being the hash-keys of *task-registry* collect k) #'string<))

(defmacro deftask (name-and-options lambda-list &body body)
  "Define function NAME and register it as a task.
   NAME-AND-OPTIONS: NAME or (NAME &key name queue max-retries
   default-retry-delay retry-backoff retry-backoff-max retry-jitter
   autoretry-for acks-late ignore-result track-started).
   NAME stays an ordinary function: (NAME args) runs it here, (DELAY 'NAME
   args) runs it on a worker."
  (destructuring-bind (name &rest options)
      (if (listp name-and-options) name-and-options (list name-and-options))
    `(progn
       (defun ,name ,lambda-list ,@body)
       (register-task ',name ',name ,@(loop for (k v) on options by #'cddr
                                            append (list k (if (eq k :autoretry-for)
                                                               `',v
                                                               v))))
       ',name)))

(defun retry-countdown (definition retries &key (random-state *random-state*))
  "Seconds before retry number RETRIES + 1 of DEFINITION (Celery's
   exponential backoff with optional full jitter, else the default delay)."
  (let ((factor (task-retry-backoff definition)))
    (if factor
        (let ((c (min (task-retry-backoff-max definition)
                      (* (if (eq factor t) 1 factor) (expt 2 retries)))))
          (if (task-retry-jitter definition)
              (random (1+ (floor c)) random-state)
              c))
        (task-default-retry-delay definition))))

;;; ------------------------------------------------------------------
;;; App: broker + result store

(defclass task-app ()
  ((broker :initarg :broker :initform nil :accessor task-app-broker
           :documentation "mq-protocol backend; NIL: STACK-MQ:*MQ-BACKEND*.")
   (result-store :initarg :result-store :initform nil :accessor task-app-result-store
                 :documentation "cache-protocol backend, or NIL (no results).")
   (default-queue :initarg :default-queue :initform "celery"
                  :accessor task-app-default-queue)
   (result-expires :initarg :result-expires :initform 86400
                   :accessor task-app-result-expires
                   :documentation "Result TTL in seconds; NIL: keep.")
   (body-encoder :initarg :body-encoder :initform #'encode-task-body
                 :accessor task-app-body-encoder)
   (body-decoder :initarg :body-decoder :initform #'decode-task-body
                 :accessor task-app-body-decoder))
  (:documentation "Where task calls go (BROKER) and where results land (RESULT-STORE)."))

(defun task-app-p (object)
  (typep object 'task-app))

(defvar *task-app* nil
  "Default TASK-APP for DELAY / APPLY-ASYNC / MAKE-TASK-WORKER.")

(defun make-task-app (&rest initargs &key broker result-store default-queue
                                          result-expires body-encoder body-decoder)
  "→ TASK-APP. See the slot docs."
  (declare (ignore broker result-store default-queue result-expires
                   body-encoder body-decoder))
  (apply #'make-instance 'task-app initargs))

(defun %app (app)
  (or app *task-app*
      (error 'task-queue-error :message "no task app: pass :app or bind *task-app*")))

(defun %broker (app)
  (or (task-app-broker app) stack-mq:*mq-backend*))

(defun %meta-key (id)
  (format nil "task-meta-~a" id))

(defun %store-meta (app id meta)
  "Write META for task ID when APP has a result store."
  (let ((store (task-app-result-store app)))
    (when store
      (stack-cache:cache-put store (%meta-key id) (%print-sexp (list* :id id meta))
                             :ttl (task-app-result-expires app)))
    meta))

(defun %publish-body (app queue body)
  (stack-mq:publish (%broker app) queue
                    (stack-mq:make-mq-message
                     :key (getf body :id)
                     :payload (funcall (task-app-body-encoder app) body))))

;;; ------------------------------------------------------------------
;;; Sending

(defclass async-result ()
  ((id :initarg :id :reader async-result-id)
   (app :initarg :app :reader async-result-app))
  (:documentation "Handle on a sent task call: its id and the app whose
result store holds its state."))

(defmethod print-object ((r async-result) stream)
  (print-unreadable-object (r stream :type t)
    (format stream "~a" (async-result-id r))))

(defun async-result-p (object)
  (typep object 'async-result))

(defun make-async-result (id &key (app *task-app*))
  "Handle for task ID (e.g. an id kept across requests)."
  (make-instance 'async-result :id id :app (%app app)))

(defun apply-async (task args &key (app *task-app*) countdown eta expires queue
                                   task-id parent-id root-id
                                   (now (get-universal-time)))
  "Publish a call of TASK with ARGS (a list) to its queue. TASK: a
   definition, a DEFTASK symbol or a wire name (a string not registered
   here is sent as is, like Celery's send_task). COUNTDOWN (seconds from
   NOW) or ETA (universal time): not before then. EXPIRES (seconds from
   NOW): a worker that gets it later marks it :REVOKED without running it.
   QUEUE overrides the task's queue. → ASYNC-RESULT."
  (check-type args list)
  (when (and countdown eta)
    (error 'task-queue-error :message "give COUNTDOWN or ETA, not both"))
  (let* ((app (%app app))
         (def (if (stringp task)
                  (find-task task :errorp nil)
                  (find-task task)))
         (name (if def (task-name def) task))
         (id (or task-id (make-task-id)))
         (body (list :protocol +task-protocol-version+
                     :id id
                     :task name
                     :args args
                     :retries 0
                     :eta (cond (countdown (+ now countdown)) (eta eta))
                     :expires (and expires (+ now expires))
                     :parent-id parent-id
                     :root-id (or root-id id)))
         (queue (or queue (and def (task-queue def)) (task-app-default-queue app))))
    (%publish-body app queue body)
    (make-instance 'async-result :id id :app app)))

(defun delay (task &rest args)
  "(APPLY-ASYNC TASK ARGS) with the default app. → ASYNC-RESULT."
  (apply-async task args))

;;; ------------------------------------------------------------------
;;; Results

(defun result-meta (result)
  "The stored meta plist of RESULT (:STATUS :RESULT :ERROR-TYPE :ERROR
   :RETRIES :TASK :DATE-DONE), or NIL while nothing is stored. No result
   store: RESULT-STORE-MISSING, USE-VALUE."
  (let ((store (task-app-result-store (async-result-app result))))
    (if (null store)
        (restart-case (error 'result-store-missing)
          (use-value (meta) :report "Use a meta plist" meta))
        (let ((text (stack-cache:cache-get store (%meta-key (async-result-id result)))))
          (and text (%read-sexp text :unknown-symbol #'%keyword-or-name))))))

(defun result-state (result)
  "One of :PENDING (unknown / not started) :STARTED :RETRY :SUCCESS
   :FAILURE :REVOKED."
  (or (getf (result-meta result) :status) :pending))

(defun result-ready-p (result)
  (and (member (result-state result) '(:success :failure :revoked)) t))

(defun result-successful-p (result)
  (eq :success (result-state result)))

(defun result-failed-p (result)
  (eq :failure (result-state result)))

(defun %remote-error (result meta)
  (restart-case
      (error 'remote-task-error
             :task-id (async-result-id result)
             :task-name (getf meta :task)
             :error-type (getf meta :error-type)
             :report (getf meta :error))
    (use-value (value) :report "Return a value instead" value)))

(defun result-get (result &key timeout (interval 1/10) (propagate t))
  "Wait for RESULT to be ready, polling every INTERVAL seconds, and return
   its value. TIMEOUT NIL waits forever; past it TASK-RESULT-TIMEOUT
   (USE-VALUE, RETRY). A failed or revoked task signals REMOTE-TASK-ERROR
   (USE-VALUE) when PROPAGATE, else returns (values NIL meta)."
  (let ((deadline (and timeout
                       (+ (get-internal-real-time)
                          (round (* timeout internal-time-units-per-second))))))
    (loop
      (let* ((meta (result-meta result))
             (status (getf meta :status)))
        (case status
          (:success (return (values (getf meta :result) meta)))
          ((:failure :revoked)
           (return (if propagate
                       (%remote-error result meta)
                       (values nil meta))))))
      (when (and deadline (>= (get-internal-real-time) deadline))
        (restart-case
            (error 'task-result-timeout :task-id (async-result-id result)
                                        :seconds timeout)
          (use-value (value) :report "Return a value instead"
            (return value))
          (retry () :report "Wait another round"
            (setf deadline (+ (get-internal-real-time)
                              (round (* timeout internal-time-units-per-second)))))))
      (sleep interval))))

(defun forget-result (result)
  "Delete RESULT's stored meta. → T if there was one."
  (let ((store (task-app-result-store (async-result-app result))))
    (and store (stack-cache:cache-delete store (%meta-key (async-result-id result))))))
