(in-package #:task-protocol)

;;; In-memory journal + compaction / redaction (A7 reuses REDACTION-POLICY).

(defclass redaction-policy ()
  ((keys :initarg :keys :accessor redaction-policy-keys
         :initform redaction-protocol:*secret-key-patterns*)
   (texts :initarg :texts :reader redaction-policy-texts :initform t)))

(defun make-redaction-policy (&key (keys redaction-protocol:*secret-key-patterns*) (texts t))
  "KEYS are patterns as in REDACTION-PROTOCOL:SECRET-KEY-P: api-key also matches
apiKey, API_KEY and apikey; '() redacts nothing. A key such as refresh_tokens is
secret unless its value is a number, as in input_tokens. TEXTS: also search
strings for secrets (REDACTION-PROTOCOL:REDACT-TEXT)."
  (make-instance 'redaction-policy
                 :keys (mapcar (lambda (k) (string-downcase (string k)))
                               keys)
                 :texts texts))

(defun %sensitive-key-p (key policy value)
  (and (or (stringp key) (symbolp key))
       (redaction-protocol:secret-key-p key :patterns (redaction-policy-keys policy)
                                            :value value)))

(defun %redact-text (policy text)
  (if (redaction-policy-texts policy)
      (redaction-protocol:redact-text text :patterns (redaction-policy-keys policy))
      text))

(defun %secret-ref (policy key)
  "What stands in place of the value of KEY. KEY can be a text that holds a secret."
  (list :secret-ref (%redact-text policy (string-downcase (string key)))))

(defun %already-secret-ref-p (value)
  (and (consp value)
       (eq (first value) :secret-ref)))

(defun %redact-value (policy key value)
  (cond
    ((%already-secret-ref-p value) value)
    ((%sensitive-key-p key policy value) (%secret-ref policy key))
    (t (%redact-tree policy value))))

(defun %plist-p (list)
  "T when LIST is a proper list of even length whose keys are symbols, strings
   or hidden already. Dotted lists (alist entries) are not plists (#21)."
  (and (listp list)
       (loop for tail on list by #'cddr
             always (and (consp (cdr tail))
                         (listp (cddr tail))
                         (let ((k (car tail)))
                           (or (stringp k) (symbolp k) (%already-secret-ref-p k)))))))

(defun %uniform-list-p (list)
  "True for a list that is all strings or all symbols, besides what is hidden
   already: names, or keys with their values. Nothing in it tells which (#42)."
  (flet ((all (type)
           (loop for tail = list then (cdr tail)
                 while (consp tail)
                 always (or (typep (car tail) type) (%already-secret-ref-p (car tail))))))
    (or (all 'string) (all 'symbol))))

(defun %plist-start-p (policy tail whole)
  "Does a plist start at TAIL? With a keyword or a sensitive key, \"secret\" or
   password; with another string only when TAIL is the WHOLE list."
  (let ((key (first tail)))
    (and (consp (rest tail))
         (or (keywordp key)
             (and whole (stringp key))
             (%sensitive-key-p key policy (second tail)))
         (%plist-p tail))))

(defun %lone-key-p (policy key value)
  "Is KEY sensitive outside of a plist? A keyword before something that is no
   keyword, and a command-line flag: \"--password\" \"p1\"."
  (and (or (and (keywordp key) (not (keywordp value)))
           (and (stringp key) (stringp value)
                (plusp (length key)) (char= #\- (char key 0))
                (notany (lambda (c) (find c '(#\= #\Space #\Tab #\Newline))) key)))
       (%sensitive-key-p key policy value)))

(defun %redact-list-once (policy list)
  "LIST, a cons, with the value of each sensitive key replaced in its place, so
   the length stays. A key is
   - in a list of only strings or only symbols (%UNIFORM-LIST-P), every element.
     Names that must stay go in a vector (#42);
   - every second element of a plist, which can follow other elements;
   - a keyword before a value, or a command-line flag, anywhere (%LONE-KEY-P);
   - the car of a pair with an atom."
  (loop with uniform = (%uniform-list-p list)
        with plist = nil and key-place = nil
        with key = nil and hide = nil   ; HIDE: the next element is the value of KEY
        with out = '()
        with tail = list
        do (when (or (atom tail)
                     (and (not plist) (not uniform) (%already-secret-ref-p tail)))
             (return (nreconc out (if (consp tail) tail (%redact-tree policy tail)))))
           (when (and (not plist) (not uniform) (%plist-start-p policy tail (eq tail list)))
             (setf plist t key-place t))
           (destructuring-bind (item . rest) tail
             (push (cond ((not hide) (%redact-tree policy item))
                         ((%already-secret-ref-p item) item)
                         (t (%secret-ref policy key)))
                   out)
             (when (and rest (atom rest))
               (return (nreconc out (if (and hide (%sensitive-key-p item policy rest))
                                        (%secret-ref policy key)
                                        (%redact-value policy item rest)))))
             ;; a hidden item can be a key too, "--password" "--token" "t1", or
             ;; the secret itself: what follows it keeps the KEY shown before
             (unless hide (setf key item))
             (setf hide (and rest
                             (if uniform
                                 (%sensitive-key-p item policy (first rest))
                                 (or (and key-place (%sensitive-key-p item policy (first rest)))
                                     (and (or (not plist) (stringp item))
                                          (%lone-key-p policy item (first rest))))))
                   key-place (and plist (not key-place))
                   tail rest))))

(defun %redact-list (policy list)
  "%REDACT-LIST-ONCE, and once more when what it hid leaves only strings or only
   symbols: a second redaction of the result must change nothing."
  (let ((out (%redact-list-once policy list)))
    (if (and (not (%uniform-list-p list)) (%uniform-list-p out))
        (%redact-list-once policy out)
        out)))

(defun %redact-tree (policy value)
  (cond
    ((hash-table-p value)
     (let ((out (make-hash-table :test (hash-table-test value))))
       (maphash (lambda (k v)
                  (setf (gethash k out) (%redact-value policy k v)))
                value)
       out))
    ((%already-secret-ref-p value) value)
    ((consp value) (%redact-list policy value))
    ((stringp value) (%redact-text policy value))
    ((vectorp value)
     (map 'vector (lambda (x) (%redact-tree policy x)) value))
    (t value)))

(defgeneric redact-event (policy event)
  (:documentation "Field-level redaction of EVENT payloads. Mutates EVENT.
   Sensitive keys become (:SECRET-REF name). A7 reuses this policy object."))

(defmethod redact-event ((policy null) event)
  event)

(defmethod redact-event ((policy redaction-policy) (event task-event))
  event)

(defmethod redact-event ((policy redaction-policy) (event step-completed))
  (setf (step-result event) (%redact-tree policy (step-result event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event child-spawned))
  (setf (event-child-input event) (%redact-tree policy (event-child-input event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event task-completed))
  (setf (event-result event) (%redact-tree policy (event-result event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event task-failed))
  (setf (event-reason event) (%redact-tree policy (event-reason event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event job-transition))
  (setf (job-transition-reason event)
        (%redact-tree policy (job-transition-reason event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event job-progress))
  (setf (job-progress-message event)
        (%redact-tree policy (job-progress-message event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event children-joined))
  (setf (join-result event) (%redact-tree policy (join-result event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event wait-input))
  (setf (wait-prompt event) (%redact-tree policy (wait-prompt event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event journal-snapshot))
  (setf (snapshot-result event) (%redact-tree policy (snapshot-result event))
        (snapshot-steps event) (%redact-tree policy (snapshot-steps event))
        (snapshot-receipts event) (%redact-tree policy (snapshot-receipts event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event effect-receipt))
  (setf (effect-receipt-payload event)
        (%redact-tree policy (effect-receipt-payload event)))
  event)

(defmethod redact-event ((policy redaction-policy) (event runtime-transition))
  (setf (runtime-transition-payload event)
        (%redact-tree policy (runtime-transition-payload event)))
  event)

(defun journal-runtime-transition (journal &key task-id runtime-id
                                          from-phase to-phase
                                          snapshot-ref worker-id
                                          secret-refs payload)
  "Append a RUNTIME-TRANSITION. SECRET-REFS stay refs; PAYLOAD is redacted."
  (append-event journal
                (make-runtime-transition
                 :task-id (or task-id runtime-id)
                 :runtime-id runtime-id
                 :from-phase from-phase
                 :to-phase to-phase
                 :snapshot-ref snapshot-ref
                 :worker-id worker-id
                 :secret-refs secret-refs
                 :payload payload)))

(defclass retention-policy ()
  ((max-age :initarg :max-age :accessor retention-policy-max-age :initform nil)
   (max-count :initarg :max-count :accessor retention-policy-max-count
              :initform nil)
   (per-class :initarg :per-class :accessor retention-policy-per-class
              :initform nil
              :documentation
              "Alist of event class or type keyword → (:max-age N :max-count N).")))

(defun make-retention-policy (&key max-age max-count per-class)
  (make-instance 'retention-policy
                 :max-age max-age
                 :max-count max-count
                 :per-class per-class))

(defun %class-retention (policy event)
  (let ((per (retention-policy-per-class policy))
        (type (event-type-keyword event))
        (class (class-name (class-of event))))
    (or (cdr (assoc type per))
        (cdr (assoc class per))
        (list :max-age (retention-policy-max-age policy)
              :max-count (retention-policy-max-count policy)))))

(defun %apply-retention (events policy &optional (now (get-universal-time)))
  (unless policy
    (return-from %apply-retention events))
  (let ((kept '())
        (counts (make-hash-table :test #'eq)))
    (dolist (event (reverse events))
      (let* ((rules (%class-retention policy event))
             (max-age (getf rules :max-age))
             (max-count (getf rules :max-count))
             (class (class-name (class-of event)))
             (n (gethash class counts 0))
             (age (and (event-timestamp event)
                       (- now (event-timestamp event)))))
        (cond
          ((and max-age age (> age max-age)))
          ((and max-count (>= n max-count)))
          (t
           (push event kept)
           (setf (gethash class counts) (1+ n))))))
    kept))

(defstruct (%task-log (:constructor %make-task-log ()))
  "One task's events in an IN-MEMORY-JOURNAL: HEAD is the oldest-first list,
   TAIL its last cons (so an append does not walk or copy the history),
   LAST-SEQ the EVENT-SEQ of the last event added, kept when the list is
   emptied so that numbers are not reused."
  (head '() :type list)
  (tail '() :type list)
  (last-seq nil))

(defclass in-memory-journal ()
  ((events :accessor in-memory-journal-table
           :initform (make-hash-table :test #'equal)
           :documentation "task-id → %TASK-LOG. Read and written under LOCK.")
   (lock :reader in-memory-journal-lock
         :initform (stack-concurrency:make-lock :name "task-protocol journal")
         :documentation "Held for each read and change of EVENTS, so appends
           from several threads lose nothing (#38). Not recursive: nothing
           run under it calls back into the journal.")
   (redaction-policy :initarg :redaction-policy
                     :accessor journal-redaction-policy
                     :initform (make-redaction-policy))
   (retention-policy :initarg :retention-policy
                     :accessor journal-retention-policy
                     :initform nil)))

(defmacro %with-journal-lock ((journal) &body body)
  `(stack-concurrency:with-lock ((in-memory-journal-lock ,journal)) ,@body))

(defun %log-events (journal task-id)
  "The oldest-first event list of TASK-ID, not copied. Call under the lock."
  (let ((log (gethash task-id (in-memory-journal-table journal))))
    (and log (%task-log-head log))))

(defun %log-set-events (journal task-id events)
  "Make EVENTS (a list the log may keep and extend) the events of TASK-ID.
   Call under the lock. → the log."
  (let* ((table (in-memory-journal-table journal))
         (log (or (gethash task-id table)
                  (setf (gethash task-id table) (%make-task-log))))
         (tail (last events)))
    (setf (%task-log-head log) events
          (%task-log-tail log) tail)
    (when tail
      (setf (%task-log-last-seq log) (event-seq (car tail))))
    log))

(defun %log-push (journal task-id event)
  "Add EVENT as the newest event of TASK-ID, numbering it when it has no
   EVENT-SEQ. Constant time. Call under the lock. → EVENT."
  (let* ((table (in-memory-journal-table journal))
         (log (or (gethash task-id table)
                  (setf (gethash task-id table) (%make-task-log))))
         (cell (list event)))
    (unless (event-seq event)
      (setf (event-seq event) (1+ (or (%task-log-last-seq log) 0))))
    (if (%task-log-tail log)
        (setf (cdr (%task-log-tail log)) cell)
        (setf (%task-log-head log) cell))
    (setf (%task-log-tail log) cell
          (%task-log-last-seq log) (event-seq event))
    event))

(defun in-memory-journal-p (x)
  (typep x 'in-memory-journal))

(defun make-in-memory-journal (&key events redaction-policy retention-policy)
  (let ((journal (make-instance 'in-memory-journal
                                :redaction-policy (or redaction-policy
                                                      (make-redaction-policy))
                                :retention-policy retention-policy)))
    (when events
      (import-events journal events))
    journal))

(defun copy-in-memory-journal (journal)
  (let ((copy (make-in-memory-journal
               :redaction-policy (journal-redaction-policy journal)
               :retention-policy (journal-retention-policy journal)))
        (logs '()))
    (%with-journal-lock (journal)
                        (maphash (lambda (id log)
                                   (push (list id
                                               (mapcar #'copy-event (%task-log-head log))
                                               (%task-log-last-seq log))
                                         logs))
                                 (in-memory-journal-table journal)))
    (loop for (id events last-seq) in logs
          do (let ((log (%log-set-events copy id events)))
               (setf (%task-log-last-seq log) last-seq)))
    copy))

(defun %task-id (task)
  (if (durable-task-p task)
      (durable-task-id task)
      task))

(defmethod journal-events ((journal in-memory-journal) task)
  (let ((id (%task-id task)))
    (%with-journal-lock (journal)
                        (copy-list (%log-events journal id)))))

(defmethod delete-task-events ((journal in-memory-journal) task)
  (let ((id (%task-id task)))
    (%with-journal-lock (journal)
                        (let ((n (length (%log-events journal id))))
                          (remhash id (in-memory-journal-table journal))
                          n))))

(defmethod delete-task-events-before ((journal in-memory-journal) task seq)
  (check-type seq integer)
  (let ((id (%task-id task)))
    (%with-journal-lock (journal)
                        (let* ((events (%log-events journal id))
                               (kept (remove-if (lambda (event) (< (event-seq event) seq))
                                                events))
                               (removed (- (length events) (length kept))))
                          (when (plusp removed)
                            ;; The log stays, with its LAST-SEQ, when nothing is kept.
                            (%log-set-events journal id kept))
                          removed))))

(defmethod journal-task-ids ((journal in-memory-journal))
  (let ((ids '()))
    (%with-journal-lock (journal)
                        (maphash (lambda (id log)
                                   (when (%task-log-head log)
                                     (push id ids)))
                                 (in-memory-journal-table journal)))
    (nreverse ids)))

(defun %stamp-event (event)
  (flet ((task-slot (reader)
           (and *task* (funcall reader *task*))))
    (unless (event-schema-version event)
      (setf (event-schema-version event)
            (or (task-slot #'durable-task-schema-version) *schema-version*)))
    (unless (event-code-version event)
      (setf (event-code-version event)
            (or (task-slot #'durable-task-code-version) *code-version*)))
    (unless (event-config-version event)
      (setf (event-config-version event)
            (or (task-slot #'durable-task-config-version) *config-version*)))
    (unless (event-run-id event)
      (let ((rid (task-slot #'durable-task-run-id)))
        (when rid
          (setf (event-run-id event) rid))))
    (unless (event-activation-id event)
      (let ((aid (task-slot #'durable-task-activation-id)))
        (when aid
          (setf (event-activation-id event) aid)))))
  event)

(defmethod append-event :around (journal event)
  (%stamp-event event)
  (let ((policy (journal-redaction-policy journal)))
    (when policy
      (redact-event policy event)))
  (call-next-method))

(defmethod append-event ((journal in-memory-journal) event)
  (let ((id (or (event-task-id event)
                (and *task* (durable-task-id *task*)))))
    (unless id
      (error 'task-error :message "event has no task-id"))
    (setf (event-task-id event) id)
    (%with-journal-lock (journal)
                        (%log-push journal id event))))

(defmethod import-events ((journal in-memory-journal) events)
  (dolist (event events journal)
    (let ((e (if (typep event 'task-event)
                 (copy-event event)
                 (decode-event event))))
      (%with-journal-lock (journal)
                          (%log-push journal (event-task-id e) e)))))

(defmethod journal-hash (journal task)
  (let ((s (with-output-to-string (o)
             (dolist (e (journal-events journal task))
               (prin1 (event-plist e) o)
               (terpri o)))))
    (%djb2 s)))

(defmethod replay-journal (journal task)
  (clrhash (durable-task-recorded-steps task))
  (clrhash (durable-task-effect-receipts task))
  (setf (durable-task-started-at task) nil)
  (unless (member (durable-task-status task) '(:completed :failed :canceled))
    (setf (durable-task-status task) :new
          (durable-task-result task) nil
          (durable-task-error task) nil))
  (dolist (event (journal-events journal task) task)
    (apply-event task event)))

(defun %snapshot-steps (task events)
  (let ((seen (make-hash-table :test #'equal))
        (steps '()))
    (dolist (event events)
      (when (typep event 'journal-snapshot)
        (dolist (plist (snapshot-steps event))
          (let ((ev (%event-from-stored plist :step-completed)))
            (setf (gethash (%step-key (step-name ev)
                                      (step-idempotency-key ev)
                                      (event-run-id ev)
                                      (event-activation-id ev))
                           seen)
                  ev))))
      (when (typep event 'step-completed)
        (setf (gethash (%step-key (step-name event)
                                  (step-idempotency-key event)
                                  (event-run-id event)
                                  (event-activation-id event))
                       seen)
              event)))
    (maphash (lambda (k ev)
               (declare (ignore k))
               (push (event-plist ev) steps))
             seen)
    (or steps
        (let ((acc '()))
          (maphash (lambda (k ev)
                     (declare (ignore k))
                     (push (event-plist ev) acc))
                   (durable-task-recorded-steps task))
          acc))))

(defun %snapshot-receipts (task events)
  (let ((seen (make-hash-table :test #'equal))
        (receipts '()))
    (dolist (event events)
      (when (typep event 'journal-snapshot)
        (dolist (plist (snapshot-receipts event))
          (let ((ev (%event-from-stored plist :effect-receipt)))
            (setf (gethash (%receipt-key (effect-receipt-idempotency-key ev)
                                         (event-run-id ev)
                                         (event-activation-id ev))
                           seen)
                  ev))))
      (when (typep event 'effect-receipt)
        (setf (gethash (%receipt-key (effect-receipt-idempotency-key event)
                                     (event-run-id event)
                                     (event-activation-id event))
                       seen)
              event)))
    (maphash (lambda (k ev)
               (declare (ignore k))
               (push (event-plist ev) receipts))
             seen)
    (or receipts
        (let ((acc '()))
          (maphash (lambda (k ev)
                     (declare (ignore k))
                     (push (event-plist ev) acc))
                   (durable-task-effect-receipts task))
          acc))))

(defmethod compact-journal ((journal in-memory-journal) task)
  (let ((id (%task-id task)))
    (%with-journal-lock (journal)
                        (let* ((all (%log-events journal id))
                               (filtered (%apply-retention all (journal-retention-policy journal)))
                               (snap (make-instance 'journal-snapshot
                                                    :task-id id
                                                    :status (durable-task-status task)
                                                    :result (durable-task-result task)
                                                    :steps (%snapshot-steps task filtered)
                                                    :receipts (%snapshot-receipts task filtered)
                                                    :started-at (durable-task-started-at task)
                                                    :event-count (length all))))
                          (redact-event (journal-redaction-policy journal) snap)
                          (setf (event-seq snap) (1+ (or (and (car (last filtered))
                                                              (event-seq (car (last filtered))))
                                                         0)))
                          (%log-set-events journal id (list snap))
                          snap))))

(setf *redaction-policy* (make-redaction-policy))
