(in-package #:task-protocol/tests)

;;; 2026-12-17 review (cl-stack#892): task-protocol#20, #21, #23, #24, #25.

(defun %steps (journal task)
  (remove-if-not (lambda (e) (typep e 'task-protocol:step-completed))
                 (task-protocol:journal-events journal task)))

(defun %fetch-two (journal id ran)
  "Two steps named fetch with their own keys. → (values r1 r2 ran)."
  (let ((task (task-protocol:make-durable-task :id id))
        (r1 nil)
        (r2 nil))
    (task-protocol:with-durable-task (task journal)
      (setf r1 (task-protocol:with-durable-step ("fetch" :idempotency-key "url-1")
                 (push 1 ran)
                 "body-of-url-1")
            r2 (task-protocol:with-durable-step ("fetch" :idempotency-key "url-2")
                 (push 2 ran)
                 "body-of-url-2")))
    (values r1 r2 ran)))

(deftest same-name-new-key-runs-the-step
  ;; #20
  (let ((journal (task-protocol:make-in-memory-journal)))
    (multiple-value-bind (r1 r2 ran) (%fetch-two journal "t-20" '())
      (ok (equal "body-of-url-1" r1))
      (ok (equal "body-of-url-2" r2))
      (ok (equal '(2 1) ran) "both bodies ran")
      (ok (= 2 (length (%steps journal (task-protocol:make-durable-task :id "t-20"))))))
    (multiple-value-bind (r1 r2 ran)
        (%fetch-two (task-protocol:copy-in-memory-journal journal) "t-20" '())
      (ok (equal "body-of-url-1" r1) "replay")
      (ok (equal "body-of-url-2" r2) "replay")
      (ok (null ran) "replay runs nothing"))))

(deftest keyless-step-still-matches-by-name
  ;; #20: a step journaled without a key is found by name on replay.
  (let ((journal (task-protocol:make-in-memory-journal))
        (n 0))
    (dotimes (i 2)
      (let ((task (task-protocol:make-durable-task :id "t-20b")))
        (task-protocol:with-durable-task (task journal)
          (ok (eql 1 (task-protocol:with-durable-step ("once") (incf n)))))))
    (ok (= 1 n))))

(deftest step-result-with-dotted-pairs-is-journaled
  ;; #21
  (dolist (value (list (list (cons "a" 1))
                       (list :x (cons 1 2) :y "z")
                       (list "k" (list* 1 2 3))
                       (cons :title "plain")))
    (testing (format nil "~s" value)
      (let ((journal (task-protocol:make-in-memory-journal))
            (n 0))
        (dotimes (i 2)
          (let ((task (task-protocol:make-durable-task :id "t-21")))
            (task-protocol:with-durable-task (task journal)
              (ok (equal value (task-protocol:with-durable-step ("s")
                                 (incf n)
                                 value))))))
        (ok (= 1 n) "journaled once, replayed once")
        (ok (equal value (task-protocol:step-result
                          (first (%steps journal (task-protocol:make-durable-task
                                                  :id "t-21"))))))))))

(deftest redaction-walks-dotted-pairs
  ;; #21: a plist whose tail is dotted is still walked.
  (let* ((policy (task-protocol:make-redaction-policy))
         (event (make-instance 'task-protocol:step-completed
                               :task-id "t" :name "n"
                               :result (list (cons "a" 1) :password "p"))))
    (task-protocol:redact-event policy event)
    (ok (equal (cons "a" 1) (first (task-protocol:step-result event))))))

;;; #33: the journal keeps no secrets, by key or inside a text.

(defun %journaled (value &rest journal-options)
  "VALUE as a journal stores it, the result of a step."
  (let ((event (make-instance 'task-protocol:step-completed
                              :task-id "t" :name "n" :result value)))
    (task-protocol:append-event (apply #'task-protocol:make-in-memory-journal journal-options)
                                event)
    (task-protocol:step-result event)))

(deftest journal-redacts-every-spelling-of-a-key
  (dolist (key '("apiKey" "apikey" "API_KEY" "token" "accessToken" "access_token" "cookie"
                 "Set-Cookie" "passwd" "credential" "client_secret" "passphrase" "private_key"))
    (testing key
      (let ((table (make-hash-table :test 'equal)))
        (setf (gethash key table) "p1")
        (dolist (value (list (list key "p1")
                             (list (intern (string-upcase key) :keyword) "p1")
                             (list (cons key "p1"))
                             (list :outer (list (cons "a" 1) (cons key "p1")))
                             (vector (list :n 1 key "p1"))
                             (gethash key (%journaled table))))
          (ok (not (search "p1" (prin1-to-string (%journaled value)))) (prin1-to-string value))))))
  (testing "counts and other keys stay"
    (let ((value '(:input-tokens 12 "max_tokens" 5 :monkey "m" :name "token")))
      (ok (equal value (%journaled value)))))
  (testing "a table with keys that are no strings"
    (let ((table (make-hash-table)))
      (setf (gethash 7 table) "seven")
      (ok (equal "seven" (gethash 7 (%journaled table)))))))

(deftest journal-redacts-tokens-with-text
  (dolist (value '((:refresh-tokens ("p1" "p2") :n 1)
                   (("refresh_tokens" . "p1") ("n" . 1))
                   (:args ("x" "--password p1"))))
    (ok (not (search "p1" (prin1-to-string (%journaled value)))) (prin1-to-string value))))

(deftest journal-redacts-secrets-in-texts
  (ok (equal "password=[REDACTED]" (%journaled "password=p1")))
  (ok (equal '(:log ("ok" "{\"apiKey\": \"[REDACTED]\", \"n\": 1}"))
             (%journaled '(:log ("ok" "{\"apiKey\": \"p1\", \"n\": 1}")))))
  (ok (equal "3 tokens used" (%journaled "3 tokens used")))
  (testing "in every event that carries a text"
    (loop for (class key reader) in '((task-protocol:task-failed :reason task-protocol:event-reason)
                                      (task-protocol:task-completed :result task-protocol:event-result)
                                      (task-protocol:wait-input :prompt task-protocol:wait-prompt)
                                      (task-protocol:child-spawned :input task-protocol:event-child-input)
                                      (task-protocol:job-progress :message
                                                                  task-protocol:job-progress-message)
                                      (task-protocol:job-transition :reason
                                                                    task-protocol:job-transition-reason))
          for event = (make-instance class :task-id "t" key "token: p1")
          do (task-protocol:append-event (task-protocol:make-in-memory-journal) event)
             (ok (equal "token: [REDACTED]" (funcall reader event)) (string class))))
  (testing "what is no text stays"
    (let ((event (make-instance 'task-protocol:job-transition :task-id "t" :reason :submitted)))
      (task-protocol:append-event (task-protocol:make-in-memory-journal) event)
      (ok (eq :submitted (task-protocol:job-transition-reason event))))))

(deftest redaction-policy-options
  (flet ((stored (value &rest options)
           (%journaled value :redaction-policy
                       (apply #'task-protocol:make-redaction-policy options))))
    (ok (equal '(:pin (:secret-ref "pin") :token "t1") (stored '(:pin 1 :token "t1") :keys '(:pin)))
        "own keys instead of the default ones")
    (ok (equal '(:token "t1" :log "token=t1") (stored '(:token "t1" :log "token=t1") :keys '()))
        "no keys: nothing is redacted")
    (ok (equal '(:token (:secret-ref "token") :log "token=t1")
               (stored '(:token "t1" :log "token=t1") :texts nil))
        "texts left alone")))

(defun %fire-counts (journal times)
  (mapcar (lambda (now) (length (task-protocol:fire-due-timers journal now)))
          times))

(deftest later-set-earlier-due-timer-fires-once
  ;; #23
  (let* ((journal (task-protocol:make-in-memory-journal))
         (task (task-protocol:make-durable-task :id "t-23" :journal journal)))
    (task-protocol:with-durable-task (task journal)
      (task-protocol:schedule-wake task 1100)
      (task-protocol:schedule-wake task 1010))
    (ok (equal '(1 0 0 1 0) (%fire-counts journal '(1020 1030 1040 1200 1300))))
    (ok (equal '(1010 1100)
               (mapcar #'task-protocol:timer-due-time
                       (remove-if-not (lambda (e) (typep e 'task-protocol:timer-fired))
                                      (task-protocol:journal-events journal task)))))))

(deftest timer-fired-without-due-time-replays
  ;; #23: a journal written before 0.6.0 has no due time on TIMER-FIRED.
  (let* ((journal (task-protocol:make-in-memory-journal))
         (task (task-protocol:make-durable-task :id "t-23b" :journal journal)))
    (task-protocol:import-events
     journal
     (list (make-instance 'task-protocol:timer-set :task-id "t-23b" :time 1100)
           (make-instance 'task-protocol:timer-set :task-id "t-23b" :time 1010)
           (make-instance 'task-protocol:timer-fired :task-id "t-23b" :time 1020)))
    (ok (null (task-protocol:timer-due-time
               (task-protocol:event-from-plist
                (list :type :timer-fired :task-id "t-23b" :time 1020)))))
    (ok (equal '(0 1) (%fire-counts journal '(1040 1200)))
        "the old fire is matched to the earliest due timer")
    (ok task)))

(deftest retry-policy-timeout-is-a-duration
  ;; #24
  (let* ((journal (task-protocol:make-in-memory-journal))
         (task (task-protocol:make-durable-task
                :id "t-24"
                :retry-policy (task-protocol:make-retry-policy :max-attempts 3
                                                               :timeout 30))))
    (task-protocol:with-durable-task (task journal)
      (ok (eql 1 (task-protocol:with-durable-step ("s") 1)) "a step runs"))
    (let ((start (task-protocol:durable-task-started-at task)))
      (ok (integerp start))
      (ok (null (task-protocol:check-task-timeout task (+ start 30))))
      (ok (signals (task-protocol:check-task-timeout task (+ start 31))
                   'task-protocol:task-timeout))
      (let ((again (task-protocol:make-durable-task :id "t-24")))
        (task-protocol:with-durable-task (again journal)
          (ok (eql start (task-protocol:durable-task-started-at again))
              "the start time comes back from the journal"))))))

(deftest snapshot-keeps-steps-and-start
  ;; #20 / #24: a compacted journal, also through :json-object, replays the
  ;; keyed steps and the start time.
  (let* ((journal (task-protocol:make-in-memory-journal))
         (task (task-protocol:make-durable-task :id "t-snap"))
         (ran 0))
    (task-protocol:with-durable-task (task journal)
      (task-protocol:with-durable-step ("a" :idempotency-key "1") (incf ran) 1)
      (task-protocol:with-durable-step ("a" :idempotency-key "2") (incf ran) 2)
      (task-protocol:with-durable-step ("b") (incf ran) 3))
    (let* ((snap (task-protocol:compact-journal journal task))
           (json (task-protocol:decode-event
                  (task-protocol:encode-event snap :codec :json-object)
                  :codec :json-object)))
      (dolist (event (list snap json))
        (let ((j (task-protocol:make-in-memory-journal))
              (again (task-protocol:make-durable-task :id "t-snap")))
          (task-protocol:import-events j (list event))
          (task-protocol:with-durable-task (again j)
            (ok (equal '(1 2 3)
                       (list (task-protocol:with-durable-step ("a" :idempotency-key "1")
                               (incf ran) :ran)
                             (task-protocol:with-durable-step ("a" :idempotency-key "2")
                               (incf ran) :ran)
                             (task-protocol:with-durable-step ("b") (incf ran) :ran))))
            (ok (eql (task-protocol:durable-task-started-at task)
                     (task-protocol:durable-task-started-at again)))))))
    (ok (= 3 ran))))

(defun %failing-step (policy)
  "Run a step that always fails, retrying it from a handler. → (values n c)."
  (let ((journal (task-protocol:make-in-memory-journal))
        (task (task-protocol:make-durable-task :id "t-24b" :retry-policy policy))
        (n 0))
    (handler-case
        (handler-bind ((simple-error
                         (lambda (c)
                           (declare (ignore c))
                           (let ((r (find-restart 'task-protocol:retry-step)))
                             (when r (invoke-restart r))))))
          (task-protocol:with-durable-task (task journal)
            (task-protocol:with-durable-step ("f")
              (incf n)
              (error "fails"))))
      (task-protocol:task-error (c) (values n c)))))

(deftest retry-policy-max-attempts-is-exact
  ;; #24
  (ok (eql 1 (%failing-step (task-protocol:make-retry-policy :max-attempts 1))))
  (ok (eql 2 (%failing-step (task-protocol:make-retry-policy :max-attempts 2))))
  (multiple-value-bind (n c) (%failing-step (task-protocol:make-retry-policy :max-attempts 3))
    (ok (eql 3 n))
    (ok (typep c 'task-protocol:task-error))))

(deftest retry-policy-backoff-waits
  ;; #24. The bound is below the backoff: Windows measures in ticks of 16 ms.
  (let ((start (get-internal-real-time)))
    (ok (eql 2 (%failing-step (task-protocol:make-retry-policy :max-attempts 2
                                                               :backoff-seconds 1/5))))
    (ok (>= (/ (- (get-internal-real-time) start) internal-time-units-per-second)
            3/20)
        "one backoff before the second attempt")))

(defun %json-step (result)
  (let ((h (make-hash-table :test #'equal)))
    (setf (gethash "type" h) "step-completed"
          (gethash "task-id" h) "t-25"
          (gethash "name" h) "n"
          (gethash "result" h) result)
    h))

(deftest json-object-keeps-payload-keys
  ;; #25
  (let ((result (make-hash-table :test #'equal)))
    (setf (gethash "userName" result) 1
          (gethash "username" result) 2
          (gethash "zzLaneProbe25" result) 3)
    (let ((decoded (task-protocol:step-result
                    (task-protocol:decode-event (%json-step result)
                                                :codec :json-object))))
      (ok (hash-table-p decoded))
      (ok (equalp result decoded) "keys keep their case")
      (ok (null (find-symbol "ZZLANEPROBE25" :keyword)) "nothing interned"))
    (let* ((event (make-instance 'task-protocol:step-completed
                                 :task-id "t-25" :name "n" :result result))
           (copy (task-protocol:decode-event
                  (task-protocol:encode-event event :codec :json-object)
                  :codec :json-object)))
      (ok (equalp result (task-protocol:step-result copy)) "round trip")
      (ok (equal "n" (task-protocol:step-name copy))))))

(deftest json-object-unknown-names-intern-nothing
  ;; #25: an unknown event type or codec name is not interned.
  (let ((h (%json-step 1)))
    (setf (gethash "type" h) "zz-lane-type-25")
    (ok (signals (task-protocol:decode-event h :codec :json-object)
                 'task-protocol:task-error))
    (ok (null (find-symbol "ZZ-LANE-TYPE-25" :keyword))))
  (let ((h (%json-step 1)))
    (setf (gethash "codec" h) "zz-lane-codec-25")
    (ok (signals (task-protocol:decode-event h) 'task-protocol:task-unknown-codec))
    (ok (null (find-symbol "ZZ-LANE-CODEC-25" :keyword)))))

(defun %journal-with-steps (id names)
  (let ((journal (task-protocol:make-in-memory-journal))
        (task (task-protocol:make-durable-task :id id)))
    (task-protocol:with-durable-task (task journal)
      (dolist (name names)
        (task-protocol:with-durable-step (name) name)))
    journal))

(defun %resumed-task (id journal)
  "Task ID replayed from JOURNAL and started, outside WITH-DURABLE-TASK."
  (let ((task (task-protocol:make-durable-task :id id :journal journal)))
    (task-protocol:replay-journal journal task)
    (task-protocol:ensure-task-running task journal)))

(deftest ensure-task-running-starts-once
  (let* ((journal (task-protocol:make-in-memory-journal))
         (task (task-protocol:make-durable-task :id "t-28a" :journal journal)))
    (ok (eq :new (task-protocol:durable-task-status task)))
    (ok (eq task (task-protocol:ensure-task-running task journal)))
    (ok (eq :running (task-protocol:durable-task-status task)))
    (task-protocol:ensure-task-running task journal)
    (ok (= 1 (count-if (lambda (e) (typep e 'task-protocol:task-started))
                       (task-protocol:journal-events journal task)))
        "one TASK-STARTED")))

(deftest kept-step-scope-spans-calls
  (let* ((journal (%journal-with-steps "t-28b" '("a" "b")))
         (task (%resumed-task "t-28b" journal))
         (scope (task-protocol:make-step-scope))
         (ran '()))
    (let ((task-protocol:*task* task)
          (task-protocol:*journal* journal))
      (task-protocol:with-step-scope (scope)
        (ok (equal "a" (task-protocol:with-durable-step ("a") (push :a ran)))))
      (task-protocol:with-step-scope (scope)
        (ok (equal "b" (task-protocol:with-durable-step ("b") (push :b ran)))))
      (task-protocol:with-step-scope (scope)
        (ok (eq :new (task-protocol:with-durable-step ("c") (push :c ran) :new))
            "no divergence: a and b were consumed in this scope")))
    (ok (equal '(:c) ran) "only the new step ran")))

(deftest fresh-step-scope-sees-orphans
  (let* ((journal (%journal-with-steps "t-28c" '("a" "b")))
         (task (%resumed-task "t-28c" journal)))
    (let ((task-protocol:*task* task)
          (task-protocol:*journal* journal))
      (task-protocol:with-step-scope ((task-protocol:make-step-scope))
        (task-protocol:with-durable-step ("a") :x))
      (ok (signals (task-protocol:with-step-scope ((task-protocol:make-step-scope))
                     (task-protocol:with-durable-step ("c") :new))
                   'task-protocol:task-replay-divergence)))))

(deftest consume-recorded-step-for-own-matching
  (let* ((journal (%journal-with-steps "t-28d" '("a" "b")))
         (task (%resumed-task "t-28d" journal))
         (scope (task-protocol:make-step-scope))
         (a (find "a" (%steps journal task)
                  :key #'task-protocol:step-name :test #'equal)))
    (let ((task-protocol:*task* task)
          (task-protocol:*journal* journal))
      (task-protocol:with-step-scope (scope)
        (ok (eq a (task-protocol:consume-recorded-step a))))
      (task-protocol:with-step-scope (scope)
        (task-protocol:with-durable-step ("b") :b)
        (ok (eq :new (task-protocol:with-durable-step ("c") :new)))))
    (testing "outside a step scope"
      (ok (signals (task-protocol:consume-recorded-step a)
                   'task-protocol:task-error)))))
