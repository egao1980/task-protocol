(in-package #:task-protocol/tests)

;;; 0.7.0 (#28): start a task without a body; keep the consumed-step state in
;;; a STEP-SCOPE across calls, as ai-agent-protocol and blackboard-journal do.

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
