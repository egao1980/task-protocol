(in-package #:task-protocol/tests)

;;; #38: the in-memory journal under several appending threads, the cost of
;;; an append on a long history, DELETE-TASK-EVENTS-BEFORE.

(defun %journal-step (task-id key)
  (make-instance 'stack-task:step-completed
                 :task-id task-id :name "s" :idempotency-key key :result key))

(defun %append-steps (journal task-id n &optional (prefix "k"))
  (dotimes (i n)
    (stack-task:append-event journal
                             (%journal-step task-id (format nil "~a-~d" prefix i)))))

(defun %journal-seqs (journal task)
  (mapcar #'stack-task:event-seq (stack-task:journal-events journal task)))

(deftest concurrent-append-keeps-every-event
  (dotimes (round 3)
    (let* ((journal (stack-task:make-in-memory-journal))
           (errors (%run-threads 4 (lambda (i)
                                     (%append-steps journal "t-38" 300
                                                    (format nil "w~d" i)))))
           (events (stack-task:journal-events journal "t-38")))
      (ok (null errors))
      (ok (= 1200 (length events)) "no event is lost")
      (ok (= 1200 (length (remove-duplicates
                           (mapcar #'stack-task:step-idempotency-key events)
                           :test #'equal)))
          "each appended event is there once")
      (ok (equal (%iota 1200) (mapcar #'stack-task:event-seq events))
          "seqs are 1..1200, in journal order"))))

(defun %append-time (n)
  "Internal time units for N appends to one task of a fresh journal, best of 3."
  (loop repeat 3
        minimize (let ((journal (stack-task:make-in-memory-journal))
                       (start (get-internal-real-time)))
                   (%append-steps journal "t-38" n)
                   (- (get-internal-real-time) start))))

(deftest append-cost-does-not-grow-with-the-history
  ;; Ten times the events: about ten times the time. The list-copying append
  ;; of 0.9.1 took 60 to 100 times as long.
  (let* ((small (max (%append-time 3000)
                     (ceiling internal-time-units-per-second 1000)))
         (large (%append-time 30000)))
    (ok (< large (* 40 small))
        (format nil "30000 appends take ~d units, 3000 take ~d" large small))))

(deftest delete-task-events-before-drops-the-older-events
  (let ((journal (stack-task:make-in-memory-journal)))
    (%append-steps journal "t-38" 10)
    (%append-steps journal "other" 3)
    (ok (= 5 (stack-task:delete-task-events-before journal "t-38" 6))
        "→ the number of events removed")
    (ok (equal '(6 7 8 9 10) (%journal-seqs journal "t-38"))
        "events at and above SEQ stay, in order")
    (ok (equal '(1 2 3) (%journal-seqs journal "other"))
        "other tasks keep theirs")
    (ok (= 0 (stack-task:delete-task-events-before journal "t-38" 6))
        "idempotent")
    (ok (= 0 (stack-task:delete-task-events-before journal "unknown" 6))
        "an unknown task has nothing to remove")
    (%append-steps journal "t-38" 1 "later")
    (ok (equal '(6 7 8 9 10 11) (%journal-seqs journal "t-38"))
        "the next event is numbered after the last one")
    (ok (= 2 (stack-task:delete-task-events-before
              journal (stack-task:make-durable-task :id "t-38") 8))
        "TASK may be a durable task")
    (ok (equal '(8 9 10 11) (%journal-seqs journal "t-38")))))

(deftest delete-task-events-before-everything
  (let ((journal (stack-task:make-in-memory-journal)))
    (%append-steps journal "t-38" 4)
    (ok (= 4 (stack-task:delete-task-events-before journal "t-38" 100)))
    (ok (null (stack-task:journal-events journal "t-38")))
    (ok (null (stack-task:journal-task-ids journal))
        "a task without events is not listed")
    (%append-steps journal "t-38" 1 "later")
    (ok (equal '(5) (%journal-seqs journal "t-38"))
        "sequence numbers are not reused")
    (ok (equal '("t-38") (stack-task:journal-task-ids journal)))))

(deftest delete-task-events-before-wants-an-integer
  (let ((journal (stack-task:make-in-memory-journal)))
    (%append-steps journal "t-38" 2)
    (ok (signals (stack-task:delete-task-events-before journal "t-38" nil)
                 'type-error))
    (ok (equal '(1 2) (%journal-seqs journal "t-38")))))

(deftest delete-task-events-before-beside-appends
  ;; Three threads append while a fourth keeps dropping the older half:
  ;; every event is either still there or was counted as removed.
  (let* ((journal (stack-task:make-in-memory-journal))
         (removed 0)
         (errors (%run-threads
                  4 (lambda (i)
                      (if (< i 3)
                          (%append-steps journal "t-38" 300 (format nil "w~d" i))
                          (dotimes (k 200)
                            (let ((seqs (%journal-seqs journal "t-38")))
                              (when seqs
                                (incf removed
                                      (stack-task:delete-task-events-before
                                       journal "t-38"
                                       (nth (floor (length seqs) 2) seqs))))))))))
         (seqs (%journal-seqs journal "t-38")))
    (ok (null errors))
    (ok (= 900 (+ removed (length seqs))) "removed + kept = appended")
    (ok (equal seqs (%iota (length seqs) (- 901 (length seqs))))
        "what is left is the newest run of seqs, up to 900")))
