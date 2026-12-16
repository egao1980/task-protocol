(in-package #:task-protocol)

;;; A recursive lock for the in-memory job queue, from concurrency-protocol
;;; (portable: SBCL, CCL, ECL, ABCL). A subscriber callback runs while the
;;; queue lock is held and may call back into the queue (JOB-STATUS,
;;; UNSUBSCRIBE-JOB-EVENTS), so the lock must be recursive.

(defun %make-queue-lock (&optional (name "task-protocol job queue"))
  (stack-concurrency:make-recursive-lock :name name))

(defmacro %with-queue-lock ((lock) &body body)
  "Run BODY holding LOCK (from %MAKE-QUEUE-LOCK). Re-entrant."
  `(stack-concurrency:with-lock (,lock) ,@body))
