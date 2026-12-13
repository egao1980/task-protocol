(in-package #:task-protocol/tests)

;;; encode-payload / decode-payload without a serdes backend (task-protocol#15).

(defclass %opaque-payload ()
  ((slot :initarg :slot)))

(defun make-%opaque-payload (&key slot)
  "A CLOS instance: no readable printed form."
  (make-instance '%opaque-payload :slot slot))

(deftest payload-hash-table-roundtrip-without-serdes-backend
  (%without-serdes-backend
    (let ((h (make-hash-table :test #'equal)))
      (setf (gethash "a" h) 1
            (gethash "nested" h) (let ((n (make-hash-table :test #'equal)))
                                   (setf (gethash "b" n) #(1 2))
                                   n))
      (let* ((text (task-protocol:encode-payload h))
             (back (task-protocol:decode-payload text)))
        (ng (search "#<" text))
        (ok (hash-table-p back))
        (ok (%payload-equal h back))))))

(deftest payload-json-object-event-roundtrip-without-serdes-backend
  (%without-serdes-backend
    (let* ((ev (make-instance 'task-protocol:step-completed
                              :task-id "t" :name "n" :result (list :x 1)
                              :idempotency-key "k"))
           (data (task-protocol:encode-event ev :codec :json-object))
           (text (task-protocol:encode-payload data))
           (back (task-protocol:decode-event (task-protocol:decode-payload text))))
      (ok (typep back 'task-protocol:step-completed))
      (ok (equal "n" (task-protocol:step-name back))))))

(deftest json-object-event-keeps-plist-keys
  (%without-serdes-backend
    (let* ((ev (make-instance 'task-protocol:step-completed
                              :task-id "t" :name "n" :result (list :n 2 :ok t)
                              :idempotency-key "k"))
           (text (task-protocol:encode-payload
                  (task-protocol:encode-event ev :codec :json-object)))
           (back (task-protocol:decode-event (task-protocol:decode-payload text))))
      ;; JSON objects are unordered: ECL's hash tables do not keep
      ;; insertion order, so compare as plists (same keys, same values).
      (ok (%payload-equal (list :n 2 :ok t) (task-protocol:step-result back))))))

(deftest payload-unreadable-signals-serialization-error
  (%without-serdes-backend
    (let ((value (make-%opaque-payload :slot 1)))
      (ok (signals (task-protocol:encode-payload value)
                   'task-protocol:task-serialization-error))
      (ok (signals (task-protocol:payload-hash value)
                   'task-protocol:task-serialization-error)))))

(deftest payload-unreadable-use-value-encodes-replacement
  (%without-serdes-backend
    (let ((text (handler-bind ((task-protocol:task-serialization-error
                                 (lambda (c)
                                   (declare (ignore c))
                                   (use-value '(:replaced t)))))
                  (task-protocol:encode-payload
                   (list :x (make-%opaque-payload :slot 1))))))
      (ok (equal '(:replaced t) (task-protocol:decode-payload text))))))

(deftest payload-plain-values-roundtrip-without-serdes-backend
  (%without-serdes-backend
    (dolist (v (list nil t 42 "s" :k (list :a 1 :b "x") 1.5d0))
      (ok (equal v (task-protocol:decode-payload
                    (task-protocol:encode-payload v)))
          (format nil "~s" v)))))
