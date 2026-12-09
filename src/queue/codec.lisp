(in-package #:task-protocol/queue)

;;; Wire format of one task message and of one stored result.
;;;
;;; Body: a keyword plist, printed as one readable s-expression in
;;; standard syntax, UTF-8 octets (encoding-protocol). Read back with
;;; *READ-EVAL* NIL. Keys:
;;;   :protocol 1  :id "uuid"  :task "NAME"  :args (...)  :retries 0
;;;   :eta <universal time or NIL>  :expires <universal time or NIL>
;;;   :parent-id  :root-id
;;; The app's BODY-ENCODER / BODY-DECODER replace this pair (e.g. a
;;; serdes-protocol JSON codec for a Celery-shaped wire).

(defconstant +task-protocol-version+ 1)

(defvar *task-id-random-state* (make-random-state t)
  "Random state for MAKE-TASK-ID.")

(defun make-task-id ()
  "A fresh random (version 4) UUID string, lower case."
  (let ((n (random (ash 1 128) *task-id-random-state*)))
    (setf (ldb (byte 4 76) n) 4
          (ldb (byte 2 62) n) 2)
    (format nil "~(~8,'0x-~4,'0x-~4,'0x-~4,'0x-~12,'0x~)"
            (ldb (byte 32 96) n) (ldb (byte 16 80) n) (ldb (byte 16 64) n)
            (ldb (byte 16 48) n) (ldb (byte 48 0) n))))

(defun %print-sexp (value)
  "VALUE (after CANONICALIZE-VALUE) as one readable string. A value the
   printer cannot write readably (a hash table) signals
   TASK-SERIALIZATION-ERROR (USE-VALUE from CANONICALIZE-VALUE does not
   apply here: the substitute is printed instead)."
  (let ((value (stack-task:canonicalize-value value)))
    (restart-case
        (handler-case
            (with-standard-io-syntax
              (let ((*read-eval* nil)
                    (*print-readably* t)
                    (*print-pretty* nil))
                (prin1-to-string value)))
          (print-not-readable (c)
            (error 'stack-task:task-serialization-error
                   :value (print-not-readable-object c)
                   :message "not printable readably")))
      (use-value (replacement)
        :report "Print a serializable substitute"
        (%print-sexp replacement)))))

(defun %read-sexp (string)
  "The one form in STRING, read in standard syntax with *READ-EVAL* NIL."
  (with-standard-io-syntax
    (let ((*read-eval* nil))
      (read-from-string string))))

(defun encode-task-body (plist)
  "Default body encoder: PLIST → UTF-8 octets of its readable s-expression."
  (stack-encoding:encode-to-octets (%print-sexp plist) :encoding :utf-8))

(defun decode-task-body (octets)
  "Default body decoder: OCTETS → the body plist. Anything else signals
   TASK-MESSAGE-ERROR with the reader / decoder error as :CAUSE."
  (let ((body (handler-case
                  (%read-sexp (stack-encoding:decode-octets octets :encoding :utf-8))
                (error (c)
                  (error 'task-message-error :message "body is not a readable s-expression"
                                             :cause c)))))
    (unless (and (listp body)
                 (evenp (length body))
                 (stringp (getf body :id))
                 (stringp (getf body :task))
                 (listp (getf body :args)))
      (error 'task-message-error :message (format nil "not a task body: ~s" body)))
    body))
