(in-package #:task-protocol/queue)

;;; Wire format of one task message and of one stored result.
;;;
;;; Body: a keyword plist, printed as one readable s-expression in
;;; standard syntax, UTF-8 octets (encoding-protocol). Read back with
;;; sexp-protocol's safe reader: no evaluation, no interning, no labels,
;;; depth-limited (#22). Values are data: numbers, strings, characters,
;;; keywords, T, NIL, lists and vectors. Keys:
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

(defun %wire-value (value)
  "VALUE in the shapes the safe reader gives back: numbers, characters,
   character strings, keywords, T, NIL, conses and simple vectors. Anything
   else (another symbol, a hash table, a structure) signals
   TASK-SERIALIZATION-ERROR."
  (labels ((refuse (x why)
             (error 'stack-task:task-serialization-error :value x :message why))
           (walk (x)
             (typecase x
               (null nil)
               (cons (cons (walk (car x)) (walk (cdr x))))
               (string (coerce x '(simple-array character (*))))
               (vector (map 'simple-vector #'walk x))
               ((or rational float character) x)
               (symbol
                (if (or (keywordp x) (eq x t))
                    x
                    (refuse x "only keywords, T and NIL cross the wire")))
               (t (refuse x "not printable readably")))))
    (walk value)))

(defun %print-sexp (value)
  "VALUE (after CANONICALIZE-VALUE) as one readable string. A value the
   printer cannot write readably (a hash table), or a symbol other than a
   keyword, T or NIL, signals TASK-SERIALIZATION-ERROR (USE-VALUE from
   CANONICALIZE-VALUE does not apply here: the substitute is printed
   instead)."
  (let ((value (stack-task:canonicalize-value value)))
    (restart-case
        (progn
          (setf value (%wire-value value))
          (handler-case
              (with-standard-io-syntax
                  (let ((*read-eval* nil)
                        (*print-readably* nil)
                        (*print-pretty* nil))
                    (prin1-to-string value)))
            (print-not-readable (c)
              (error 'stack-task:task-serialization-error
                     :value (print-not-readable-object c)
                     :message "not printable readably"))))
      (use-value (replacement)
        :report "Print a serializable substitute"
        (%print-sexp replacement)))))

(defun %existing-keyword (name keywordp)
  "Unknown-symbol policy of the safe reader: a keyword this image already
   has. Anything else is refused: a message cannot add symbols."
  (or (and keywordp (find-symbol name :keyword))
      (error 'task-message-error
             :message (format nil "unknown symbol ~:[~;:~]~a" keywordp name))))

(defun %keyword-or-name (name keywordp)
  "Unknown-symbol policy for stored results: a keyword this image already
   has, else NAME as a string. Nothing is interned."
  (or (and keywordp (find-symbol name :keyword))
      name))

(defparameter *wire-max-depth* 100
  "Deepest nesting the queue reader accepts in a body or a stored result.")

(defun %read-sexp (string &key (unknown-symbol #'%existing-keyword))
  "The one datum in STRING (or UTF-8 octets), read with
   SEXP-PROTOCOL:SAFE-READ-SEXP: nothing is evaluated or interned."
  (sexp-protocol:safe-read-sexp string :unknown-symbol unknown-symbol
                                       :max-depth *wire-max-depth*))

(defun encode-task-body (plist)
  "Default body encoder: PLIST → UTF-8 octets of its readable s-expression."
  (stack-encoding:encode-to-octets (%print-sexp plist) :encoding :utf-8))

(defun %wire-time-p (x)
  (or (null x) (integerp x)))

(defun %proper-length (x)
  "Length of X when it is a proper list, else NIL (dotted or circular)."
  (and (listp x)
       (handler-case (list-length x)
         (type-error () nil))))

(defun %check-task-body (body)
  "BODY when it is a task body: a proper plist with a string :ID and :TASK,
   a proper list :ARGS, integer (or NIL) :ETA / :EXPIRES and a
   non-negative integer (or NIL) :RETRIES. Else TASK-MESSAGE-ERROR."
  (flet ((bad (why)
           (error 'task-message-error
                  :message (format nil "not a task body: ~a" why))))
    (let ((n (%proper-length body)))
      (unless (and n (evenp n))
        (bad "not a proper plist")))
    (unless (stringp (getf body :id)) (bad ":id is not a string"))
    (unless (stringp (getf body :task)) (bad ":task is not a string"))
    (let ((args (getf body :args)))
      (unless (%proper-length args)
        (bad ":args is not a proper list")))
    (unless (%wire-time-p (getf body :eta)) (bad ":eta is not an integer"))
    (unless (%wire-time-p (getf body :expires)) (bad ":expires is not an integer"))
    (unless (typep (getf body :retries) '(or null (integer 0)))
      (bad ":retries is not a non-negative integer"))
    body))

(defun decode-task-body (octets)
  "Default body decoder: OCTETS → the body plist (CHECK-TASK-BODY). Anything
   else signals TASK-MESSAGE-ERROR with the reader / decoder error as :CAUSE."
  (%check-task-body
   (handler-case
       (%read-sexp (stack-encoding:decode-octets octets :encoding :utf-8))
     (task-message-error (c) (error c))
     (error (c)
       (error 'task-message-error :message "body is not a readable s-expression"
                                  :cause c)))))
