(in-package #:task-protocol/tests)

;;; #40: redaction hides the value of a sensitive key and loses nothing else.

(deftest-parametrize redaction-keeps
    ((value) :ids ("names" "two-after" "last" "last-of-two" "only" "symbols" "keywords" "in-plist"
                   "bullets" "nested" "vector" "long" "value-position" "marker" "empty")
     ('("plan" "secrets/k" "best"))
     ('("a" "secret" "b" "c" "d"))
     ('("plan" "best" "secret"))
     ('("plan" "secret"))
     ('("token"))
     ('(plan secret best))
     ('(:plan :secret :best))
     ('(:workspace nil :key :names :value ("plan" "secrets/k" "best")))
     ('("- the secret plan" "- best" "- a" "- token" "- b"))
     ('(("plan" "secrets/k" "best") (("plan" "token" "best"))))
     (#("plan" "secrets/k" "best" "token"))
     ('("s1" "s2" "s3" "password" "s5" "s6" "cookie" "s8" "s9"))
     ('(:kind :secret "name" "bob"))
     ('(:a 1 :password (:secret-ref "password")))
     ('()))
  (ok (equalp value (%journaled value))))

(deftest-parametrize redaction-hides-in-place
    ((value expected)
     :ids ("plist" "string-plist" "two-strings" "symbol-plist" "entry" "symbol-entry" "dotted-entry"
           "dotted-symbol-entry" "alist" "operator" "operator-symbols" "operator-plist" "odd-keyword"
           "after-pair" "dotted-end" "nested" "in-vector" "flag" "flag-in-the-middle" "flag-after-flag" "flag-among-names" "keyword-after-a-string" "all-keywords"
           "key-with-a-secret")
     ('(:user "bob" :password "p1" :n 1)
      '(:user "bob" :password (:secret-ref "password") :n 1))
     ('("user" "bob" "password" "p1")
      '("user" "bob" "password" (:secret-ref "password")))
     ;; names or a key with its value: nothing tells, so it is hidden
     ('("secrets/k" "p1") '("secrets/k" (:secret-ref "secrets/k")))
     ('(password "p1" name "bob") '(password (:secret-ref "password") name "bob"))
     ('(("password" "p1") ("n" 1)) '(("password" (:secret-ref "password")) ("n" 1)))
     ('((password "p1") (n 1)) '((password (:secret-ref "password")) (n 1)))
     ('(("password" . "p1")) '(("password" . (:secret-ref "password"))))
     ('((password . "p1")) '((password . (:secret-ref "password"))))
     ('((:user . "bob") (:password . "p1") ("token" . 7))
      '((:user . "bob") (:password . (:secret-ref "password")) ("token" . (:secret-ref "token"))))
     ('(:write "secrets/k" "p1") '(:write "secrets/k" (:secret-ref "secrets/k")))
     ('(login password "p1") '(login password (:secret-ref "password")))
     ('(call :password "p1" "x") '(call :password (:secret-ref "password") "x"))
     ('(:password "p1" 3) '(:password (:secret-ref "password") 3))
     ('(("a" . 1) :password "p1") '(("a" . 1) :password (:secret-ref "password")))
     ('(:a 1 :password . "p1") '(:a 1 :password . (:secret-ref "password")))
     ('(:a ("x" ((:b (:token "p1" :c 2))))) '(:a ("x" ((:b (:token (:secret-ref "token") :c 2))))))
     (#(1 (:token "p1") ("k" . 2)) #(1 (:token (:secret-ref "token")) ("k" . 2)))
     ('("login" "--password" "p1") '("login" "--password" (:secret-ref "--password")))
     ('("curl" "--password" "p1" "url") '("curl" "--password" (:secret-ref "--password") "url"))
     ('(3 "--password" "--token" "t1")
      '(3 "--password" (:secret-ref "--password") (:secret-ref "--token")))
     ('("login" "--password" "p1" "secret" "best")
      '("login" "--password" (:secret-ref "--password") "secret" "best"))
     ('(:a "x" :password "p1" "y") '(:a "x" :password (:secret-ref "password") "y"))
     ('(:plan :x :secret :best) '(:plan :x :secret (:secret-ref "secret")))
     ('("password=p1" "bob")
      '("password=[REDACTED]" (:secret-ref "password=[REDACTED]"))))
  (ok (equalp expected (%journaled value)))
  (ok (equalp expected (%journaled (%journaled value))) "a second redaction changes nothing"))

(deftest redaction-in-a-table
  (let ((table (make-hash-table :test 'equal)))
    (setf (gethash "secrets/k" table) "p1"
          (gethash "names" table) '("plan" "secrets/k" "best")
          (gethash :token table) '("p1" "p2"))
    (let ((stored (%journaled table)))
      (ok (= 3 (hash-table-count stored)))
      (ok (eq 'equal (hash-table-test stored)))
      (ok (equal '(:secret-ref "secrets/k") (gethash "secrets/k" stored)))
      (ok (equal '("plan" "secrets/k" "best") (gethash "names" stored)))
      (ok (equal '(:secret-ref "token") (gethash :token stored))))))

(deftest redaction-of-a-long-list
  ;; the walk over a list does not recurse
  (let ((names (loop repeat 100001 collect "secret")))
    (ok (equal names (%journaled names)))))

(deftest compaction-keeps-names
  (let ((journal (task-protocol:make-in-memory-journal))
        (task (task-protocol:make-durable-task :id "t")))
    (task-protocol:append-event
     journal (make-instance 'task-protocol:step-completed
                            :task-id "t" :name "n" :result '("plan" "secrets/k" "best")))
    (task-protocol:compact-journal journal task)
    (let ((stored (prin1-to-string (mapcar #'task-protocol:event-plist
                                           (task-protocol:journal-events journal task)))))
      (ok (search "(\"plan\" \"secrets/k\" \"best\")" stored)))))
