# task-protocol

Lispy **CLOS** durable-task journal for [cl-stack](https://github.com/egao1980/cl-stack) (Temporal-shaped, not a workflow DSL). System name `task-protocol`, nickname `stack-task`.

| System | Role | Repo |
|--------|------|------|
| `task-protocol` (`stack-task`) | Protocol + in-memory journal | this repo |
| `task-backend-sql` | SQL journal + worker leases | [`egao1980/task-backend-sql`](https://github.com/egao1980/task-backend-sql) |

Core `:depends-on ("datetime-protocol" "serdes-protocol")`. Events serialize as a **versioned envelope** (`:schema-version` + `:codec`). The default codec is **`:sexp-plist`**. Consumers **register decoders** (`register-event-codec`); `decode-event` never guesses a vector as a plist. Built-in `:json-object` maps hash-table → object, vector → array (json-protocol Lisp shape). `encode-payload` uses `serdes-protocol:encode` when `*serdes-format*` has a backend, else readable S-expression text (hash tables tagged; `decode-payload` restores them). A value with no readable text signals `task-serialization-error` (`use-value`, re-checked). `compute-next-fire` takes a datetime-protocol schedule (dates fire at UTC midnight) as well as a cron plist or a function.

```lisp
(asdf:load-system "task-protocol")

(let ((journal (stack-task:make-in-memory-journal))
      (task (stack-task:make-durable-task :id "demo")))
  (stack-task:with-durable-task (task journal)
    (stack-task:with-durable-step ("fetch" :idempotency-key "url-1"
                                  :run-id (stack-task:make-run-id "run-1")
                                  :activation-id (stack-task:make-activation-id "act-1"))
      '(:ok t))
    (stack-task:schedule-wake task (+ (get-universal-time) 60))
    (stack-task:complete-task task :done)))
```

| Role | API |
|------|-----|
| Task | `durable-task` — `id`, parent, `status` (`:new :running :waiting :completed :failed :canceled`), `retry-policy` |
| Journal | `append-event` / `replay-journal` / `journal-events` / `journal-hash` |
| Steps | `with-durable-step` — live exec + journal; resume returns the recorded result. A step is found by name + idempotency key; a keyed step never falls back to the name alone (0.6.0). Optional `:run-id` / `:activation-id` scope the recorded-step key |
| Identity | `run-id` / `activation-id` CLOS objects — `make-run-id` / `make-activation-id`; also slots on `durable-task` and journaled events |
| Effects | `effect-receipt` — `record-effect-receipt` journals side effects separately from the step return value |
| Versions | `schema-version` / `code-version` / `config-version` stamps on events (`*schema-version*` default `"0.2.1"`); mismatch on replay signals `task-replay-divergence` (`continue` to accept) |
| Codec | `encode-event` / `decode-event` / `register-event-codec` — `:sexp-plist` (default) and `:json-object`; arrays stay arrays (`#("a" "b")` is not a plist) |
| Timers | `schedule-wake` / `schedule-recurring` / `fire-due-timers`; `timer-fired` carries `timer-due-time`, the timer it fires (0.6.0) |
| Trees | `spawn-child-task` / `join-children` (`:all` `:any` `:quorum`) |
| Governance | `compact-journal`, `retention-policy`, `redact-event` / `make-redaction-policy` (A7 reuses the policy) |
| Runtime | `runtime-transition` / `journal-runtime-transition` — execution-plane phases; does not mutate durable-task status. Secret refs only. |

In-memory backend: `in-memory-journal`, hash table of task-id → event list, under its own lock: several threads may append, read and delete (0.10.0).

Conditions: `task-error`, `task-replay-divergence` (`journal-hash` slot), `task-serialization-error`, `task-timeout`, `task-unknown-codec`. Restarts: `retry-step`, `skip-step`, `abort-task`, plus `use-value` on serialization and unknown codecs.

`ai-agent-protocol` `:durability` is a later consumer — not implemented here.

## 0.3.0 (contract): job queue, resource classes, progress

A queue on the task model for a web service that runs a few expensive
batch jobs (each needing a multi-GB heap, say) behind a live progress
page. Issues [#5](https://github.com/egao1980/task-protocol/issues/5)
(queue API), [#6](https://github.com/egao1980/task-protocol/issues/6)
(resource classes and admission), [#7](https://github.com/egao1980/task-protocol/issues/7)
(progress events and subscription).

This section is a contract: the protocol is written down and tested, the
in-memory backend implements it (`src/queue-memory.lisp`). The generic-function docstrings in `src/jobs.lisp` are
the spec; the SQL backend (`task-backend-sql` 0.2) implements the same
generic functions later.

```lisp
(let ((q (stack-task:make-in-memory-job-queue
          :resource-classes '((:heap-4g 3)))))
  ;; web handler
  (let ((id (stack-task:submit-job q :render :payload '(:input "a.dat")
                                   :priority 1 :resource-class :heap-4g)))
    ;; live page: replay from the client's last seen seq, then live
    (stack-task:subscribe-job-events q id #'send-to-page :after-seq 0)
    ;; worker loop
    (let ((job (stack-task:claim-job q "worker-1")))
      (when job
        (stack-task:report-job-progress q (stack-task:job-id job) "worker-1"
                                        :phase "load" :fraction 1/4)
        (if (stack-task:cancel-requested-p q (stack-task:job-id job))
            (stack-task:acknowledge-cancel q (stack-task:job-id job) "worker-1")
            (stack-task:complete-job q (stack-task:job-id job) "worker-1"
                                     :result '(:ok t)))))))
```

| Role | API |
|------|-----|
| Job | `job` snapshot: `job-id` `job-kind` `job-payload` `job-priority` `job-resource-class` `job-state` (`:queued :running :completed :failed :canceled`) `job-submitted-at` `job-started-at` `job-finished-at` `job-updated-at` `job-result` `job-failure` `job-worker-id` `job-lease-until` `job-attempts` `job-cancel-requested` |
| Client | `submit-job` → id · `job-status` · `list-jobs` (`:state` `:kind` `:resource-class`) · `cancel-job` (`:reason` `:force`) · `cancel-requested-p` |
| Worker | `claim-job` (`:kinds` `:lease-seconds`) · `heartbeat-job` · `complete-job` · `fail-job` · `acknowledge-cancel` · `expire-job-leases` |
| Retention (0.4.0) | `remove-job` (terminal jobs; `job-state-error` `:remove` otherwise) · `purge-jobs` (`:before` `:state` `:kind`) → count · journal: `delete-task-events` |
| Admission | `define-resource-class` (name, limit ≥ 0) · `find-resource-class` · `list-resource-classes` · `resource-class-usage` |
| Progress | `report-job-progress` (`:phase` `:fraction` 0–1 `:message`) · `append-job-event` · `job-events` (`:after-seq`) · `subscribe-job-events` (`:after-seq`) · `unsubscribe-job-events` |
| Events | `job-transition` (from, to, worker, reason) and `job-progress`, journaled under the job id, round-trip through `event-plist` / `encode-event` like every other event; `*schema-version*` is `"0.3.0"` |
| State machine | `job-transition-allowed-p`, `job-terminal-state-p` (one table, `+job-transitions+`) |

Semantics in short (full text in `src/jobs.lisp`):

- **Order.** `claim-job` takes the highest priority (larger first, default
  0), FIFO within a priority. A job whose resource class is full is
  skipped and blocks nothing behind it. A job re-queued by lease expiry
  keeps its place.
- **Admission.** A claim is admitted only while the class has fewer
  running jobs than its limit, atomically across threads. The slot is
  released when the job leaves `:running`: complete, fail, acknowledged
  or forced cancel, lease expiry. Lowering a limit preempts nothing.
- **Cancel.** A queued job is canceled at once. A running job gets the
  cooperative flag (`cancel-requested-p`) and stays running until the
  worker calls `acknowledge-cancel`; `:force t` cancels it at once (a
  backend that killed the process).
- **Leases.** Same vocabulary as `task-backend-sql`: `worker-id`,
  `lease-seconds` (default 30), `heartbeat-job`; expired when
  `lease-until < now`. `claim-job` expires leases first. Every operation
  takes `:now` (universal time) for deterministic tests.
- **Journal.** Every state change appends one `job-transition`; progress
  appends `job-progress`; seqs are the journal's (1, 2, …).
- **Subscription.** Replay of seq > `after-seq`, then live, in seq order,
  each event once, no gaps, also under concurrent appends. A reconnecting
  client passes the last seq it saw (SSE `Last-Event-ID`).
- **Retention (0.4.0).** A job stays until `remove-job` or a `purge-jobs`
  sweep removes it: terminal jobs only, with payload, result, failure and
  events; its subscriptions end. Live jobs and class usage are untouched;
  ids are never reused.
  ([#9](https://github.com/egao1980/task-protocol/issues/9))
- **Conditions.** `job-error` (a `task-error`) → `job-not-found`
  (`use-value`), `job-state-error` (`continue`) → `job-lease-lost`,
  `unknown-resource-class` (`use-value`, re-checked), `job-progress-error`
  (`use-value`, re-checked). Payloads and results go through
  `canonicalize-value` (`task-serialization-error`, `use-value`). A
  failing subscriber callback signals in the appender inside a `continue`
  restart that skips that delivery.

Core depends on `datetime-protocol`, `serdes-protocol` and `concurrency-protocol`. The in-memory queue
locks with a `concurrency-protocol` recursive lock (`src/lock.lisp`; SBCL, CCL,
ECL, ABCL); the tests start their threads with it too.

| File | Status |
|------|--------|
| `src/conditions.lisp` (job conditions) | given |
| `src/events.lisp` (`job-transition`, `job-progress`, codec) | given |
| `src/lock.lisp` | given |
| `src/jobs.lisp` (model, state table, generic functions, spec) | given |
| `src/queue-memory.lisp` (`in-memory-job-queue`, constructor) | given |
| `src/queue-memory.lisp` (every method) | implemented |
| `tests/job-support.lisp` | given (helpers) |
| `tests/job-queue-test.lisp` | contract |
| `tests/job-admission-test.lisp` | contract |
| `tests/job-progress-test.lisp` | contract |
| `tests/job-conditions-test.lisp` | contract |
| `tests/job-retention-test.lisp` | 0.4.0 |

The job state machine is one data table behind
`job-transition-allowed-p`, kept minimal so it can move to the logic
family (`logic-protocol`) later.

## 0.10.0: appends from several threads, dropping old events (#38)

- **Lost events.** `append-event` on one `in-memory-journal` from several threads lost events without an error (4 threads × 300 appends kept 543 to 744 of 1200). The journal now takes its own lock; all 1200 are there, numbered 1 to 1200.
- **Append cost.** An append no longer copies the task's history: 20000 appends to one task take 8 ms (were 1089 ms), 200000 take 104 ms.
- **`(delete-task-events-before journal task seq)`** → the number of events removed. Removes the events of `task` (a durable task or a task id) whose `event-seq` is below `seq`, in one atomic step. Events at and above `seq` keep their order and numbers, and the next event is numbered above them. Idempotent. For a caller that writes its own snapshot event: append the snapshot, then pass its `event-seq`.

  ```lisp
  (let ((snapshot (stack-task:append-event journal my-snapshot-event)))
    (stack-task:delete-task-events-before journal "task-1"
                                          (stack-task:event-seq snapshot)))
  ```

  It is a generic function every journal backend implements, with no default method. The in-memory journal keeps the numbering even when nothing is left: sequence numbers are not reused.
- `journal-task-ids` lists only tasks that have events.

## 0.10.2: what can't be told apart is hidden (#42)

**0.10.1 showed secrets that 0.10.0 hid.** It took a list of odd length, all strings or all symbols, for names and kept it: `("login" "password" "p1")` was journaled with `"p1"`. Upgrade from 0.10.1. Journals written with it can hold such values; the upgrade does not remove them.

What counts as a key, so that its value becomes `(:secret-ref "<key>")` in the same place (the length of a list stays):

| Shape | Decision |
|---|---|
| list of only strings or only symbols, any length | names or keys with values, nothing tells: the element after **every** sensitive one is **hidden** |
| vector | names: no keys, all elements are kept; each is redacted by itself |
| hash table | every key |
| plist, also after other elements: `(:write "secret" v)` | every second element |
| pair `(key . atom)`, entry `(key value)` | the key |
| keyword before a value that is no keyword | a key anywhere, in a list of odd length too: `(:password "p1" 3)` |
| command-line flag before a string, `"--password" "p1"` | a key anywhere in a list |

- **Write names as a vector.** `#("plan" "secrets/k" "best")` is kept whole. As a list, `("plan" "secrets/k" "best")` loses `"best"`. An element that is itself structured, `#("a" (:token "t1"))`, still has its secret hidden, and so has a text such as `"password=p1"`.
- **Never put a command line or keys with values in a vector.** `#("--password" "p1")` and `#("password" "p1")` are journaled as they are, with `p1`. JSON arrays decode to vectors: turn one that holds such data into a list first.
- **A plist of only symbols is such a list too.** `(:key :token :value nil)` loses `:value`. Put something that is no symbol in it when a value can be a sensitive name.
- A hidden element can be the secret itself, so no reference made from the list it is in names it: `("password" "my-secret" "x")` gives `(:secret-ref "password")` twice.

0.10.0 also lost names, in lists of any length (#40): `("plan" "secrets/k" "best")` was journaled without `"best"`. An element lost by any version is gone; the journal holds only the reference.

A text that holds a secret in the place of a key (`("password=p1" "x")`) is redacted as well (0.10.1).

## 0.8.0: the journal keeps no secrets

- **Keys (#33).** `make-redaction-policy` uses [redaction-protocol](https://github.com/egao1980/redaction-protocol)'s key patterns: `apiKey`, `token`, `accessToken`, `cookie`, `passwd`, `credential`, ... are redacted too. `input_tokens` stays. Alist entries `(key . value)` are covered.
- **Texts.** `password=...`, JSON members and `Key: value` lines inside strings become `[REDACTED]`. When the end of a value is unclear, more is removed. `(make-redaction-policy :texts nil)` turns it off, `:keys '()` turns everything off.
- `task-failed` reasons, job reasons and progress messages are redacted as well.
- A step returns what the journal holds, on the first run too. A step that must return a token should return a secret reference.
- 0.9.0: the rules come from redaction-protocol 0.1.0, no longer from telemetry-protocol. They also find `--password p1`, printed plists, XML, and text under keys such as `refresh_tokens`.

## 0.7.0: step scope and task start exported (#28)

For code that replays a task and runs its steps over several calls, outside one `with-durable-task` body (ai-agent-protocol's durability, blackboard-journal):

- `(ensure-task-running task journal)`: start a `:new` task without a body (one `task-started` event, status `:running`); otherwise no change.
- `step-scope`: the recorded steps consumed so far in one replay. `(make-step-scope)` makes one; `(with-step-scope (scope) …)` / `call-with-step-scope` re-enter it, so steps consumed in an earlier call are not orphans in a later one. `with-durable-task` and `spawn-child-task` run their body in a fresh scope.
- `(consume-recorded-step step)`: mark a `step-completed` the caller matched itself as consumed; `task-error` outside a scope.
- `*consumed-steps*` and `%ensure-running` stay for one release; callers move to the above.

## 0.6.1

- **Queue (#27).** Needs `sexp-protocol` 0.7.0: a `#(` / `#*` length prefix in a body (`#3000000(0)`) no longer allocates; the body is rejected like any other bad message.

## 0.6.0: 2026-12-17 review fixes

- **Steps (#20).** Same name, new idempotency key: the body runs. Only a step journaled without a key is found by name alone. Journals from 0.5.x replay unchanged; a run that hit the old bug journaled only the first step of such a loop, so on resume the skipped bodies now run once.
- **Dotted pairs (#21).** Results with alists or dotted pairs journal and replay; redaction walks them.
- **Timers (#23).** `timer-fired` records `timer-due-time`; `fire-due-timers` retires that timer. An old `timer-fired` without one retires the earliest due timer.
- **Retry policy (#24).** `:timeout` is seconds from the task's start (`durable-task-started-at`, from `task-started`; kept in snapshots as `snapshot-started-at`). `:max-attempts N` runs the body at most N times. `retry-step` sleeps `:backoff-seconds` before the next attempt.
- **`:json-object` (#25).** Only event fields become keywords. Payload objects decode as `equal` hash tables with their string keys. Unknown event types and codec names are not interned.
- **Queue (#22).** Bodies and stored results are read with `sexp-protocol:safe-read-sexp` (no evaluation, interning or labels; depth 100). Unknown symbols reject the message; only keywords, `T` and `NIL` are encoded (others signal `task-serialization-error`). `:eta` / `:expires` must be integers, `:retries` a non-negative integer, `:args` a proper list. Any decode error rejects the message (`bad-task-message`) and the worker goes on.

## 0.5.0: task queue (`task-protocol/queue`, Celery / RQ role)

`deftask` + `delay` / `apply-async` over any `mq-protocol` broker (AMQP,
Kafka, in-memory), workers, retries with backoff, ETA / countdown,
results in a `cache-protocol` store. Package `task-protocol/queue`,
nickname `stack-task-queue`. Issue [#12](https://github.com/egao1980/task-protocol/issues/12).

```lisp
(asdf:load-system "task-protocol/queue")

(stack-task-queue:deftask (add :max-retries 5 :retry-backoff 2) (x y)
  (+ x y))

(setf stack-task-queue:*task-app*
      (stack-task-queue:make-task-app
       :broker (stack-mq:make-in-memory-mq-backend)      ; or an AMQP backend
       :result-store (stack-cache:make-in-memory-ttl-cache)))

(let ((r (stack-task-queue:delay 'add 2 3)))            ; producer
  (stack-task-queue:worker-step (stack-task-queue:make-task-worker)) ; worker
  (stack-task-queue:result-get r :timeout 10))          ; → 5
```

| Role | API |
|------|-----|
| Tasks | `deftask` (`(name &key name queue max-retries default-retry-delay retry-backoff retry-backoff-max retry-jitter autoretry-for acks-late ignore-result track-started)`) · `register-task` · `find-task` · `list-tasks` · `unregister-task` |
| App | `make-task-app` (`:broker` `:result-store` `:default-queue` "celery" `:result-expires` 86400 `:body-encoder` `:body-decoder`) · `*task-app*` |
| Send | `delay` · `apply-async` (`:countdown` `:eta` `:expires` `:queue` `:task-id` `:now`) → `async-result`; a string name not registered here is sent as is (`send_task`) |
| Result | `result-state` (`:pending :started :retry :success :failure :revoked`) · `result-get` (`:timeout` `:interval` `:propagate`) · `result-meta` · `result-ready-p` · `forget-result` |
| Worker | `make-task-worker` (`:queues`) · `worker-step` (`:now` `:prefetch` `:timeout`) · `run-worker` · `worker-held-count` |
| In a task | `retry-task` (`:countdown` `:eta` `:max-retries` `:condition`) · `current-task-id` · `current-task-retries` |

Semantics follow the Celery defaults:

- **Acks.** Acked before the run. `:acks-late t`: acked after the run;
  a run that unwinds unfinished (worker lost) nacks with requeue.
- **ETA.** A message not due is held by the worker, unacked, and runs on
  the first `worker-step` at or after its ETA. Expired → `:revoked`.
- **Retries.** `retry-task` or an error in `:autoretry-for` sends the
  call again (same id, retries + 1). Countdown: explicit, else
  `min(retry-backoff-max, factor·2^n)` (full jitter by default), else
  `default-retry-delay` (180 s). Past `max-retries` (3) the task fails.
- **Results.** `"task-meta-<id>"` in the store, TTL `result-expires`.
  Failures keep the condition type and report; `result-get` signals
  `remote-task-error` (`use-value`).
- **Wire.** Body = one readable s-expression (standard syntax, read
  with `*read-eval*` nil), UTF-8. Swap with `:body-encoder` / `:body-decoder`.
- **Conditions.** `task-queue-error` (a `task-error`) → `unregistered-task`
  (`use-value`), `task-message-error` (`:cause`), `remote-task-error`,
  `task-result-timeout` (also `task-timeout`; `use-value`, `retry`),
  `result-store-missing`, `max-retries-exceeded`. A message a worker
  cannot run WARNs `bad-task-message` (restarts `requeue-message`,
  `reject-message`); unhandled, it is rejected.

Tests: `tests/queue-test.lisp` (in-memory broker); `tests/queue-live-test.lisp`
(system `task-protocol/queue-live-tests`, RabbitMQ through `mq-backend-amqp`,
the `live-rabbitmq` CI job).

## License

MIT — see [LICENSE](LICENSE).
