# Applying the razor to EventBus

Start with an observable job. For an AWS operation, cite the supported behavior
in the service guide and the protocol it implements. For a local recipe, cite
the harness promise. Keep local policy out of native defaults. Resolve conflicts
explicitly before using a passing test as evidence of intended behavior.

## What to ask in review

1. What must a caller observe, including on failure? Which risk do we prevent,
   detect and repair, or accept within the documented emulator limits?
2. Who owns the decision? Trace HTTP, batch, typed callers and background work.
   Prefer one package-private transition under the owner's lock. Use a small
   interface at a real consumer when it needs a narrower operation.
3. What can go away? Compare deletion and reuse before adding a dependency,
   setting, goroutine, timer, retry or stored copy. A protocol retry needs its
   specified effect and stopping condition. A second scheduler needs evidence
   that the first cannot do the job.
4. What changed in cost? Count owners, mutable facts and public operations.
   Count work per request at a stated batch size, including scans, locks and
   wakeups. Measure latency or allocations on a fixed workload before claiming
   a speedup. Use [the existing audit](PERFORMANCE-AUDIT.md) for methodology.
5. Can a caller still make the same mistake? Exercise the failure at the
   smallest real boundary and check the other paths. Use the SDK for wire
   behavior and the race detector for shared state. Keep expected results
   independent of the implementation. Record any remaining way around the rule.

## First review, SQS receipt ownership

**Design class.** The consumer extended each lease after receiving a batch.
A 10-second handler with 30 seconds of cleanup first got a 30-second queue
default. Between operations another receiver could claim a zero-visibility
message. Two writers also disagreed about expiry. The typed writer accepted a
released receipt and HTTP accepted one past retention. A consumer could move
either to a dead-letter queue before maintenance ran.

**Prevent.** The consumer supplies its budget to the existing receive operation.
The queue grants it when issuing the receipt. A subsequent visibility change,
consumer move or settlement requires a current receipt under the queue lock.
Expiry ends the consumer's authority even before maintenance. Automatic redrive
has a separate decision because it requires expired visibility, remaining
retention and enough receives. FIFO receive-attempt replay retains its own contract.

**Cost.** For N records (1–10), the consumer removed N post-receive calls,
N queue lock acquisitions and N notification calls. Two visibility writers
became one. The consumer interface replaced one method. The broker gained one
typed entry point. No new wire operation, stored state, worker or dependency.
These are operation counts. Elapsed time was not benchmarked.

**Evidence.** The first two tests below failed before the changes. The third
guards the opposite case, where automatic redrive must still succeed.

- [Visibility expiry and retention](../internal/messaging/sqs_receipts_test.go), `TestVisibilityCannotReviveExpiredReceipt`
- [Initial consumer lease and cancellation](../internal/consumer/manager_lifecycle_test.go), `TestConsumerCanceledAcceptedBatchPreservesSettlement`
- [Automatic redrive](../internal/messaging/sqs_receipts_test.go), `TestSQSLambdaReceiptRetentionPurgeAndRedriveNeverInventSettlement`

The consumer's interface requires a duration and the broker rejects nonpositive
initial leases. Within messaging, Go still permits a new direct field write.
The tests cover the current entry points. This is a guarded mend, with no
claim that every future writer is prevented.

## Area baseline, 27 December 2026

The working tree after this review has 46,776 nonblank Go lines including
comments in the module root, cmd and internal, excluding *_test.go. Cognito
accounts for 9,768, messaging 9,014 and Lambda 5,825. The totals include
unreleased fair queues. Use size to choose where to look for duplicate
decisions. A line count alone gives no reason to split a package.

## Invitation delivery, 28 December 2026

**Design class.** The v0.27.0 [invitation contract](COGNITO.md) requires a
contact for each selected medium. Admission treated any custom email sender as
sufficient even for SMS. Delivery selected a sender per medium. The API returned
a failure after creating a user or changing the password on RESEND.

**Prevent.** [Notifications](../internal/cognito/notifications.go) resolves the
ordered contact selection once. Both admission and delivery use the same
custom sender eligibility rule. The handler checks every required route before
writing. SUPPRESS validates the selection but needs no route. RESEND takes
contacts from the stored account. Delivery uses the response's stored attributes,
so case normalization applies and a separate post-write contact query is gone.

**Cost and limits.** A delivered invitation now parses its medium list once
instead of three times. Response and delivery share one attribute read instead
of two. A custom trigger still builds its own event. No new state, background
work or dependencies. Runtime sender failure after the write remains possible.
The emulator makes no atomicity promise across SQLite and an external sender.

**Evidence.** [TestInvitationRequiresEveryMediumBeforeChangingAccount](../internal/cognito/native_configuration_test.go)
reproduced creation and password replacement on refusal. It covers default SMS,
both mixed orders, no partial email and successful email-only delivery with a
normalized address. A future caller can still bypass admission inside the package.
This is a guarded mend.

## Area and next decisions

Run `scripts/measure.sh` from the repository root. It counts nonblank lines,
including comments, in non-test Go files at the module root and under `cmd`
and `internal` across build tags. Run on 28 December after rebasing onto v0.27.0 and the local edits,
it counted 47,844 lines. Cognito had 10,467, messaging 9,014 and Lambda 5,826.
The comparison includes new features and local changes. It sets no size limit.

| Area | Finding | Decision and check |
| --- | --- | --- |
| Scheduler and Events | Both retry, but Scheduler substitutes per attempt and Events retries its original payload with jitter. | Keep distinct lifecycle owners. No shared retry engine. |
| [Package boundaries](../tests/architecture_test.go) | The existing import test checks service direction across build tags. It cannot distinguish two decisions in one package. | Keep the import test. Check observable state transitions at the API for within-package decisions. |


## SES templates and Lambda destinations, 28 December 2026

**SES · Design class.** Both protocol adapters validated template JSON and
discarded the decoded map. Rendering decoded it again. Tracking serialized
its own map to call that same renderer. The [renderer](../internal/ses/template.go)
now accepts only decoded values. The common parser owns the character limit,
object shape and number handling. V1 bulk shares decoded defaults. V2 entries
without replacements reuse the default rendering with separate recipient fields.
Tracking still owns its detached view and binds its marker after acceptance.

The standard decoder must reject overflow even when a later duplicate key hides
it. A first attempt using only UseNumber missed this case. For numeric values
the parser also reads the exact spelling for rendering. The two APIs share
[tests](../internal/ses/ses_test.go) for that boundary, trailing input, Unicode
length, acceptance without rendering, original data and precision.

**Measured cost.** Ten v1 recipients shared one default with 8 KiB of unused
text. Median of three 100-send runs on a laptop M5 Pro, per bulk send.

| Working tree | Time | Allocated bytes | Allocations |
| --- | ---: | ---: | ---: |
| Before | 1.281 ms | 662,747 | 1,487 |
| After | 0.314 ms | 75,710 | 1,144 |

The original test ran as a temporary benchmark. The same workload now lives
in the performance suite. Timing varies with host load. This measures local
message construction, excluding HTTP, tracking and durable capture.

```sh
go test -tags performance ./internal/ses -run '^$' -bench '^BenchmarkSESV1BulkDefaultTemplate$' -benchtime=100x -count=3
```

**Lambda · Local closure.** The [destination adapter](../internal/app/lambda_destinations.go)
was the only place that validated a destination then discarded its resolution.
Configuration and delivery still check independently. Each operation resolves
the ARN once. An SQS delivery does one registry lookup instead of three,
including the former QueueInfo check. Sending uses that queue handle under
the existing deletion check. No queue pointer survives across operations.
The [test](../internal/app/lambda_destinations_test.go) deletes and recreates
the queue after resolution and before dispatch. The old send fails, the new
queue stays empty and a fresh delivery succeeds. FIFO is still refused. This
guards the current adapter. Future code inside app can still resolve twice.

Area after both changes was 47,877 nonblank Go lines, up 19 in SES and 14 in
app. This pays for preserving numeric input semantics, reusing bulk defaults
and retaining one resolution per delivery. No new dependencies or workers.

## Queue ownership and delivery, 28 December 2026

The starting point was the local work rebased onto v0.27.0. The service
contracts are in [Messaging](MESSAGING.md), [the consumer guide](AGENT-HARNESS.md),
[SES](SES.md), [Lambda](LAMBDA.md), [Firehose](FIREHOSE.md) and
[EventBridge](EVENTBRIDGE.md). The verdict describes the fault.
The changes below are guarded mends wherever package code or a new adapter
could still bypass the rule.

### Registration and retirement

**Design class.** A request selected a queue or topic and later deleted
whatever held the same name. Even an archived replacement could be lost.
A foreign broker could redrive another broker's records into its own queue.
Making each caller compare registrations still left a gap. SQS freed both
indexes before waiting for an active operation. In ten runs out of ten the
[contention test](../internal/messaging/sqs_registration_test.go) created a
replacement while the previous registration remained in use.

**Prevent.** [Entry](../internal/registration/entry.go) owns the lock, owner
and live state for SQS and SNS. The service owns the name indexes and native
policy. A successful acquisition is the only way from a handle to mutable
state. Retirement ends access and removes the indexes under the same index
lock. Lookups release that lock before waiting for the entry. A zero handle,
a foreign broker and every copy of a retired handle fail acquisition. Typed
and HTTP creation publish the same kind of entry. Mappings, custody and
receipts no longer do a second ARN lookup. The three transfer paths reject
equal names before taking either lock, then acquire both in name order.

**Evidence and limits.** Old name-based deletes and direct field reads fail
to compile. A tagged Linux build found one missed reader. [Entry tests](../internal/registration/entry_test.go)
and [broker tests](../internal/messaging/broker_test.go) cover copies, wrong
owners, pending acquisitions, reuse, stale deletes and transfers. The
[topic tests](../internal/messaging/sns_registration_test.go) exercise
publication, listing and deletion with foreign and copied handles.
The API preserves existing pointer identity. Go cannot prevent overwriting a
whole handle through a borrowed pointer or retaining a state pointer beyond
unlock. Treat handles as read-only and return detached values. This is a
guarded mend for those package-level conventions. The [ownership table](ARCHITECTURE.md#resource-ownership)
records which other lifetimes differ.

**Local closure.** The attribute reader alone returned settings with zero
depth for a retired queue. It now acquires maintained state through the same
entry, including after redrive releases the lock.
`TestGetQueueAttributesCannotReadRetiredQueue` exercises the refusal.
A second [maintenance test](../internal/messaging/sqs_registration_test.go)
caught stale retention after the initial wait. Maintenance samples retention
with the lock held even when no redrive ran. It retains the pass's visibility
cutoff.

**Design class.** A message move stored both an ARN and a source handle.
The step could finish against a retired source or move a candidate whose
delay, retention or original destination changed before the transfer.
[The task](../internal/messaging/sqs_management.go) owns one source handle.
Selection is provisional. The ordered queue pair decides eligibility, commits
the move and counts remaining messages, including active leases, before
unlocking. [Move tests](../internal/messaging/sqs_management_test.go) cover
replacement, changed eligibility, rerouting and the last available credit.

### SNS acceptance

**Design class.** Subscribe could resume on an unregistered topic after
endpoint validation. PublishBatch could validate one topic's size limit
and dispatch against a replacement. A test selected a 1,200-byte batch
and replaced its topic with one limited to 1,024 bytes. An old handle
now fails before any publication. [Registration tests](../internal/messaging/sns_registration_test.go)
also force a replacement during endpoint validation.

**Design class.** Holding the same lock through delivery then prevented
Firehose callbacks from listing their own subscriptions in Publish and
PublishBatch. HTTP endpoint selection also waited on itself twice per
operation. Standard topics now select one immutable set of routes per
request. Writers replace subscriptions, and the publisher copies only the
slice of pointers. Lambda validation, HTTP selection and standard delivery
run outside the lock. The publisher reacquires the original topic for each
intent append and returns reserved capacity on refusal. FIFO supports only
SQS and keeps ordering through initial submission. The retry owner and
per-group lanes are unchanged. No worker or extra queue was added.

[Callback tests](../internal/messaging/sns_callback_test.go) change a filter
or replace the entire topic during Lambda validation. They verify consistent
batch routes, rejection before capture, release of capacity and a fresh
delivery. [Transport tests](../internal/messaging/sns_http_selection_test.go)
check one selection per operation and the listener used for email.
A borrowed capture writer participates in the commit and must never call
back into the broker. Internal code must preserve immutable route records.

**Local closure.** Both public subscription reads used one copy routine
that returned the live filter pointer. Resetting the returned policy let
a blocked message through. The public snapshot copies the policy, its
map and slices. Only the private immutable predicate tree is shared.
The callback tests mutate both Subscribe and ListSubscriptionsByTopic results.

**Design class.** Restoring a removed subscription bypassed admission.
Reusing its endpoint or raising the topic limit could restore a duplicate
or an unsupported protocol. Subscribe and restore now share admission
and apply the same capacity rule as a topic limit change. [Restore tests](../internal/messaging/sns_restore_test.go)
verify both refusals leave the live subscriptions untouched.

### Services with different lifetimes

**Design class.** Firehose HTTP delete checked existence and the manager
selected the name again. [The manager](../internal/firehose/manager.go) now
selects and stops one stream, reports absence and removes only that instance
after the final flush. **Local closure.** Its create path alone treated
a matching stopping stream as active. A failed flush must leave the stream
available for a delete retry. [The SDK test](../internal/firehose/handler_test.go)
forces failure, observes ResourceInUseException, retries, recreates the stream
and refuses the old handle. Irreversible retirement at the start of deletion
would lose this retry state. The stream manager already owns the final flush.

**Local closure.** The Firehose flush test alone assumed that two seconds
was enough for a timer and upload. The race run observed a retained record.
It now waits for settlement through the existing activity owner and verifies
the buffer, pending objects and successful completion count.

**Design class.** EventBridge had two loops to wait for a rule's first
admission, look up its name again and decide if a write could proceed.
PutRule could start a new recurring worker after cancellation while waiting
for the registry. Existing-rule writes rechecked cancellation. One local
[write operation](../internal/events/service.go) now checks shutdown and
cancellation at the final acquisition for both outcomes. A wait already in
progress still completes. [Tests](../internal/events/service_test.go)
reproduced the canceled creation and verify that Describe can proceed
during first admission and accepted retries retain their original payload.
Reads need only the registry lock, so exclusive state access through Entry
would change the contract.

### Queue identity

**Design class.** Typed creation, wire attributes, SNS delivery and transfers
could disagree about FIFO. A double suffix passed creation but failed URL
lookup. Appending `-dlq` to a FIFO name produced an unusable target.
One name parser accepts at most one suffix. The queue sets matching defaults
and its name determines delivery type. HTTP creation still requires the flag.
The [consumer tests](../internal/consumer/manager_lifecycle_test.go) exercise
real FIFO settlement and retry when the default would exceed 80 characters.
Explicit invalid or mismatched DLQs now fail configuration.

### Scheduling and retries

**Design class.** Sorting the waiting slice for one receive changed deferred
order from 1,2,3,4 to 3,4,1,2. [Selection](../internal/messaging/sqs_fair_queue.go)
ranks temporary indices only when necessary and compacts accepted or filtered
records in the original order. Only groups above a tenth of either total
can be noisy, so there are at most 18 noisy groups. The scheduler looks up
relevant groups in five history buckets and bounds active counters by the
smaller of waiting and in-flight records. [Tests](../internal/messaging/sqs_fair_queue_test.go)
cover deferred records, the strict share boundary, slow leases and quiet tenants.
Contested polls still scan active leases. A changed order needs one index per
waiting record.

**Local closure.** Queue maintenance scanned live receipt and attempt history
on every poll. The registry kept expired deletion cooldowns for other names.
[Expiry bookkeeping](../internal/messaging/expiry.go) stores each deadline
with its value and keeps an earliest possible expiry under the existing lock.
Receipts, attempts, both FIFO deduplication maps and queue cooldowns share it.
Lookups refuse expired values even before pruning. A due or conservative
early bound still costs a full sweep. The expiry and cooldown tests cover
exact deadlines, replacement and out-of-order insertion. There is no timer.

**Design class.** Several writers invalidated FIFO attempts by scanning
history. [Replay](../internal/messaging/sqs_attempts.go) records the original
receipt, ID and receive count. The receipt records an explicit visibility
change. Replay checks every delivery before restoring any lease. A naturally
expired delivery may require one scan of waiting messages. The attempt
retains no payload and expires five minutes after the first receive.
[Tests](../internal/messaging/sqs_attempts_test.go) change the second record
by deletion, transfer, release or a same-deadline write. A rejected change
preserves replay. Shortening a lease by replay previously left a poll asleep
for 20 seconds instead of one. Both rescheduling paths now wake waiters.
One lazily created channel replaces the unused condition variable and
unconditional channel replacement.

**Design class.** A two-second maintenance delay consumed a one-second
lease and made a two-second poll take three. Separate redrive and requeue
times also let one delivery bypass its DLQ. The poll owns one deadline.
Redrive and requeue share a cutoff. Retention is refreshed on reacquiring
the lock and visibility starts at selection. A completed lease contributes
no time beyond its actual end. [Clock tests](../internal/messaging/sqs_consumption_test.go)
exercise slow maintenance and expiry during redrive. [Receipt tests](../internal/messaging/sqs_receipts_test.go)
exercise a second delivery expiring during transfer. An already running
callback can still delay the return of a poll.

### Protocol and batch boundaries

**Design class.** The shared permission actions went to SNS on versionless
account paths. The [Query dispatcher](../internal/messaging/handler.go) uses
the version and address once. The SDK fixture uses that dispatcher. Both
actions run through [16 routing cases](../internal/messaging/query_wire_test.go).

**Design class.** The JSON adapter erased an explicitly empty binary value,
so conflicting text and binary fields could pass one protocol. Both adapters
preserve presence until admission. [Wire tests](../internal/messaging/sqs_input_test.go)
cover JSON and Query, single and batch. **Local closure.** The send owner
discarded normalized values and copied attributes again. It now prepares one
detached map before locking. Tests check exact decimal limits, digests and
mutation of input and received buffers. A detached receive still pays for a copy.

**Design class.** SES v2 validated shared attachments and decoded them again
per recipient. The message owner now returns the transfer size from validation.
Each entry combines it with its own headers, envelope and body. Header-only
overrides reuse the default rendering. [Quota tests](../internal/ses/bulk_attachment_test.go)
cover mixed outcomes near 40 MiB and quoted-printable size. The frozen
[boto3 scenario](../tests/sdk/python/smoke_ses.py) checks the merged header
limit, replacement isolation, order, precision and unchanged attachment capture.

**Local closure.** The only Lambda adapter reading a `PutEvents` reply accepted
a valid prefix with trailing data, a second value, an oversized reply or a
conflicting error. It reads at most 64 KiB plus one byte and requires a whole
successful single-entry reply. [Boundary tests](../internal/app/lambda_destinations_test.go)
include the exact size limit and each former false success. This proves peer
admission only. The peer owns subsequent routing.

### Verification boundaries

**Design class.** An extra platform-specific root file and a new command
escaped the import guard. The old source count also missed three of 19
fixture lines. [The guard](../tests/architecture_test.go) and the measurement
now include every non-test Go file at the root and under `cmd` and `internal`.
The negative fixture rejects both violations. It checks direct internal imports.
The 28 December checkpoint had 48,096 such nonblank lines, including comments, with
10,467 in Cognito, 9,135 in messaging, 5,826 in Lambda and 49 in registration.

**Design class.** A Lambda test observed a marker before its JSON was written.
Single-writer PID and JSON fixtures now rename a complete sibling file.
The [warm transport case](../internal/lambda/warm_transport_test.go) and
related lifecycle tests keep their original deadlines and assertions.
Unrelated writers must still follow the same publication pattern.

**Design class.** Three SDK trigger configurations omitted the temporary home
that the outer client used. The handler sent to local SES directly, but the
worker failed in the SDK's home lookup before making a request. One
[fixture builder](../tests/sdk/javascript_test.go) supplies a private home and
local endpoint for fresh, warm, reload and retained-stack scenarios. Production
worker inheritance and private error handling are unchanged.

## Costs on 28 December 2026

Medians per operation across three fixed-count runs on an Apple M5 Pro,
Go 1.26.4, macOS arm64, without the race detector. Each baseline was taken
before the corresponding change in this working tree. The active-group
baseline includes the earlier deferred-order fix. The FIFO and attribute
measurements include the effect of lazy notification. These are in-process
costs with live history between sweeps. They exclude network time.

| Work per operation | Before | After | Allocated bytes before → after |
| --- | ---: | ---: | ---: |
| Empty receive, no history | 0.290 µs | 0.228 µs | 1 → 0 |
| Empty receive, 100,000 settled receipts | 823 µs | 0.235 µs | 1 → 0 |
| Two byte-deferred candidates, 10,000 completed groups | 1,433 µs | 0.765 µs | 1,308,658 → 640 |
| Rank two grouped candidates against 10,000 active groups | 1,830 µs | 258 µs | 1,308,000 → 0 |
| Rank 10,000 alternating candidates against 30 busy leases | 1,720 µs | 270 µs | 81,920 → 82,008 |
| FIFO receive and delete, 10,000 prior attempts | 672 µs | 2.37 µs | 728 → 632 |
| SQS send, detached receive and delete, number and 64 KiB binary | 182 µs | 107 µs | 203,992 → 134,086 |
| SES v2, ten recipients sharing one 256 KiB attachment | 3,183 µs | 375 µs | 86,484 → 58,189 |

The alternating case trades five extra small allocations for faster ranking.
A fresh FIFO run adds one new attempt per iteration, so map growth and timer
overhead matter more there than in a prefilled run. Small differences on an
empty queue are sensitive to machine load. The measurements establish the
cost of these inputs, without predicting application throughput.

The SNS fanout and contention suite also verified delivery identities and
capture records. In one 20-publication run with 100 SQS subscribers and a
1 KiB message, median publication took 0.329 ms with capture disabled and
4.089 ms with durable capture. These are observations of the new code.
There is no matched pre-change run for this comparison.

```sh
go test -tags performance ./internal/messaging -run '^$' -bench '^BenchmarkSQS(EmptyReceive|StandardFairSelection|FIFOReceiveAttemptHistory|StandardReceiveOrder)$' -benchtime=100x -count=3 -benchmem
go test -tags performance ./internal/messaging -run '^$' -bench '^BenchmarkSQSSendAttributes$' -benchtime=1000x -count=3 -benchmem
go test ./internal/ses -run '^$' -bench '^BenchmarkSESV2BulkSharedAttachment$' -benchtime=10x -count=3 -benchmem
go test -tags performance ./internal/messaging -run '^TestPerformance(ReviewSNS(Fanout|Contention)|Round2SNS(Filtering|FIFODedup))$' -v -count=1
```

## Gateway and service ownership review

- **Local closure, route order.** With `ANY /books`, `GET /other` and
  `GET /books` in that order, GET selected ANY. Only the sort comparator
  ranked methods, and it did so only for identical path text. The unrelated
  route tied with both. Rank method after path specificity for every pair.
  Exercise all six permutations with literal, named and greedy paths.
- **Design class, gateway recipes.** Validation, readiness and construction
  each interpreted route text. A missing URI binding passed validation, as
  did a source on the fictitious `$default` capture. The request could never
  supply either. One compiler checks both ends of a binding and static
  destination paths before allocating any transport or retained owner.
  Only complete references to later placeholders expand in recipe values.
  A literal brace beside a capture must leave its escaped slash intact.
  Dynamic source availability still belongs to the request.
- **Design class, path identity.** Routing, redaction, native events and
  proxy substitution repeatedly split the same URL and stripped the mapping
  separately. Keep raw and decoded components together through selection and
  projection. The proxy truncated `雪%2f7` to `雪` under an escaped base,
  while a literal placeholder could split a neighboring `%2f` in the recipe.
  Both sides and the frontend proxy use the same escaping rule. Its target
  prefix and request could each lose an encoded slash. Redaction still sees
  the full listener path.
- **Design class, response projection.** Explicit Lambda envelopes passed
  exact-key validation and then decoded again with case-insensitive Go field
  matching. A null header element produced an HTTP 202. Interpret each
  recognized field once and share hop header removal across HTTP mappings
  and Lambda responses. Keep HTTP API v2 response inference separate.
- **Design class, transport ownership.** Both clients assumed the process
  default was a standard transport. A wrapper caused a panic. Even a clone
  could inherit alternate HTTPS dial hooks outside the socket tracker.
  Both pools need owned dialers. The ingress flag also let concurrent closers
  skip a socket error. Join one irreversible result and keep retained receipt
  reconciliation retryable.
- **Local closure, socket lifetime.** Only the tracker registers outbound
  sockets. Close returned during a pending dial, allowed a later one and
  could close a socket twice. Register before dialing, cancel and join on
  shutdown, and close each connection once. Release idle control connections
  even on an unsuccessful reconciliation.
- **Design class, proxy transfer costs.** The API and frontend separately
  wired identical transport, error and streaming behavior. Each allocated
  a fresh 32 KiB copy buffer, even for an empty response. Share the setup
  and keep at most one cleared buffer per gateway. Concurrent copies must
  never share active storage or wait for another response to finish.
- **Design class, concurrent service shutdown.** Scheduler and EventBridge
  let every caller select a deadline while the first caller was joining
  workers. A cancelled follower changed a healthy Scheduler result and
  aborted an EventBridge retry. The app already has a separate operation
  to discard work. Rotation had the same problem between Drain and Close.
  [lifecycle.Once](../internal/lifecycle/join.go) owns a single result,
  including for SQS mappings which already promised first-caller ownership.
  Each service owns its drain policy. EventBridge interrupts pending retries
  on expiry. Rotation cancels its remaining callbacks. The tests exercise
  both budget orders and check the callback joins.
- **Local closure, interrupted cleanup.** A panic or `runtime.Goexit`
  completes Go's once guard before its result assignment. The listener
  catches cleanup panics. A later caller could therefore see success.
  Start with an interruption error, replace it only on return and preserve
  the original caller's panic. Both interruption paths have regression tests.
- **Design class, bounded waiters.** Firehose and the Cognito trigger
  runner sometimes returned the caller's cancellation after successful
  cleanup. SNS could lose a published delivery error, and app shutdown could
  report a finished worker as unjoined. The consumer and listener had
  separate checks. `lifecycle.Wait` gives a completed result precedence.
  Lambda's idle wait also read the count and failure in different critical
  sections. Read both together after the wake. A waiting caller can time
  out without cancelling the owner.
- **Design class, interrupted shutdown.** The HTTP listener, Firehose
  manager and trigger runner each wrote an error and signalled completion
  only on ordinary return. A cleanup callback calling `runtime.Goexit`
  left every later waiter blocked. `lifecycle.Completion` publishes the
  error and closes the signal together, even on interruption. A foreground
  caller retains its exit. A background owner reports failure to waiters.
  A failed trigger runtime close preserves earlier invocation evidence.
- **Local closure, listener intake.** Even after signalling the failed
  shutdown, a live listener never returned if a background drain exited
  before HTTP shutdown. The listener alone owns its serving goroutines.
  Defer HTTP shutdown across that drain, join the goroutines and keep
  stores when their users have not joined. Test with a live socket.
- **Local closure, deletion.** Scheduler sometimes lost the request error
  when a callback joined at cancellation. Like mapping deletion it owns
  that join. Wait unconditionally and then report the request budget.
- **Local closure, final Firehose delivery.** Only manager shutdown could
  skip the final flush without an error. Cancelling just after a stopped
  worker joined produced a successful shutdown with a retained record.
  Delete and shutdown use the same join and final flush. A skipped attempt
  must return the cancellation and preserve the record.
- **Design class, Lambda shutdown.** A cancelled second drain, second close
  or drain during close could abort an accepted Event. Even a completed
  drain could acquire a later cancellation. Give each phase one owner.
  Final close can still interrupt outstanding async work. It joins invocation
  release callbacks before retiring workers and closing capture. Tests hold
  capture open and exercise each ordering, including a late deadline.
- **Design class, warm retirement.** Reload, registration and budget updates
  all needed to join the same workers. A cancelled wait on the first worker
  hid a completed peer's cleanup error and left its reservation published.
  The pool now joins every completed peer, including after cancellation.
  Wait errors stay distinct from worker failures so an expired update
  cannot mark a healthy worker as failed.
- **Local closure, interrupted worker release.** Only the warm worker
  signals its retirement and the pool publishes the removal. An interrupted
  release left the signal open, reported success on rejoin and allowed
  new admission. Defer notification and publication, reading the same
  sealed result on interruption. The tests check both panic and Goexit,
  including an acquisition before any caller rejoins.
- **Design class, detached retirement.** Reload, drain and warm tuning
  separately launched cleanup. An interrupted release could bring down
  the process. The pool starts a background owner only when transitioning
  an idle worker to retiring. It retains the failure before recovering
  the panic at the goroutine boundary. Synchronous retirement propagates it.
- **Local closure, repeated budget updates.** Only tuning launched cleanup
  for the entire wait list, including existing retirements. A second update
  could take over a victim already reserved for eviction. Test that both
  callers wait without launching another goroutine for the same worker.
- **Design class, target registration.** Scheduler and EventBridge read
  caller-owned input, policies or targets after calling the target validator.
  The validator could replace validated JSON, change a retry count to −1 or
  swap the next target. Copy the recipe and the entire batch before calling
  out. The caller must still avoid concurrent mutation during the copy.
- **Local closure, EventBridge snapshots.** The registry's JSON round trip
  silently dropped an explicit empty input path map. The typed snapshot
  detaches nested fields and preserves the distinction between empty and
  absent. Test both registration and mutation through returned targets.
- **Design class, EventBridge retry input.** First delivery and retries
  separately passed retained bytes to the invoker. A callback that cleared
  its input corrupted the next attempt. One attempt method transfers a
  private copy while a retry is possible and the original on the last try.
  Tests mutate the first and intermediate arguments and check later bytes.
- **Local closure, Scheduler publication.** Only Create releases the registry
  lock for target validation before committing a schedule. A concurrent
  token success could turn into a 404, and the eligible minute could expire.
  Check the same token, shutdown and clock conditions on both sides of the
  callback. Cover identical and conflicting tokens, failure and time advance.
- **Local closure, Scheduler replay capacity.** Tokenless native requests
  filled the replay table with unreachable entries. With one schedule slot,
  create/delete cycles exhausted capacity even with no schedules left.
  Only caller-supplied tokens consume replay slots. Test with an empty and
  a full table while preserving the live schedule limit.
- **Design class, SSM names.** Put accepted `//app/item`, which path
  queries could not address. Get could also miss a name trimmed by Put.
  The store owns name normalization for all three item operations. The
  hierarchy parser shares the same level validation, with explicit rules
  for root and the optional trailing slash on a query.
- **Local closure, SSM retention.** The one version history writer copied
  100 retained entries on every overwrite. Grow each history on demand and
  then reuse slots by version. Verify the requested revision in the slot
  to reject evicted versions. Test 351 writes, reads through wraparound,
  detached snapshots, deletion and recreation.

### Retained activity completion

**Design class.** All services received a callable `func(error)`. Several
could lose evidence, skip peers or hold admission open if a release panicked
or ended its goroutine. An initial helper still allowed direct calls.
[`devactivity.Lease`](../internal/devactivity/ports.go) now hides the
callback and owns one completion. The compiler rejected the previous
callback fields, assignments and calls in the services and test observers.
The coordinator and Firehose no longer install independent once guards for
that job. This changes the internal Go observer contract.

An inline release records failure during unwinding. An isolated join waits
for a separate goroutine because a deferred recover alone cannot survive
`runtime.Goexit`. An HTTP handler holds the lease until it returns and
the evidence check finishes. Both normal and cleanup requests must leave
the coordinator unsafe if the handler exits early. The following tests
exercise the consequences at the owning services.

| Owner | Failure reproduced and guard |
| --- | --- |
| Lambda | Invoke and warm updates reported success, rejected admissions held the mutex and terminal release could end a worker. Release before decrementing the admission count, defer unlock on rollback and isolate terminal release. |
| Cognito triggers | Invocation and reload both left the runner locked. One admission finalizer releases the activity, unlocks and signals the join on all exits. |
| SQS | Settlement, last registration release, deletion and adoption rollback could strand sibling messages. Complete each lease before returning. Keep broker evidence beyond deletion. |
| SNS | A release stopped an inline publisher or retry worker before freeing a slot or advancing a FIFO lane. Finish the release before updating the owner. Preserve prior capture failure. |
| SQS mappings | Lost poll or registration releases let close succeed without required evidence. Record that failure even without an optional delivery log. Disable an affected poller and join the registration outside the service lock. |
| Scheduler | Interrupted dispatch, observation or source release reported a clean shutdown. Retain the first failure after schedule deletion. Refuse a successful source response missing its lease. |
| EventBridge | A lost admission could end recurring intake during release. Join before continuing the loop. |
| Firehose | A batch interruption skipped later leases and left an attempt counted. One lease guards both accounting and notification. Tests repeat acknowledgement and abort, check that peers finish on unwind and join one release per background batch. |

These guards cover release and publication. An observer must still return,
avoid calling back into its service, and supply a lease on successful
admission. A caller can still forget to release a lease. The retained
barrier counts that work and does not attest a safe result.

### What the changes cost, 29 December 2026

[`scripts/measure.sh`](../scripts/measure.sh) counted 48,262 nonblank
production Go lines including comments and dev adapters, up 166 from 48,096.
The gateway accounted for 4,764 lines, Lambda 5,802, lifecycle 72 and
devactivity 81. The counts exclude tests and documentation.

Median per operation across three non-race runs on an Apple M5 Pro,
Go 1.26.4, macOS arm64. Each pair starts just before its own change.
The gateway fixture uses twelve mappings, an in-memory upstream and a
warmed copy buffer. Each run reports the median of twenty ten-request
samples. The SSM fixture overwrites a plain String with full history.
Registration uses a three-path transformer. Delivery uses an immediately
accepting local invoker. Timings for delivery varied too much to compare.

| Operation | Time before → after (µs) | Bytes before → after | Allocations before → after |
| --- | ---: | ---: | ---: |
| HTTP proxy, no redactions | 22.931 → 10.567 | 52,600 → 10,352 | 175 → 109 |
| HTTP proxy, 100 redactions | 23.115 → 11.190 | 52,952 → 10,352 | 178 → 109 |
| Lambda response, headers | 7.663 → 4.494 | 3,924 → 2,801 | 74 → 57 |
| Lambda response, 64 KiB binary | 1,121.644 → 700.913 | 435,703 → 255,200 | 30 → 26 |
| SSM overwrite | 2.833 → 0.103 | 14,480 → 0 | 3 → 0 |
| EventBridge registration | 8.820 → 4.684 | 5,932 → 3,951 | 90 → 59 |
| EventBridge delivery, 8 KiB | — | 38,987 → 18,549 | 39 → 28 |
| Same delivery with retries disabled | — | 39,025 → 10,342 | 43 → 27 |

The proxy can retain one idle 32 KiB buffer per gateway. These figures
measure in-process work and exclude network latency. The delivery pair
isolates the retry change. The later typed snapshot left both results
within 20 bytes per operation.

The optional retained observer has a measurable cost. For the same real
coordinator, admission and inline release took 0.368 µs, 296 bytes and four
allocations. Admission with an isolated join took 1.032 µs, 400 bytes and
seven allocations. The former raw inline callback used 272 bytes and four
allocations. A nil lease costs no allocations. Background Firehose delivery
isolates one batch, while retained SQS accounts for each message. The
ordinary profile has no retained observer.

We discarded a version that cached every compiled EventBridge transformer.
It saved 52 allocations per representative firing (285 to 233), but a valid
8,191-character template with 100 paths of 127 steps each took about
1,001,000 bytes per target instead of 39,700. Keep the recipe and prepare
it when needed.

```sh
go test -v -tags performance -count=3 -timeout 5m ./internal/gateway -run '^TestPerformanceReviewGatewayStaticPlans$'
go test -run '^$' -bench '^BenchmarkLambdaProxyProjection$' -benchmem -count=3 -benchtime=100x ./internal/gateway
go test -tags performance -run '^$' -bench '^BenchmarkSSMRetainedOverwrite$' -benchtime=10000x -count=3 -benchmem ./internal/ssm
go test -run '^$' -bench '^BenchmarkEventBridgeTarget(Registration|Delivery)$' -benchtime=1000x -count=3 -benchmem ./internal/events
go test -count=3 -bench '^BenchmarkActivityRelease$' -benchmem -benchtime=100000x ./internal/devactivity
```

## Plans Next paths, 29 December 2026

The Rust acceptance stack and browser fixtures ensure the same account
using AdminCreateUser with SUPPRESS. A browser journey can provision its
person in the scene and ask for that person again at sign-in. The directory
uses ListUsers, AdminGetUser and password and lifecycle operations. The
mailer sends a single UTF-8 text message over SES v2, sometimes with a
reply address. Startup and the JSONL capture contract apply to each stack.

### Pool and account ownership

- **Design class, pool settings.** Sign-in configuration and password policy
  appeared in both pool metadata and their dedicated columns. Clearing a
  24-character policy left the old policy visible to LookupPool. Both
  registration handlers read those settings again after looking up the pool.
  Only the dedicated columns should supply these fields, even for older
  metadata. Validate against the same pool snapshot throughout each request.
- **Design class, email ownership.** Creation, profile updates, verification
  and sign-in each composed their own comparison and alias rules. The
  account writer derived both credentials before discovering a duplicate.
  In an email-username pool, a SUPPRESS request for an existing account
  took 65.6 ms. Check for conflicts after request validation, before
  credential derivation. Recheck the address in the write transaction.
  A competing writer must never win by passing a preliminary read.
- **Local closure, case-insensitive lookup.** The store had a binary email
  index. A missing case-insensitive address took 1.89 ms in a pool of 10,000.
  The schema owns the matching index. Keep the binary one for exact lookups.
- **Design class, registration across credential work.** Both account
  handlers validated a pool, then asked the store to create by name.
  A delete and recreate under that name or a change of rules while the
  first user was being prepared could attach the account to a different
  pool or use obsolete rules. The generation already used for pagination
  distinguishes replacements. Compare it and the persisted admission
  settings before writing. The operation does not hold SQLite during
  password derivation.
- **Design class, account snapshots.** Returning a row after commit and
  then fetching attributes again let an intervening delete change a
  successful creation response. Directory reads also crossed snapshots.
  Use the row and attributes that belong to the same operation.
- **Design class, password writes.** Account creation, resets, recovery and
  challenge completion derived credentials independently, then opened a
  transaction with no common check of the settings used for admission.
  Recovery could accept a password after a policy change. RESEND changed
  the credential before reading the profile again. Make the credential
  writer own the pool check and write lifetime. Keep the individual grant,
  code and session transitions with their respective operations.
- **Design class, name resolution.** Separate reads for the naming rules
  and the username or alias could see two incarnations of a pool. A stored
  lower-case non-ASCII address could miss even though admission found it.
  SQLite NOCASE only folds ASCII. The seed adapter then retried a duplicate
  recursively. Read names under one snapshot, normalize the lookup as on
  write and allow a single re-read after losing an insert.
- **Local closure, configuration writes.** A caller could insert a first
  user after the fixture setter counted users and before it changed the
  naming rules. SavePool already checks and writes in one transaction.
  The setter needs one conditional update.
- **Local closure, default schema.** In the duplicate handler allocation
  profile, decoding a pool accounted for 42% of bytes and building a
  normalized attribute index for 24%. A standard pool stores the same
  twenty normalized attributes on every read. Only the persistence reader
  can recognize that exact encoding. Only the schema validator can reuse a
  private read-only default index. Custom properties, including changes
  to one standard field, must still take the general path. Each pool
  returned to callers owns its attribute values.
- **Design class, profile writes.** Checking the previous email outside
  the transaction let another connection change the address before a
  verification flag was written. Workflow attribute updates also fetched
  the destination again after commit. Read ownership and contact state
  in the write transaction and return the committed attributes.
- **Local closure, duplicate errors.** The account insert treated every
  SQLite constraint error as a duplicate, including failed checks.
  The insert can handle unique conflicts itself, including the unique
  email index on older stores, and let other errors through.

### Startup, directory and mail

- **Design class, startup.** Separate table creation and additive column
  definitions made every new database attempt 26 alterations. Two already
  existed. The old code ignored duplicate-column error text. The schema
  declares each addition once. Bootstrap uses it in fresh DDL or adds it
  only when missing. Schema, identity repair and pagination commit together.
  Tests count actual schema changes and reopen partial and failed migrations.
- **Design class, directory.** A page selected complete credential rows,
  then read attributes per user after the page transaction. The directory
  now reads the pool generation and an ordered, indexed page with a
  correlated attribute aggregate in the same transaction. The number of
  statements stays at two. AdminGetUser uses the same projection. User
  attributes cannot override the subject. Tests replace the pool on a
  second WAL handle, exercise the cursor boundary and check projections.
- **Local closure, SES quota.** The size check created two multipart
  writers and encoded each body just to count bytes. Count the fixed MIME
  frame and accept early only if the maximum quoted-printable expansion
  fits. Otherwise use the standard encoder. Tests compare all eight body
  combinations with multipart output at the limit and one byte either side.
- **Local closure, SES capture.** The common send handler built maps for
  a fixed envelope. The event preparer reserved slots without a selected
  configuration. A typed version-1 record carries the same native payloads
  and only configured events reserve space. The response test observes
  the complete UTC JSONL record including reply addresses before success.
  The file sink still syncs.

### Measured costs

Six paired runs alternated v0.28.0 and the candidate on the same Apple M5
Pro with Go 1.26.4. The table gives medians across runs. Cognito uses
on-disk SQLite. Both identity and directory fixtures contain 10,000
accounts. Directory pages return 60 users with three stored attributes
each. Timings exclude network and fixture setup.

| Operation | v0.28.0 | Candidate | Allocations per operation, before → after |
|---|---:|---:|---:|
| Duplicate AdminCreateUser, SUPPRESS | 66.72 ms | 0.097 ms | 674 → 283 |
| Resolve existing email | 41.3 µs | 38.4 µs | 98 → 111 |
| Resolve missing email | 1.95 ms | 34.8 µs | 78 → 89 |
| AdminGetUser by subject | 67.4 µs | 39.5 µs | 209 → 109 |
| ListUsers, first page | 7.43 ms | 0.403 ms | 6,301 → 2,102 |
| ListUsers, next page | 7.24 ms | 0.401 ms | 6,320 → 2,120 |
| ListUsers, email and subject | 8.25 ms | 0.413 ms | 9,425 → 2,165 |
| Fresh database open and close | 5.80 ms | 3.13 ms | 608 → 436 |
| Reopen and close | 0.995 ms | 0.981 ms | 645 → 481 |
| SES v2 text, discard writer | 18.90 µs | 15.09 µs | 268 → 182 |
| SES v2 text, synced file | 4.28 ms | 4.29 ms | 268 → 182 |

Use `BenchmarkEmailIdentity` (10 iterations for the duplicate),
`BenchmarkUserDirectoryPage` (100 for lookups and pages),
`BenchmarkCognitoBootstrap` (25) and `BenchmarkSimpleTextSend` (300).
Storage latency varied. Reopening and synced mail showed no clear timing
gain. Email resolution spends more allocations for a consistent snapshot.
The new email and subject indexes used 512,000 and 598,016 bytes in a
separate 10,000-row fixture with 26-character subjects. They add index
maintenance to user writes. A new password still incurs bcrypt and SRP.

## First sign-in, 29 December 2026

**Design class, unissued invitations.** AdminCreateUser discarded whether
the temporary password was supplied, generated for a recipient or generated
under SUPPRESS. The store treated every nonempty input alike. Conversely,
USER_AUTH inferred availability of both password challenges from the bcrypt
field alone. Dropping all credentials would turn a pending invitation into
a passwordless account and lose the SRP challenge.

An email-pool caller creates a user with SUPPRESS and no password, sets a
permanent password and signs in. On the laptop, the component fixture measured
56.9 ms per bcrypt hash, 56.8 ms per comparison and 0.70 ms per SRP verifier.
The first hash checks a random value that nobody receives and the second
write replaces. Keep an unissued invitation distinct from both a usable
password and an EMAIL_OTP account. Preserve request validation, the
transactional ownership check, the temporary status, a unique SRP verifier
and the existing password challenge list. Only the unissued invitation
can omit the direct check for an undisclosed temporary password. Supplied
and delivered passwords, resets, recovery and seeds use both the store's
direct verifier and SRP.

`beginInitialWrite` now generates the suppressed password inside the
credential owner. It writes only the random SRP salt and verifier.
`offersPassword` recognizes this case and old bcrypt-only rows.
Passwordless creation refuses FORCE_CHANGE_PASSWORD. Tests cover the
challenge list, refusal before password assignment, restart, recovery,
explicit passwords, delivery and RESEND. There is no schema change.
On rollback to v0.28.1, USER_AUTH omits password choices on a still
unissued invitation until a password is set or resent.

## Credential ownership, 29 December 2026

**Design class, password verification and fixtures.** The six ordinary
setups in `auth_test.go`, `secret_hash_test.go` and `challenges_test.go`
picked a bcrypt cost and wrote a hash through a test-only upsert. That
upsert erased SRP credentials. The store also exposed a raw-hash creation
method used only by tests and an unused raw-hash change method. Login,
ChangePassword and seed reconciliation each reached into a user row to
check the hash. Three update statements wrote the same credential fields
for replacements, recovery and challenge completion.

The store owns the lifetime of an identity, the choice of verifier and
derivation of a complete credential. Only that owner can distinguish
durable accounts from synthetic accounts in a private in-memory database.
The latter have no existing database to read and nothing to restore on
close. File-backed identities must retain normal bcrypt, including legacy
and long-password encodings. All flows must still verify the supplied
password, enforce pool policy and account state, and provision real SRP.
Ordinary fixtures should pass plaintext to the same owner. Reserve raw
rows for tests of old schemas or malformed data.

**Design class, fixture lifetime.** The generic Go fixture opened a file
and returned its path. Of 39 callers that discarded the path, four exercise
the durable password format or legacy credentials. The other 35 need only
one store. A separate in-memory helper left each new test to rediscover
that distinction. Make the generic fixture disposable and give tests of
storage, reopening or a second connection an explicit file owner. Only
the file helper should return a path.

`OpenCognitoStore` chooses one verifier at open. Every file uses the
existing bcrypt encodings at the normal write cost. Only the literal
`:memory:` selects the [disposable test store](COGNITO.md#disposable-test-accounts).
Its verifier uses a fresh key per store and a separate random salt per
password. Neither requests nor stored bytes choose an algorithm. A file
whose basename is `:memory:` still uses bcrypt. Tests check the actual
SQLite filename, isolation across stores, wrong passwords, long passwords,
close, reopen and the stored bcrypt cost.

The six fixtures now provision identities through store operations. The
raw-hash creation, upsert and change APIs are gone. Only the legacy hash
compatibility test constructs a bcrypt input with a different cost. The
ordinary fixture returns one store. File fixtures assert the stored format
or share a path with a second connection. The SDK tests that discard their
accounts use the same store selection. Restart fixtures keep a file.

`credentialWrite.replace` updates direct and SRP credentials together.
The transition owns the account revision, enabled check, attempt limit
and session invalidation. Recovery and invitation completion call it
inside their code or challenge transaction. Tests check that a consumed
invitation preserves the ChangePassword limit and a stale pool leaves
the code, session and grant untouched. Reapplying an unchanged seed
can fill in missing SRP material without renewing a password or grant.

## Token issuance, 29 December 2026

**Design class, one grant with several readers.** After the password
work, a warm in-memory login spent most of its time issuing tokens.
`mintTokens` and the access and ID signers fetched the client three
times between them. The access signer reloaded the account. The ID
signer mixed freshly read attributes with the earlier account, and
each signer looked up a key and read the clock. A profile edit between
authentication and issuance produced two different emails in a single
response. An advancing test clock also produced three issue times.
`TestTokenSetUsesOneProfileAndIssueTime` failed on both counts.

`readTokenProfile` reads the public profile and, when needed, the
attributes and pool schema in one transaction for the admitted client.
It releases the transaction before fetching the signing key. All signers
receive a single `tokenIssue` with one key, grant and issue time. They
have no store or clock. The tokens retain their own claims and lifetimes.

**Design class, client lifetime.** Password, challenge and OAuth handlers
already authenticated a client, but passed only its name to the issuer.
The last check covered only the account and grant. A client removal or
configuration change during signing could therefore return a token set
for a client that no longer matched the request. Carry the admitted client
through issuance and check its stored settings in the final decision.

**Local closure, ID claim projection.** Only ID signing copies arbitrary
profile fields into a JWT. Native clients already filter reserved claims,
but an unprojected legacy profile could supply a nonce or another optional
claim absent from the grant. Apply the existing reserved-name rule at the
ID claim copy, including the authentication method and revision.

**Design class, challenge admission.** Two password branches discarded
the admitted client and loaded it again. Ordinary challenge creation
selected the latest account revision when inserting, then reloaded the
user and tried to consume a mismatched row. Hidden challenges skipped
the client check altogether. Check the same client settings used to
issue tokens in the insert itself. For a known user require the enabled
account and the proof's revision in that statement. A stale attempt
must leave no session row.

The client comparison uses the persisted settings, including nullable
flow and metadata fields. Timestamps alone miss changes within a second.
`checkTokenIssue` checks them together with the enabled user, grant
revision, legacy cutoff and refresh revocation after signing. The same
client predicate guards `insertChallenge`. Tests change or remove the
client, revoke grants, change the profile, advance the clock and attempt
stale known and hidden challenges. The rejected inserts leave zero rows.
Legacy ID attributes cannot provide absent reserved grant claims.

The guards live in [credential lifetime](../internal/cognito/credential_test.go),
[invitation](../internal/cognito/invitation_credentials_test.go),
[issuance](../internal/cognito/jwt_test.go) and
[challenge](../internal/cognito/challenges_test.go) tests. Removing the
raw writers prevents other packages from supplying a hash. Go still lets
code inside Cognito issue its own SQL. The tests guard the existing paths.

### Sign-in measurements

Compare the released v0.28.1 Linux amd64 CLI with this source build
(Go 1.26.4). Each pair used the same storage mode on the same host.
Run order alternated. The client used loopback HTTP, an email-username
pool, a client secret and USER_PASSWORD_AUTH. It checked the duplicate
error and the subject and email of every ID token.

Setup means AdminCreateUser with SUPPRESS and no TemporaryPassword,
then AdminSetUserPassword with Permanent=true. First sign-in includes
setup, the repeated create and InitiateAuth. Each of ten pairs measured
the first account in a new pool, then eight accounts in sequence and
eight concurrently. Values are medians across runs, using each run's
median for individual warm accounts.

| Work | Store | v0.28.1 | Source build |
| --- | --- | ---: | ---: |
| Setup, warm | Memory | 103.03 ms | 3.62 ms |
| First sign-in, warm | Memory | 157.69 ms | 8.00 ms |
| First sign-in including key generation | Memory | 210.66 ms | 51.74 ms |
| Eight concurrent first sign-ins, elapsed | Memory | 251.70 ms | 34.02 ms |
| Setup, warm | File | 112.13 ms | 61.30 ms |
| First sign-in, warm | File | 166.91 ms | 116.32 ms |
| Eight concurrent first sign-ins, elapsed | File | 293.85 ms | 233.43 ms |

The file path saves one discarded hash. Signing in with an existing
file-backed password still takes about 54 ms. Key generation varies. The new pool's
first in-memory sign-in ranged from 23 to 85 ms.

A separate four-pair run used eight existing users in memory. Each client
repeated the duplicate check and sign-in 125 times over one connection.
Serial latency came from one client. Eight concurrent clients completed
1,000 pairs of calls per run. CPU is the EventBus process's user plus
system time during the parallel batch, excluding provisioning and the
driver. These timings cover the API only.

| Existing accounts | v0.28.1 | Source build |
| --- | ---: | ---: |
| One check and sign-in, serial | 54.05 ms | 4.44 ms |
| 1,000 checks and sign-ins, elapsed | 10.81 s | 1.66 s |
| 1,000 checks and sign-ins, CPU | 85.32 s | 9.37 s |

For component comparisons run `BenchmarkFirstPasswordLogin` and
`BenchmarkIssueTokens` with `-benchmem -cpu=1,8` in `internal/cognito`.
On the Apple M5 Pro the issuance change reduced allocations per serial
token set from 779 to 492. Each measurement used three runs of 180
iterations. With the password changes already in place, switching the
35 single-store tests to the common fixture took their median elapsed
time from 5.13 s to 2.17 s over three alternating pairs of compiled tests.
