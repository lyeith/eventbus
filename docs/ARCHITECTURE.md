# Ownership and tests

EventBus owns the emulator and generic agent harness. Applications own their
scenarios, assertions, SDK endpoints, provisioning and consumer programs.

```text
main.go                  AWS service CLI; go build . remains supported
cmd/gateway/             Separate reusable request gateway CLI
internal/
  app/                   Flags, construction, listener and resource lifetime
  server/                AWS protocol selection, routing and /health
  awsprotocol/           Shared wire mechanics, target extraction and request IDs
  devcapture/            Harness JSONL append/sync, failure and file ownership
  devactivity/           Optional source and descendant leases with one release
  devquiescence/         Retained-owner fence, source leases, cleanup and resumable generations
  lifecycle/             Single cleanup result and bounded waits on another owner's completion
  listen/                The -host flag: which address listeners bind and the origin that reaches it
  localexec/             Shared process groups, descendant cleanup and capped output
  gateway/               REQUEST/IAM request authentication and HTTP/Lambda proxy
  lambda/                App-owned multi-language execution, Invoke/Runtime API and child lifetime
  cognito/               SQLite identities, lifecycle, shared challenge state, SRP/auth and JWT/JWKS
  cognitotrigger/        Configured trigger events, responses, deadlines and execution port
  messaging/             Shared registry; separate queue and topic engines/adapters
  registration/          Owner check, exclusive state access and retirement of a handle
  eventsource/           Native SQS mapping state, bounded workers and completion-based ack
  sqsevent/              Shared native SQS Lambda wire types
  consumer/              Dev recipe configuration, polling, settlement and processes
  ses/                   Fixtures, sending, MIME, capture and v1/v2 adapters
  firehose/              Processing, partition buffers, GZIP and retained S3 delivery
  scheduler/             One-time schedule state, idempotency and Lambda admission
  events/                Default-bus rate rules, target transformation and recurring Lambda admission
  kms/                   Decrypt and Encryption SDK messages for Cognito's custom email sender
  ssm/                   Parameter state and HTTP adapter
  secrets/               Secret/version/stage state and asynchronous rotation workflow
  testperf/              Performance-tag observation summaries; no runtime policy or timing assertions
tests/sdk/               Dispatcher proofs using pinned Python/JavaScript SDKs and JWT/SRP clients
examples/                Application-owned fixture format examples
```

## AWS core and development adapters

Service core owns native fields/defaults, validation, persisted resource settings,
state transitions and AWS protocol events/results. A setting stays core when a
fixture also supplies it: per-client Cognito token policy and gateway payload
formats are examples. Local lifecycle limits must be stated explicitly.

Put YAML/file loading and compatibility fixture extensions in `dev_*.go` files.
`cognito/dev_seed.go` and `dev_provisioning.go`, `gateway/dev_config.go` and
`lambda/dev_config.go` identify fixture loading. Gateway `dev_health.go` owns the
configurable listener readiness reservation and application collision validation.
The `consumer` package already owns harness polling/process recipes. App composition
injects local endpoints, function runners, recorders and clocks through real ports.
Retained-owner controls use `/__eventbus/dev/retained-owner`, a separate harness
namespace. `app/dev_retained_owner.go` composes source/callback listeners and the
supported profile and declared cleanup. Service `dev_*.go` seams report actual
custody/lifetimes and reversible drain; gateway shares root and optional trusted
HTTP continuation leases without changing native payloads/authentication.
The command owns a separate loopback continuation listener through accepted-work
shutdown joins. See [Retained owner](RETAINED-OWNER.md)
and [ticket ownership](ISSUE-TRIAGE.md).

## Dependency rules

- `app` constructs services and injects handlers into `server`. It owns startup,
  signals and shutdown: quiesce background SDK callers with HTTP available, then
  drain HTTP and release resources. `dev_shutdown.go` composes the explicit
  final-process discard policy before retained joins; named Lambda/Scheduler/
  Events dev ports activate cancellation, while existing native owners publish
  outcomes and join work. App config owns the positive final shutdown budget;
  `lambda/dev_async_drain.go` projects bounded native metadata before abort,
  and the app reports it only on final timeout. Resumable quiescence never
  uses permanent abort or discard.
- `server` declares the HTTP interfaces it consumes. It selects a protocol and
  delegates operations; it imports no service package and accesses no store.
- Each service owns its state and operation adapter. Services do not import
  `app`, `server`, `consumer` or another service.
- SNS and SQS share the `messaging` registry but own separate state engines.
  `sqs_*` owns queues, typed operations and both JSON/Query adapters; `sns_*` owns
  topics, subscriptions, SMS/mobile state and Query adapters. SNS delivers to SQS
  through `SendQueueMessage`; Lambda delivery uses its `LambdaDelivery` port.
  Capture records, filtering and admission policy stay with SNS. Its retry owner
  holds bounded accepted work and FIFO admission order through terminal settlement.
  Native HTTP/S projection and effective policies stay with SNS. App attaches a
  transport for explicitly configured loopback fixture endpoints.
  SES/SNS/Cognito notification and Lambda evidence wrappers use `devcapture` for durable output mechanics.
  Publication, subscriptions and queue settlement
  need the same broker. Queue collections remain private to that owner.
- `eventsource` declares queue/function ports and owns native mapping CRUD, tags and worker lifetime.
  Update joins accepted work before publishing replacement settings. App binds the original broker queue instance and
  adapts completion-based Lambda Execute; SQS alone owns visibility/FIFO/redrive.
  The mapping validates partial batch responses before any ACK. Native mapping
  ACK delegates to messaging's receipt-settlement operation:
  current deletion or proven original-lease settlement, never stale HTTP success.
  Mapping workers enforce batch/concurrency settings and join as one owner.
  Eventsource compiles the filter; messaging removes rejects and accumulates
  eligible receipts within the byte/time budget under queue ownership.
  Optional `dev_delivery.go` correlates observed native Lambda identity with
  queue-owned receipt classifications; it cannot infer a join or business success.
- `sqsevent` owns shared SQS Lambda wire types and immutable encoded batches.
  Messaging projects detached snapshots and encodes each candidate once for exact
  byte admission before leasing it. Native mappings dispatch that admitted payload;
  dev consumers retain their event-only view.
- `consumer` declares its `QueueBroker` port and uses messaging's queue/message
  types. It owns dev subprocess recipes, batch responses, retries and dead letters.
  Contextual polling cancels promptly; ownership faults fence further launches,
  remain sticky through Wait, and prevent shutdown from releasing dependencies.
  Ordinary handler failures keep their existing retry/dead-letter policy.
- `cognito` declares its TriggerInvoker port and owns challenge state and decisions.
  `cognitotrigger` owns configuration, strict serialized responses, admission and
  deadlines through its consumer-owned Execution port. `app` maps configured
  handlers to a private instance of Lambda's runtime implementation and joins it
  before releasing stores/capture. It exposes no private native Invoke targets.
  Fresh execution is default; optional trigger `dev_warm` uses separately bounded
  capacity, per-pool imports and the same managed worker/drain owner.
  `cognitotrigger/dev_reload*.go` owns selected source reload admission and the
  separate CognitoDev HTTP port. App resolves its immutable hidden target;
  Lambda alone publishes/joins the shared generation. Native Cognito state is untouched.
  Cognito's `signing_keys.go` owns immutable decoded keys and coalesced first-use
  generation outside the store lock. Committed pool deletion invalidates keys and
  pending generations; exported RSA snapshots detach mutable state.
  `pagination.go` owns authenticated cursors for all Cognito lists, persisted
  store keys and pool incarnations; native inventory reads page-sized summaries
  without client secrets.
  Store bootstrap creates new tables and upgrades older ones from the same
  definitions in one transaction. `lifecycle_store.go` resolves admin,
  sign-in and seed names under one read snapshot. `user_page.go` selects
  public directory fields and authoritative subjects without credentials.
  `OpenCognitoStore` selects the direct password verifier once. Files use
  bcrypt. Only the private disposable store uses `dev_memory_passwords.go`.
  `credential.go` owns direct checks, paired SRP derivation, unissued
  invitations and password transitions. It does expensive work before the
  lock and checks the observed pool in the write transaction. Seeds and
  ordinary test fixtures use these same operations.
  `auth.go` prepares a profile snapshot for the admitted client. The
  `tokenIssue` signers in `jwt.go` share one grant, key and clock reading.
  Returning tokens and inserting a challenge both require the original
  client settings and current account revision for a known user.
  `oauth.go` owns discovery, authorization validation, codes,
  token/userInfo/revoke/logout and calls the shared password check and token
  minting in `auth.go`; `dev_managed_login.go` is only the local sign-in form.
  `server` routes `/oauth2/*`, `/login`, `/logout` and discovery to Cognito
  before AWS protocol selection.
- `gateway` consumes REQUEST authorizers through AWS Lambda Invoke HTTP.
  `iam.go` owns one native SigV4 verifier; `iam_signing.go` parses header/query
  metadata. `iam_credentials.go` publishes immutable signing/identity/permission
  generations and expiry fences. `invoke_policy*.go` owns shared compiled
  Invoke/condition evaluation for credentials and REQUEST outputs; adapters keep
  their separate parsers/limits. `dev_iam.go` binds local credential/principal/
  policy fixtures; the CLI dev adapter reloads bindings on SIGHUP without routes.
  `routes.go` preserves original component boundaries; `mapping.go` retains
  raw capture provenance. `events.go` projects IAM separately from REQUEST
  context. One request-owned verified body is reused by Lambda/HTTP integrations.
  It imports no application policy/store. Apps own fixtures and context mappings.
  Cache-enabled same-identity misses share a bounded, joined flight. Each waiter
  evaluates the returned policy against its own ARN; cancellation cannot release
  a peer's work. TTL-zero and overflow callers retain direct native execution.
  Its development continuation ingress uses the same native handlers and auth;
  exclusive private-port ownership is an explicit harness trust assumption.
- `lambda` owns execution and runtime protocol; application handlers own policy.
  `runtime_phase.go` owns Init/readiness/Invoke deadlines and bounded Init fallback;
  all phases share caller cancellation and actual process/resource joins.
  `app` injects it into the service dispatcher and closes it after background Event drain and HTTP drain.
  `dev_diagnostics.go` owns opt-in private attempt logs and all/failures retention
  after actual cleanup. The final joined native attempt selects retention;
  native results/retries and redacted async metadata keep their existing contracts.
  The native runtime retains prelaunch rejection facts; diagnostics projects
  only allowlisted admission code/status, separate from context/ownership/launch failures.
  `dev_python_stacks.go` and its Python collector own bounded live wait snapshots
  in that same sink; failure-only mode defers the existing bounded snapshot to
  terminal retention selection. Live evidence cannot attest invocation join or business success.
  `warm.go` separately bounds execution and retained idle environments through
  joined LRU retirement; saturation throttles before launch. The existing async
  queue retains throttled accepted events without spending handler retries.
  `dev_async_completion_loss*.go` owns opt-in exact-event faults and a distinct
  HTTP port; atomic admission and existing-event controls share native tasks.
  `dev_worker_crash*.go` owns opt-in existing-request/attempt selection and a
  separate public dev port. Runner launch/result boundaries synchronize one-shot
  termination; localexec keeps process groups/joins, native services keep retries/ACK.
  Private Cognito runtimes cannot opt in or enter that port.
  `dev_warm_config*.go` owns explicit public budget tuning and its HTTP adapter;
  the existing `warmWorkers` pool publishes both limits and retires excess idle workers through
  its existing owner. Active work/registrations and async queues are preserved.
  `async.go` owns capture transitions separately from the shared service mutex,
  bounded terminal-history ring retention and snapshot sorting outside that mutex.
  Pending admissions count capacity/activity before capture but cannot execute
  or publish queued state until durable acceptance. Drain joins workers, pending
  admissions and terminal capture; fencing/cancellation never waits on capture I/O.
- `secrets` owns a narrow RotationInvoker port and its step/state policy;
  `scheduler` and `events` each own a narrow TargetInvoker port and native admission
  retry/time policy. Events owns recurring rules and InputTransformer compilation;
  Scheduler owns separate one-time resources. Both share app's async Lambda adapter.
  `app/service_invocations.go` shares redacted Execute/Admit mechanics with SNS
  and SQS mapping adapters. Service-specific delivery/retry policies stay in core;
  services do not import Lambda.
- SNS owns FirehoseDelivery; `app` injects Firehose. Filters/raw/envelopes belong
  to SNS, while extraction/buffering/retry/destination lifetime belong to Firehose.
  App selects explicit static S3 credentials at startup; Firehose's existing
  SigV4 signer consumes the immutable access/secret/optional-token value.
  Its owned HTTP client refuses redirects; no provider chain or second delivery
  owner is introduced. `s3_path.go` owns strict wire-path construction without
  changing decoded key identity. Shared `s3delivery` owns signed PUT for
  Firehose and Lambda failure destinations. `delivery_retry.go` keeps per-object backoff
  and coalesced redacted diagnostics in the existing flush owner. Retained
  force-readiness honors retries; final cleanup explicitly bypasses cooldown.
- `awsprotocol` holds reusable wire helpers, without service state. Callers own
  protocol admission and body budgets; over-budget bodies must fail, never truncate.
  SES/Cognito/SQS retain distinct serializers, size limits and error envelopes.
- `devcapture` owns file/borrowed-writer lifetime, ordered JSONL append, bounded
  synchronous group commit and sticky failures. Already waiting records can share
  a real Sync without a timer or background worker; owned-file success awaits its
  covering Sync. Err joins its admitted prefix; Close fences and drains admission
  before joining file closure. Services own schemas, timestamps and acceptance.
- `devquiescence` owns the process-exclusive source fence, counted HTTP envelopes,
  non-expiring gateway leases, declared cleanup epochs, held proof and resume.
  `devactivity` owns the optional source and descendant lease types. Native
  owners retain execution, SQS custody/settlement and Firehose retry/force-flush;
  app composes the profile, gateway leases ingress before auth/body/Invoke.
  Applications own callback configuration, authentication and exact cleanup.
  No PID/grace-period proof replaces join; business success stays an app assertion.
- `localexec` owns OS process groups, cancellation, retained-pipe bounds,
  descendant cleanup and capped output buffers. Lambda and dev consumers
  own their protocols, results, deadlines, environment and retries; each runner
  must Wait its directly launched child. Output-copy completion must also be
  checked independently: Go can hide a forced pipe cutoff behind a nonzero exit
  or cancellation error. Services preserve native results and retain uncertainty.
  Darwin may return EPERM for an
  unreaped, exited group; the shared owner probes absence for at most 1s using
  signal 0 while the runner reaps. Only ESRCH resolves that error; a remaining
  group or another probe error preserves ownership uncertainty.

[`tests/architecture_test.go`](../tests/architecture_test.go) checks direct
internal imports in non-test Go files at the module root and under `cmd` and
`internal`, including platform and optional builds. New commands and state
owners require classification. Composition tests may import several services.
The guard runs in the CI race suite. It cannot detect two owners of the same
decision inside one package. [The source count](../scripts/measure.sh) uses
the same roots and file exclusions.

Add an interface at a real consumer boundary; keep store implementation details
private. Application acceptance behavior belongs in the consuming application.

## Resource ownership

Decide what a request selects before sharing code. A name can be reused.
A handle identifies one registration. An admitted delivery can outlive both.

| Operation | What survives a change of owner |
| --- | --- |
| [SQS](../internal/messaging/sqs_queue.go) and [SNS](../internal/messaging/sns_topic.go) | A selected handle can access only its original state. The next independent request may look up a new resource by name. |
| [Queue mappings](../internal/eventsource/service.go) and consumers | A mapping retains its queue through updates. A new consumer poll may resolve a new queue. Settlement always uses the queue that issued the lease. |
| [SNS delivery](../internal/messaging/sns_delivery.go) | The publication selects routes once. Standard topics release the lock for planning, verify the original registration at intent capture and deliver independently. FIFO topics serialize their SQS submissions. The retry owner keeps accepted payloads. |
| [Gateway](../internal/gateway/gateway.go) | One compiled route selects the integration. A request retains its captured path components through projection. Closing the socket pool is final. Unresolved retained-owner receipts can be reconciled again. |
| [Firehose](../internal/firehose/manager.go) | A stopping stream keeps its name and records until a successful final flush. Delete can retry a failed flush. Manager shutdown publishes a single result. |
| [EventBridge](../internal/events/service.go) | Rule writes can retry selection by name. First admissions serialize with writes. Reads can proceed during admission. An occurrence keeps its target and input through retries. Each invocation owns the bytes it receives. |
| [Scheduler](../internal/scheduler/service.go) | Create snapshots the target and rechecks token and time after registration checks. Each retry substitutes its own execution ID and attempt number. A completed schedule removes only itself. |
| [SSM](../internal/ssm/store.go) | The store keeps the latest 100 revisions per normalized name. A reused slot must still match the requested version. Readers receive detached values. |
| [SES](../internal/ses/events.go) | Send selects destinations before capture. Later outcomes select current destinations on the original configuration set. |
| [Lambda](../internal/lambda/dev_registration.go) | Publishing a replacement retires the old generation from warm reuse before joining its workers. Already admitted work keeps its selected function. Only final close releases synchronous execution and capture. |

Use [registration.Entry](../internal/registration/entry.go) for a handle
with one owner, exclusive access to mutable state and irreversible retirement.
The service owns its indexes and decides when retirement is legal. Look up
the handle, release the index lock, then acquire the entry with its owner.
Keep state inside that acquisition. A transfer acquires both queues in name
order. Retirement takes the entry first and briefly holds the index lock
while removing the resource and revoking access. The broker never waits for
an entry while holding its registry lock. Use the original handle through
settlement.

## Common patterns and their owners

Use [`lifecycle.Once`](../internal/lifecycle/join.go) when cleanup is final
and every caller must join it. The first caller owns the budget. Later callers
receive that result, including failure. Use `lifecycle.Completion` for a final
operation whose followers can stop waiting. The listener and Firehose run
it on the initiating caller. The trigger runner starts a background owner.
Use `lifecycle.Wait` for a signal that the service already owns. Completion
has priority over simultaneous cancellation. Keep retryable stream deletion
and retained receipt reconciliation outside the once guard.

An optional [activity lease](../internal/devactivity/ports.go) holds the
observer callback privately. Call `Release` with the service's error slot
for inline completion. Use `Join` when a worker must survive an interrupted
callback and settle its peers. Save the returned error. Use `Run` around
HTTP work whose return determines whether the envelope completed cleanly.
All paths release the same lease at most once. The owner must keep the
lease through the last actual operation, even after cancellation.

| Pattern | Owner and boundary |
| --- | --- |
| Complete, durable capture output | `devcapture`; service wrappers select records and acceptance ordering |
| OS child/descendant lifetime and capped output | `localexec`; runners admit/join invocations, select limits and reject incomplete results |
| HTTP drain and dependency-ordered release | `app`; each service joins its own workers |
| Resumable retained-suite ownership barrier | `devquiescence` plus `devactivity` ports; app composes profile/cleanup, service seams retain custody/lifetimes, gateway leases roots/trusted continuations, consuming app owns effects |
| Operation extraction and bounded body reading | `awsprotocol`; service prefix, transport budget and native validation remain caller-owned |
| Token issuance across password/SRP/custom/MFA/refresh | Cognito `auth.go` and `client_validity.go`; every flow uses persisted client policy |
| MFA enrollment and preferences | Cognito `mfa_store.go` owns atomic authorization and exact-secret promotion; HTTP maps refusals |
| Shared challenge continuation state | Cognito `challenge_state.go`; custom trigger decisions stay in `custom_auth.go` |
| Password policy and credential revision | Cognito `password_policy.go` and store lifecycle; keep existing distinct error formatting |
| SQS and SNS expiry | Messaging `expiry.go` tracks deadlines for FIFO deduplication, receipts, receive attempts and queue name reuse. Each owner chooses the lifetime and holds its lock. |
| SQS expiry, native deletion and field projection | Messaging queue/receipt owners preserve leases, strict settlement and detached views; no peer reads private state |
| SSM names and history | The store normalizes names, maintains the ordered index and owns bounded revision history. Pagination selects raw-name prefix and cursor ranges. |
| SNS filter inputs | Each publication lazily owns decoded attributes/selected bodies; subscription policy remains SNS-owned |
| Firehose prepared queries/timezones and buffered delivery | Stream owns immutable jq plans, timezone and quota counters; flush owner builds outside the admission lock and publishes its captured prefix atomically |
| Gateway routing, mappings and authorizer flights | One compiler checks readiness, routes and bindings. The gateway owns the compiled recipe, cache, joined flights and per-caller ARN decisions. |
| Secret identity and rotation generations | SecretsStore indexes name/canonical ARN to one state; rotation binds the resolved ARN before external validation |
| SQS Lambda wire records and encoded batches | `sqsevent` owns framing; messaging owns snapshots, exact admission, leases and settlement; eventsource reuses admitted bytes |
| Synchronous completion and asynchronous admission adapters | `app`; narrow consumer ports retain service policy, Lambda owns children |
| Fixture provisioning and local recipe loading | Named `dev_*.go` adapters; test-only store mutation helpers stay in `_test.go` |
| Opt-in performance observation summaries | `testperf`; service fixtures own native workloads, sample order and correctness checks |

Similar-looking code does not always have the same contract. Diagnostic tails,
complete function results and queue batch output have different size/error policies.
Likewise native service envelopes, attribute views and auth decisions stay with their
owners. Do not merge these policies into a generic runner or wire decoder.

## Test placement

| Change | Test owner |
| --- | --- |
| Durable JSONL concurrency/restart/write/sync/close failure | `internal/devcapture` tests; service HTTP tests cover acceptance and schema |
| OS cancellation, descendants, retained pipes and output bounds | `internal/localexec` tests; runner tests cover invocation/settlement lifetime |
| REQUEST/IAM authentication, escaped components, native events, Lambda/HTTP proxy and lifetime | `internal/gateway` tests |
| Lambda Invoke, Runtime API, language handlers, child cleanup and private diagnostics | `internal/lambda` tests; actual native SDK evidence lane in `tests/sdk` |
| Store, validation, capture, filtering or operation behavior | Colocated service tests; real SQLite for Cognito |
| Custom trigger configuration, strict response and execution-port lifetime | `internal/cognitotrigger` tests; actual Node fresh/warm/private-runtime composition in `internal/app` |
| SQS mapping validation, polling, acknowledgment, correlated evidence and join barriers | `internal/eventsource` tests; queue-owned classifications in messaging; real Python SDK in `tests/sdk` |
| Consumer configuration, process execution or settlement | `internal/consumer` tests |
| Target/path selection, health or protocol fallback | `internal/server` tests with composed service handlers |
| Scheduler state/timing/idempotency/target admission | `internal/scheduler` tests; real JS SDK in `tests/sdk` |
| Worker joins, HTTP drain or independent resource closure | `internal/app` tests |
| Retained fence/leases/generation, service custody/drain and cleanup recovery | `internal/devquiescence`, owner service seam and gateway/app composition tests; opt-in retained-owner SDK lanes |
| Python/JavaScript SDK, SRP/JWT and trigger/SES interoperability, complete dispatcher and child runner | `tests/sdk`, opt-in `sdksmoke` tag |
| Firehose behavior against owned RustFS / isolated VersityGW | `internal/firehose`, opt-in `integration` tag |

Unit tests stay beside their owner so private details need no test-only exports.
Service HTTP tests run just that service; dispatcher tests verify composition.
Fixtures own their listeners, paths and IDs. No test resets a developer runtime.

See [test commands](../tests/README.md) and [SDK fixtures](../tests/sdk/README.md).

## Retained runtimes and SES event publishing

- Lambda owns immutable function generations, global Python/Node worker capacity,
  Runtime API execution, per-call response/log boundaries and complete worker
  retirement. `dev_warm.go` supplies mode/drain controls; `dev_registration.go`
  resolves and publishes validated local registration snapshots. `app/dev_lambda_reload.go`
  rereads the configured recipe for one explicitly requested target.
- Warm workers hold separate retained-owner activity leases until actual
  process/listener/child joins. Reversible drain retires idle workers and lets
  accepted active calls finish, while counted callbacks run fresh. Native
  invocation success and whole-worker quiescence are distinct facts.
- Lambda's GetFunction projection shares target resolution and exposes only the
  documented registered metadata subset. LocalStack owns S3 and original
  notification production; the owned SDK integration covers its normal validation.
- SES owns mutable configuration sets/destinations, native event selection and
  immutable accepted mail correlation. Its EventPublisher port is adapted in
  `app/ses_events.go` to the existing SNS broker; SNS keeps envelopes, filtering
  and asynchronous Lambda retry/lifetime. Capture precedes Send-event admission.
- `ses/dev_outcomes.go` and `app/dev_ses.go` expose explicitly local Open/Bounce
  controls. `dev_tracking*.go` owns opt-in discovery/rendered HTML/opaque pixels;
  a pixel GET uses the same native current-destination/override selector and
  EventPublisher. Original capture/responses are unchanged. Optional views are
  byte-counted and retire through the sole accepted-message owner, without a
  second cache or expiry loop. App's existing outer retained envelope counts
  these GETs as work. They never infer SMTP delivery.
  Held cleanup admits only the two native SES deletions; local controls remain
  work-producing roots.
