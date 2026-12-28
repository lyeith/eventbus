# Working on EventBus

EventBus is a standalone AWS emulator and agent development harness that
supplements LocalStack workflows. Its purpose is a shorter verification/eval
loop: run application scenarios, inspect evidence, assert outcomes and iterate.
Start with [README](README.md), [Agent workflow](docs/AGENT-HARNESS.md) and
[SES capture](docs/SES.md) and [Messaging](docs/MESSAGING.md).
[STATE.md](STATE.md) and [HANDOFF.md](HANDOFF.md) record current work, not API contracts.
For opt-in retained-suite recovery, read [Retained owner](docs/RETAINED-OWNER.md)
before configuring endpoints or cleaning fixtures.

## Design review

Use [the Go review questions](docs/PPA.md) for changes to behavior or ownership.
Name the caller's job, the risk, the owner, what can be deleted and the cost per operation.

## Ownership and contracts

- Native AWS fields/defaults, resource settings and protocol/state behavior belong
  to their service core. Per-client Cognito settings are core configuration.
- Put local recipe/file loading, deterministic overrides and agent-only controls
  in named `dev_*.go` adapters or the existing harness owners. Compose typed core
  ports in `app`; fixtures must not create separate authentication/delivery rules.
- Use [issue triage](docs/ISSUE-TRIAGE.md) for priority/dependencies. Keep authorizer
  and integration payload formats independent; unsupported AWS behavior stays a
  core capability gap. It is not a dev feature merely because execution is local.

- This repository owns the emulator, generic fixture formats and SDK tests.
  Apps own SDK configuration, seeds, resource names, provisioning and consumers.
- Preserve supported AWS wire behavior and startup flags. The README lists
  coverage and limits; source and tests are authoritative.
- [Architecture](docs/ARCHITECTURE.md) maps package ownership and test placement.
  `internal/app` constructs and closes resources; `internal/server` only routes
  through consumer-owned interfaces. Service packages own stores and operations.
- `internal/messaging` owns the shared registry and separate SQS/SNS engines;
  adapters use typed operations, SNS fanout uses SendQueueMessage, LambdaDelivery
  and FirehoseDelivery ports. SNS owns bounded admission retries, FIFO lanes and
  HTTP/S envelopes/policy. App supplies explicit fixture transport; other external
  delivery uses JSONL capture. SQS and SNS handles use `internal/registration`.
  Release the registry before waiting for a handle. Retire it and remove its
  indexes together. See [resource ownership](docs/ARCHITECTURE.md#resource-ownership).
- `internal/eventsource` owns native SQS mappings through queue and function ports;
  batch/concurrency limits are enforced by joined workers; successful
  execution and its confirmed completion boundary permit native ACK of eligible
  records. The mapping owns filter compilation and batch response validation.
  Messaging owns filtered removal and windowed byte admission before invocation.
  Fresh execution joins the process; opt-in warm execution joins the managed
  response/log boundary and retains a separately leased worker until retirement.
  Messaging accepts a
  current, unexpired receipt or proven prior settlement of that original receipt;
  stale HTTP delete success alone is insufficient. SQS owns leases,
  FIFO and redrive; Lambda owns execution. Close mappings before the runtime.
- `internal/consumer` owns dev recipes, process execution and recipe settlement
  through QueueBroker. It does not implement native event-source mappings.
- `internal/sqsevent` owns SQS Lambda wire types and encoded batches; messaging
  owns exact byte admission and detached receive snapshots. Native mappings reuse
  the admitted payload; keep queue state private.
- `internal/cognito` owns lifecycle, SRP and persisted challenge decisions; its
  TriggerInvoker port receives an application-owned runner from `internal/app`.
  `prepareDelivery` in `notifications.go` is the only sender of codes and
  invitations, and picks the pool's EmailSender or the capture. A sign-in code
  lives in its challenge session; do not store it by user.
- `internal/kms` answers Decrypt for what EventBus itself encrypted. It is not a
  KMS emulator; `app` joins it to the trigger runner.
- `internal/cognitotrigger` owns configured events, strict responses, admission
  and deadlines through its Execution port. `app` composes a private Lambda
  runtime instance; Lambda owns fresh/warm Node execution and child cleanup.
  Apps own handler policy and dependencies. Private triggers have no Invoke route.
  Selected trigger source reload uses the named Cognito dev port and Lambda's
  existing generation retirement; it never resets Cognito state or drains peers.
- `internal/gateway` owns native REQUEST/SigV4 authentication and HTTP/Lambda
  proxy contracts. `iam.go` verifies original requests; `iam_signing.go` parses
  signing metadata. `iam_credentials.go` owns immutable identity/permission
  generations and expiry fences; `invoke_policy*.go` owns shared native matching
  for IAM and REQUEST. `dev_iam.go` binds local credential/policy fixtures; the
  CLI's named dev adapter reloads bindings on SIGHUP. Preserve wire component
  boundaries through routing,
  policy identity and HTTP mapping. Applications own REQUEST handlers and
  integration mappings; no consuming application package/store is imported.
- `internal/lambda` owns Invoke, language execution and child lifetime. Warm
  execution and idle retention have independent bounded budgets; saturation
  uses native throttling, with already-admitted Events kept by the async owner.
  Opt-in completion loss belongs in named `dev_async_completion_loss*.go`
  adapters and a separate dev HTTP port; it selects one existing event/attempt,
  preserves real handler effects and uses native retry policy.
  One-shot worker death belongs in named `dev_worker_crash*.go` adapters;
  runner launch/result ownership synchronizes exact existing request/attempt
  selection. Reuse localexec termination/joins and native retry/ACK owners.
  Public controls never expose private Cognito invocations.
  Native async configuration is snapshotted at acceptance. Lambda owns terminal
  destination records and keeps the lease through delivery; app composes target
  adapters. App handlers own their logs separately from function results.
- `internal/events` owns native default-bus rate rules, scheduled-event identity,
  target input transformation and recurring/admission lifetimes. It consumes a
  narrow Lambda admission port; app binds the existing async delivery adapter.
  Scheduler resources remain separate. Dev source fencing pauses unclaimed fires
  without rewriting native rule state; accepted retries retain their source lease.
- Live public warm-budget tuning is a named Lambda dev port. The existing warm
  pool alone publishes limits and joins excess idle retirement; public routing
  never exposes or tunes private Cognito budgets.
- Optional [SQS delivery evidence](docs/EVENT-SOURCES.md#correlated-delivery-evidence)
  and [private Lambda diagnostics](docs/LAMBDA.md#private-invocation-diagnostics)
  use actual native request IDs and joined lifetimes. Diagnostics owns all/failures
  retention after joins; snapshot buffering stays with the existing Python session.
  Keep diagnostics private;
  runtime success is not business success and uncertainty never attests completion.
- Final-process disposable shutdown belongs in named `dev_shutdown.go` /
  `dev_async_shutdown.go` adapters. App applies the policy before retained joins;
  existing Lambda, Scheduler and Events owners settle and join their own work.
  App configuration owns final drain budgets; `dev_async_drain.go` projects
  bounded native retry metadata before permanent abort. Final timeout fails;
  resumable retained controls preserve accepted work and remain separate.
- Shared mechanics have one owner: `devcapture` for bounded synchronous JSONL
  group commit (every successful owned-file append awaits its covering Sync),
  `localexec` for process groups/descendants and capped output, `awsprotocol`
  for wire mechanics.
  Services keep schemas, admission, result policies and native validation.
- `internal/devquiescence` owns the development retained-owner fence, live counts
  and source leases/generations; `devactivity` supplies optional typed ports.
  Services own native execution, mapped-message custody and reversible drain hooks;
  app composes listeners/profile/declared cleanup, gateway leases root ingress.
  Require safe held proof before cleanup and explicitly re-quiesce after declared
  cleanup before fixture assertions/resume. Preserve callback peers and sentinels;
  no unrelated concurrent suite/callback caller is supported. Keep auth/payloads
  native and actual application cleanup external.
- Optional [gateway continuations](docs/GATEWAY.md#trusted-http-continuations)
  use a separate exclusively trusted loopback listener; keep suite roots public,
  native auth intact and callback JWKS available through accepted-work joins.
  Headers cannot turn public requests into descendants.
- `internal/ses` owns native configuration sets/destinations, event selection,
  mail correlation, capture, MIME and both sending adapters. Native tracking
  overrides/current destination selection stay in core; optional
  `dev_tracking*.go` owns local views/pixels, sharing the existing bounded
  correlation lifetime. App connects its
  EventPublisher port to SNS; explicit local outcomes stay in `dev_outcomes.go`.
- Preserve SES JSONL schema/version and exact request/binary capture. A send
  succeeds only after capture; closure follows HTTP drain.
- Do not reset a developer identity database or interrupt an application stack.
  Tests own their state paths, listeners and resources.

## Verify and finish

Run scoped Go tests, then race/vet checks appropriate to the change.
[README](README.md#verify-and-build-releases) lists commands;
[SDK verification](tests/sdk/README.md) explains the frozen Python/JavaScript lanes.
Opt-in Firehose integration tests require an explicitly owned loopback RustFS
endpoint or an explicitly selected VersityGW executable; see docs/FIREHOSE.md.

On SSD, wrap builds with `ssd-dev run --purpose build -- <command>` and tests
with `ssd-dev operation --purpose test -- <command>`. Save complete output
before filtering it. Run Python through `uv run`.

Preserve unrelated changes. Commit, push and publish only when authorized.
Release artifacts come from `scripts/build-release.sh` and are excluded from
Git. Stop owned processes and remove temporary probes/environments when done.
Update STATE/HANDOFF when work materially changes; keep each under 80 lines.
