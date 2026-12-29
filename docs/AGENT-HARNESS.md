# Agent verification and evaluation workflow

Start with [README](../README.md#start). Use an unused port and state paths
owned by the current project or test run. Keep the process running while the
application and acceptance tests use it; do not reset an existing developer stack.

If the test provisions synthetic users and discards them at shutdown, pass
[`--cognito-db :memory:`](COGNITO.md#disposable-test-accounts) to EventBus.
Keep a file path for restart assertions. The SDK calls stay the same.

The loop is: implement a change, run an app scenario, inspect SDK responses,
captures and app state, assert the expected behavior, then iterate. The app owns
scenario orchestration and evaluation assertions; EventBus supplies the runtime
and evidence.

## Alongside LocalStack

Select endpoints per service using the application's normal SDK configuration:

| Requests | Endpoint owner |
| --- | --- |
| Selected supported auth, event and email APIs | EventBus, e.g. `http://localhost:14100` |
| S3, DynamoDB and other services kept in LocalStack | LocalStack's configured endpoint |
| Services supplied by native local backends | That backend's configured endpoint |

EventBus consumers poll EventBus queues: provision their queues and any SNS-to-SQS pipeline
entirely there. Each system owns its resources and state; unsupported EventBus
operations return errors rather than forwarding to LocalStack.
See [AWS endpoint configuration](https://docs.aws.amazon.com/sdkref/latest/guide/feature-ss-endpoints.html)
and [LocalStack networking](https://docs.localstack.cloud/aws/customization/networking/accessing-endpoint-url/)
for client and container addressing. [Validated S3 notifications](S3-NOTIFICATIONS.md)
documents the mixed-provider routing needed for real LocalStack uploads to invoke
registered EventBus functions.

For retained-suite interruption/recovery, opt into [Retained owner](RETAINED-OWNER.md).
Its source URL is for suite roots; registered handlers/owned native peers use the
separate trusted callback URL. Fence and join before exact fixture cleanup, then
explicitly join declared cleanup/descendants before fixture assertions and resume.
The profile joins native mappings, Scheduler, EventBridge Rules, Cognito runners
and Firehose without
recreating resources; a retained gateway uses shared root leases. A stopped client
or absent PID is insufficient. Legacy consumers, rotation and message-move tasks
remain outside the profile; see the guide for exact refusals and endpoint settings.

## Connect and seed the app

1. Override the selected AWS SDK clients' endpoints to the EventBus URL.
   Use explicit local credentials (for example `test`/`test`) and region
   `us-east-1`. Keep S3 and DynamoDB endpoints separate.
2. Provision topics, queues, subscriptions, streams, parameters and secrets
   through supported SDK operations, using application-owned names.
3. For deterministic login, copy [cognito_pools.yaml](../examples/cognito_pools.yaml)
   into the app and pass `--cognito-pools /path/to/app/cognito_pools.yaml`.
   Reapplying preserves user IDs and lifecycle state for the same password.
   [Cognito contracts](COGNITO.md) explains identity, temporary passwords and migration.
4. Configure JWT validation with issuer `<issuer-base>/<pool-id>` and JWKS
   `<jwks-base>/<pool-id>/.well-known/jwks.json`. `/health` reports the base URLs;
   append the pool ID. `--jwks-base` defaults to `--issuer-base`.
5. For stored SES templates or strict identity checks, copy
   [ses.yaml](../examples/ses.yaml) and pass `--ses-config <path>`.
   Management APIs do not create these resources yet.

For custom SRP/email MFA, pass `--cognito-triggers <path> --work-dir <app-root>`
with the app-owned Node handlers and declared local SES endpoint/credentials.
[Custom triggers](CUSTOM-TRIGGERS.md) documents the execution contract and
optional separately bounded warm trigger workers.

An SDK endpoint override changes where real SDK requests go. Use the
application's existing SDK and configuration; EventBus does not install client
libraries or configure the application's credentials.

## Native event delivery

Register application functions with `--lambda-functions <recipe>`. Subscribe
SNS topics with `Protocol="lambda"` and the registered local function/alias ARN.
Publish acceptance and `DeliveryAdmission` evidence do not prove execution;
correlate the invocation request ID with Lambda completion evidence and the
application side effect. [Messaging](MESSAGING.md) states filtering/retry limits.

For SQS, create a native mapping through the Lambda SDK. Use filtering, batching
windows or partial batch responses when the application uses those settings.
[Mappings](EVENT-SOURCES.md) shows the supported options and limits.
Mapping ACK waits for successful execution and actual child join; handler-issued
native deletes remain effective independently.
Queue visibility, FIFO and redrive settings govern retries. Delete the mapping
before deleting its queue. Mappings and registered targets belong to one owner;
provision them for each run.

## Dev recipe consumers

Pass `--consumers /path/to/app/consumers.yaml --work-dir /path/to/app`.
A minimal Go consumer configuration is:

```yaml
consumers:
  - name: audit
    type: go
    queue: audit-events
    handler: ./bin/audit-consumer
    env:
      AWS_REGION: us-east-1
```

Create the source queue, its dead-letter queue (DLQ) and SNS subscription
through the SDK. A standard queue named `orders` defaults to `orders-dlq`.
The FIFO equivalent `orders.fifo` defaults to `orders-dlq.fifo`. An explicit
`dead_letter_queue` must be a different valid queue name of the same type.
If the generated name exceeds 80 characters, set a shorter name explicitly.
Without a usable, provisioned DLQ, failed records keep retrying.

Send directly with SQS `SendMessage`/`SendMessageBatch`, or publish through SNS.
`Records` preserve custom/system attributes, checksums, queue ARN and region.
Direct sends and raw SNS subscriptions put the application message in `body`;
otherwise parse the SNS JSON envelope to read its `Message`. Go handlers read this event from stdin. Python handlers use
`type: python` and a dotted `package.module.function`; `uv` runs them in
`--work-dir`. Consumers inherit only a small environment allowlist: supply
SDK endpoints, credentials and app configuration through `env`, even if those
variables are exported in the parent shell.

By default, the consumer takes one record, allows 60 seconds for the handler
and tries the DLQ after five receives. Handlers can return
`{"batchItemFailures":[{"itemIdentifier":"<message-id>"}]}` to retry selected
records. Go handlers write one JSON result to stdout (`{}` accepts the whole
batch); Python handlers return the result object. Send diagnostic logs to stderr.

## Inspect and finish

- Check the AWS listener's `/health` for readiness, then exercise application flows.
  The separate gateway uses `dev_health_path` (default `/health`); select a private
  path when the application owns `/health`. See [Gateway readiness](GATEWAY.md#development-readiness).
  Assert SDK responses, queue/DLQ outcomes and application state.
- Read operational logs on stderr. `--debug` adds dev-recipe consumer diagnostics
  and batch settlement; consumer stdout is the JSON result.
- Opt into `--sqs-delivery-log` with `--lambda-functions` for [native message-to-invocation
  and joined receipt evidence](EVENT-SOURCES.md#correlated-delivery-evidence).
  Match exact producer message IDs and the mapping before asserting completion.
- Select recipe `dev_diagnostics.log_path` for [private native handler diagnostics](LAMBDA.md#private-invocation-diagnostics).
  Set `dev_diagnostics.mode: failures` to retain non-success attempts while
  omitting clean successes; omit `mode` or use `all` to retain every attempt.
  Failed attempts remain available after successful retries. Caught/logged errors
  that return success need `all`, which also retains live Python snapshots.
  Correlate actual request IDs/attempts; runtime success and logs never replace
  application business assertions. Keep these potentially sensitive files private.
  For `not_started`, inspect `admission_error` for a native code/status before
  attributing a gateway 500 to handler execution.
  Inspect `termination_cause` and `elapsed_ms` before attributing a timeout;
  opt into [Python wait snapshots](LAMBDA.md#python-wait-snapshots) before a known
  shorter caller budget when terminal logs cannot locate a wait.
- To test runtime death in real SNS/SQS flows, opt into the [exact-attempt worker crash](LAMBDA.md#one-shot-worker-crash). Select the existing native request ID; inspect joined failure and retry/redelivery evidence before asserting effects.
- For service-to-service HTTP actor checks, configure a gateway
  [AWS_IAM route and local identity](GATEWAY.md#local-iam-caller-authentication),
  sign the actual request with an SDK and assert the Lambda's native IAM context.
  Preserve escaped paths and query bytes; an injected identity header is no proof.
- Read Cognito notification JSONL from `--cognito-log`; native signup, recovery
  and invitation flows expose local codes/passwords there. Use schema and resource
  IDs to correlate requests; [Cognito](COGNITO.md) documents the evidence fields.
- Read SES JSONL from the selected `--ses-log` file. Use `request` and
  `outcome` for assertions; [SES capture](SES.md) explains bulk failures and
  derived email views. Native SES configuration-set SNS Send events correlate
  through `mail.messageId`. For an upstream open action, start with
  [`--ses-tracking`](SES.md#local-email-views-and-tracking-pixels), discover the
  view/pixel by the SDK's MessageId and render/fetch the image over HTTP. Assert
  the resulting native SNS consumer effect against that original ID, including
  older messages after resend. Capture/discovery reads do not mean opened.
  Explicit Open/Bounce controls remain separate local injection.
- For repeated Python/Node calls, opt into [warm workers](LAMBDA.md#warm-workers).
  Reload a selected function explicitly after recipe/source/environment edits.
  [Tune public warm budgets](LAMBDA.md#live-development-budget-tuning) in place
  when changing capacity; SDK-provisioned in-memory resources survive.
  Successful warm invocation evidence covers the handler response/log boundary;
  quiesce the retained owner before treating worker/child cleanup as complete.
- After editing private Cognito handlers, use [selected trigger source reload](CUSTOM-TRIGGERS.md#development-source-reload).
  It refreshes one shared import generation while preserving native identity,
  tokens, pending sessions and unrelated functions.
- Read SNS JSONL from `--sns-log`; [Messaging](MESSAGING.md) documents the versioned
  schema, subscription tokens, sandbox OTPs and external delivery intents.
  Assert the message ID and per-delivery status; capture proves local intent,
  not delivery to a real recipient.
- Stop the owned process with Ctrl-C or SIGTERM. Native SQS mappings cancel/join,
  scheduling/dev consumers stop first;
  accepted rotation and Lambda Event work drain with the AWS listener available.
  HTTP drains before stores/captures close. Set
  [`--shutdown-timeout`](LAMBDA.md#graceful-final-shutdown) at startup to cover
  native retry waits and handlers (default `30s`). Final deadline abort is a
  failed shutdown and loses pending in-memory work; its redacted async summary
  records native IDs/states/retry times before cancellation, not delivery.
  In retained-owner mode, shutdown first joins accepted callback chains with
  peers available and irreversibly disables resume. Use the resumable barrier
  while retaining the process between suites; a `/quiesce` timeout preserves
  accepted work and can be retried before stopping.
  For a disposable stack, select [`--shutdown-policy discard-pending`](LAMBDA.md#disposable-shutdown)
  at startup. Pending Lambda Events and unaccepted Scheduler/EventBridge
  admissions cancel; active attempts still join. Assert `Dev.ShutdownDiscarded`
  cancellation records and the final `canceled_events` count separately from
  handler success. Capture/ownership/deadline failures still fail shutdown.

Keep Cognito's SQLite path, pool/client IDs and issuer stable when continuing
the same app environment. Use fresh owned paths for independent tests.
Provision [native EventBridge rate rules](EVENTBRIDGE.md) through the application's
Events SDK endpoint for recurring Lambda producers; the harness owns Terraform
extraction and resource provisioning. Reprovision in-memory resources after restart. Follow Lambda JSONL terminal
records for asynchronous completion, and Scheduler/rotation redacted operational
logs for target admission/workflow outcomes. HTTP acceptance alone is insufficient. Supply `--s3-endpoint` for
Firehose tests. [S3 delivery credentials](FIREHOSE.md#s3-delivery-credentials)
default to `test`/`testtest123`; select other values with `--s3-access-key`,
`--s3-secret-key` and optional `--s3-session-token`. These are independent of
the consuming SDK's credentials and do not read ambient AWS configuration.

Use the application's tests for end-to-end behavior. When changing EventBus,
follow [AGENTS.md](../AGENTS.md) and [SDK verification](../tests/README.md).


Gateway IAM verification uses original signed/presigned HTTP, never an injected
identity header. Local credential fixtures can carry effective Invoke policies,
expiry and explicit principal facts; test admit and refuse paths. SIGHUP atomically
reloads only those fixtures, including a deny-all empty registry. Work already
admitted retains its native lifetime. See [gateway contracts](GATEWAY.md#local-iam-caller-authentication).

Use the [opt-in AWS observer](../tests/sdk/README.md#optional-live-aws-gateway-observations)
only with explicitly selected existing echo fixtures/profile. Its offline tests
prove request/evidence handling; they do not attest live AWS route normalization.
