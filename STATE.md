# EventBus state

The working checkout is on the laptop at `/Volumes/Work/davidwong/eventbus-ml`, on `main`.

## [v0.28.2](https://github.com/lyeith/eventbus/releases/tag/v0.28.2)

The store owns [password verification and fixtures](docs/PPA.md#credential-ownership-29-december-2026).
Files retain bcrypt. [Disposable test accounts](docs/COGNITO.md#disposable-test-accounts)
use a verifier private to one in-memory store. Both avoid hashing a random
temporary password that nobody receives. Tokens share one profile, clock
reading and grant. Issuance and challenge creation check the admitted client.
The [Linux measurements](docs/PPA.md#sign-in-measurements) cover the CLI
API, including a batch of 1,000 sign-ins. Consumers still pin their own CLI.

## v0.28.1

[v0.28.1](https://github.com/lyeith/eventbus/releases/tag/v0.28.1) shipped
on 29 December from 7a92a6d. It improves [duplicate account checks,
directory reads and SES capture](docs/PPA.md#plans-next-paths-29-december-2026).
File-backed stores gain email and subject indexes on open. Account writes
recheck the observed pool and SES still waits for synchronous capture.

## v0.28.0

[v0.28.0](https://github.com/lyeith/eventbus/releases/tag/v0.28.0) shipped from 057dccb.

The [29 December review](docs/PPA.md#gateway-and-service-ownership-review)
extended the ownership work to the [gateway](docs/GATEWAY.md), scheduled
targets, SSM and shutdown. Gateway startup rejects unbound or unused path
mappings. The listener keeps escaped path components through HTTP and
Lambda forwarding. Malformed explicit Lambda envelopes return 502.

[Shared cleanup](docs/ARCHITECTURE.md#common-patterns-and-their-owners)
separates one final result from a caller's wait. Lambda reloads and warm
budget updates share worker retirement. EventBridge and Scheduler detach
target inputs before calling integrations. SSM keeps 100 revisions without
copying the history on each overwrite.

The internal [retained observer](docs/RETAINED-OWNER.md#what-the-barrier-joins)
now returns a typed lease. It releases once, including across concurrent
callers. Failed completion is visible to the fixture barrier. The AWS request
and response formats are unchanged by this internal interface migration.

SQS queues and SNS topics use [one registration mechanism](docs/ARCHITECTURE.md#resource-ownership).
Stale handles cannot operate on a replacement. Standard SNS requests select
routes once and release the topic for app callbacks. FIFO retains ordered
admission. A stopping Firehose stream keeps its name through a failed delete.
EventBridge rule creation and updates share the same cancellation check.

Invitation changes check delivery support for every requested medium
before creating an account or replacing its temporary password.

SES changes share template validation and reuse bulk defaults. Lambda
delivery resolves its destination once per attempt. [Measurements](docs/PPA.md#ses-templates-and-lambda-destinations-28-december-2026).

Local consumers now receive their handler budget at lease issuance. Expired
receipts cannot renew or move work. See [the review](docs/PPA.md).

Standard SQS scheduling uses active and recent lease usage. FIFO SNS sends
its group ID only to FIFO SQS. Expiry, attempt replay and queue transfers
use the original delivery identity. [Review and costs](docs/PPA.md#registration-and-retirement).
The messaging guide describes the behavior and the backlog records the remaining
SQS and SNS parity gaps. Plans audit and notification publishers need to opt
in with `MessageGroupId`.

## Local delivery coverage
- SQS mapping Create/Get/List/Update/Delete and tags; filter-based removal,
  partial batch responses, 0–300s batching windows and batches up to 10,000.
  Exact 6 MiB admission, FIFO group bounds, original receipts and mapping/queue
  identity remain owned and joined. Provisioned polling uses fixed local workers.
- SNS admission retries for SQS/Lambda, subscription DLQ, stable IDs and FIFO
  retry order; opt-in loopback HTTP/S confirmation, delivery and effective policy.
- Lambda native async config for function/version/alias, age and retry limits,
  terminal records to local SQS/SNS/Lambda, selected compatible EventBridge, and
  S3 on failure. Owner drain joins accepted deliveries before resource teardown.

The local scope excludes AWS-managed scaling, CloudWatch, IAM/KMS and managed
signatures. HTTP/S endpoints require explicit loopback fixture selection.
EventBridge destinations use an explicitly configured compatible peer.
