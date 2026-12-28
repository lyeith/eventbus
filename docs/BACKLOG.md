# Backlog

## Completed ticket scope

Tickets #2–#23 and recorded ownership-review findings have
accepted implementations with race, SDK and native delivery evidence.
[Issue triage](ISSUE-TRIAGE.md) records bounded scope, owners and dependencies.
The service guides state supported contracts and remaining capability limits.

Wire protocols/request IDs now have a shared owner with service-selected media
versions/namespaces/budgets. SSM snapshots/hierarchies/versioning and Firehose
batch validation/delivery ownership are corrected. Consumer execution policy is
consolidated; Cognito no longer exports its raw SQL connection in production.
These findings are implementation work, not deferred dev conveniences.

## Completed: retained-suite ownership recovery

[#17](https://github.com/lyeith/eventbus/issues/17) adds the opt-in development
[retained-owner contract](RETAINED-OWNER.md): fence suite sources, join accepted
native callback/retry work, permit exact fixture cleanup while held and resume.
The process must have one exclusive operator; sentinel fixtures may coexist,
but unrelated active callback callers may not. Timeout/incomplete evidence
retains dirty state. No automatic reset or application cleanup is included.
[HANDOFF](../HANDOFF.md) records the combined race and real SDK acceptance.
The completed native #2–#16 scope remains separate.

## Released in v0.8.0: full retained application owners

[#18](https://github.com/lyeith/eventbus/issues/18) extends the [retained profile](RETAINED-OWNER.md)
to native mapping custody, Scheduler, Cognito runners, Firehose and shared gateway
root leases. Declared RequestResponse cleanup keeps sources fenced and requires
another explicit join before fixture assertions/resume. Native resources are
paused/reused, not recreated; auth settings and payloads stay unchanged.
Applications own cleanup effects.
Implemented in commit `973e5f1`, with app and native SDK/RustFS race acceptance.
Released in [v0.8.0](https://github.com/lyeith/eventbus/releases/tag/v0.8.0); [HANDOFF](../HANDOFF.md) records verification.
Actual consuming-application cleanup acceptance belongs in that application's tests.

## Released in v0.8.0: handler-issued SQS deletion and mapping ACK

[#20](https://github.com/lyeith/eventbus/issues/20) corrects mapping completion after
native handler deletion, using queue-owned proof of actual original-receipt
settlement. Whole-batch execution/join and stale-lease safety remain unchanged;
see [Messaging](MESSAGING.md#native-mapping-receipt-settlement). Native SDK acceptance
passed, including mixed batch-five settlement, FIFO, durable SQLite effects and
real queue recreation. Released in [v0.8.0](https://github.com/lyeith/eventbus/releases/tag/v0.8.0); [HANDOFF](../HANDOFF.md) records
verification.

## Released in v0.8.0: native delivery evidence and diagnostics

[#21](https://github.com/lyeith/eventbus/issues/21) adds [correlated SQS delivery](EVENT-SOURCES.md#correlated-delivery-evidence);
[#22](https://github.com/lyeith/eventbus/issues/22) retains [private Lambda diagnostics](LAMBDA.md#private-invocation-diagnostics).
The actual SDK normal/race and tagged vet lane passed: HTTP producer/native
consumer lineage, manual deletion followed by blocked child work, same-mapping
second suite, retries/timeouts, sentinels and caught business failures with
successful runtime terminals. Release v0.8.0 and final verification
are recorded in [HANDOFF](../HANDOFF.md).

## Released in v0.8.0: raw SES configuration-set header

[#23](https://github.com/lyeith/eventbus/issues/23) fixes native header-only
`SendRawEmail` selection/validation, API precedence and truthful effective
capture while preserving original MIME submission. See [SES](SES.md#raw-configuration-set-selection).
Focused protocol, full SES race/vet and unchanged SDK proofs passed; released in [v0.8.0](https://github.com/lyeith/eventbus/releases/tag/v0.8.0); [HANDOFF](../HANDOFF.md)
records acceptance.

## Released: retained gateway HTTP continuations

[#24](https://github.com/lyeith/eventbus/issues/24) adds optional exclusively trusted
private gateway ingress for registered handlers and declared cleanup. Public
roots stay fenced; native routing/auth and real JWT checks remain intact.
Generation-bound leases count work through handler return and shutdown joins.
See [Gateway](GATEWAY.md#trusted-http-continuations); [HANDOFF](../HANDOFF.md)
records final acceptance and cleanup. Released in [v0.9.0](https://github.com/lyeith/eventbus/releases/tag/v0.9.0).

## Low priority: remaining SES APIs

SES captures all nine sending operations and now supports six v1 configuration-set/destination operations with SNS event publishing. Remaining non-sending APIs are low priority; preserve AWS wire contracts and state transitions. The remaining operation families include:

- [SES v1 actions](https://docs.aws.amazon.com/ses/latest/APIReference/API_Operations.html): identities and verification, templates/rendering, remaining configuration-set operations/tracking, account/quota/statistics, receiving rules/filters/policies.
- [SES v2 actions](https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_Operations.html): identities/certificates/policies, templates/rendering, configuration and account settings, contacts/lists/suppression, tags, dedicated IPs, deliverability/metrics/insights, import/export jobs, multi-region endpoints, tenants/resources/reputation.

For remaining APIs, `--ses-config` supplies sending prerequisites. Its configuration-set names seed the mutable native registry.
Fixture configuration is a development convenience, not an AWS operation.
Native duplicate `{{ses:openTracker}}` rejection remains a sending validation
gap; the local view renders a single pixel without claiming that validation.
Advanced stored-template Handlebars rendering is also low priority; captures
retain the source request and template data, with an optional simple rendering
view. SMTP and SES Mail Manager are separate interfaces and are not in the
current HTTP sending scope.

## Local SQS mapping and SNS delivery scope

The native SQS mapping contract includes Create/Get/List/Update/Delete, tags,
filters, batching windows, wider batches, local provisioned settings and partial
batch responses. SNS includes local admission retries and DLQ routing, and both
HTTP/S delivery and confirmation for selected loopback endpoints. Lambda async
configuration supports native destination records. See
[Mappings](EVENT-SOURCES.md), [Messaging](MESSAGING.md) and
[Async invocation configuration](LAMBDA.md#native-asynchronous-invocation-configuration).

AWS-managed autoscaling, CloudWatch metrics, IAM/KMS enforcement, cross-account
delivery, managed notification signing, and external provider behavior remain
outside the local coverage scope.

## Remaining SQS and SNS behavior

All 23 SQS and 42 SNS actions are routed. The remaining gaps below affect
applications testing against those actions locally.

| Area | Remaining behavior |
| --- | --- |
| SQS FIFO receives | AWS prefers filling a batch from one group before taking a second group's records. Interleaved local sends can lock several groups in one batch while another consumer has no work. [AWS FIFO delivery logic](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-understanding-logic.html) |
| SQS DLQ redrive | Older records returned from visibility can move after newer records. AWS redrive starts with the oldest records. [AWS DLQ redrive](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html) |
| SQS Lambda mappings | Local workers lack failure and throttle-specific backoff. AWS reduces polling concurrency after errors, with a polling exception when `ReportBatchItemFailures` is enabled. [AWS Lambda error handling](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html) |
| SNS to SQS | Local SNS delivery applies the destination's configurable `MaximumMessageSize`. AWS applies the SNS topic limit and the SQS service limit. Local topic attributes also expose the default size when AWS would omit it. [AWS SNS payload limits](https://docs.aws.amazon.com/sns/latest/dg/large-message-payloads.html) |
| SNS to Firehose | Firehose admission throttles go directly to failure handling in EventBus. AWS retries those throttles on the customer-managed delivery schedule. [AWS SNS delivery retries](https://docs.aws.amazon.com/sns/latest/dg/sns-message-delivery-retries.html) |
| SNS envelope and replay | Wrapped SQS notifications omit `UnsubscribeURL`, and FIFO archive replays are synchronous locally. AWS exposes asynchronous replay progress. [AWS SQS notification envelope](https://docs.aws.amazon.com/sns/latest/dg/sns-sqs-as-subscriber.html), [AWS FIFO replay](https://docs.aws.amazon.com/sns/latest/dg/message-archiving-and-replay-subscriber.html) |

Mapping requests with `MetricsConfig` or `KMSKeyArn` currently fail field
validation. Applications that share AWS provisioning definitions may need those
fields to round-trip locally even with managed telemetry and encryption out of
scope. [AWS mapping fields](https://docs.aws.amazon.com/lambda/latest/api/API_CreateEventSourceMapping.html)

## Separate gateway and Lambda work

Request gateway contracts are covered in GATEWAY.md. API Gateway management/deployment
APIs and TOKEN/Cognito/JWT authorizers are separate features. HTTP API REQUEST
authorizers, local header/query-SigV4 AWS_IAM identities, Lambda proxy 1.0/2.0 and Lambda
Event invocation are implemented in the bounded request/runtime scope.
Effective Invoke policies, credential expiry and atomic local rotation are
implemented. IAM/STS issuance and SCP/role-trust/boundary resolution remain
separate service scope. REST SigV4a is an expansion (AWS HTTP APIs exclude it).
Unsigned/AWS-chunked signing, long execute-api presign lifetimes and policy
dialect bounds remain qualified in the gateway guide. Exact encoded-separator routing
and noncanonical direct-URL signing forms still lack live AWS comparison.
Warm Python/Node reuse and read-only registered GetFunction metadata are implemented; other Lambda management/provisioning APIs remain separate work.
