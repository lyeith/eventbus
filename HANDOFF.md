# Handoff

## 2026-12-29 [v0.28.2](https://github.com/lyeith/eventbus/releases/tag/v0.28.2)

GitHub published [v0.28.1](https://github.com/lyeith/eventbus/releases/tag/v0.28.1)
at 7a92a6d. [CI](https://github.com/lyeith/eventbus/actions/runs/52418989907)
passed. The separate Linux receive proof stays on
`sp3/504-receive-boundary-v014-20261107` (16a7e41).

The [Cognito store](docs/PPA.md#first-sign-in-29-december-2026) now owns password verification.
Use `--cognito-db :memory:` for [disposable users](docs/COGNITO.md#disposable-test-accounts).
Use files for restart and bcrypt coverage. Keep the conditional challenge
insert and the final grant and client check after signing.
[Linux CLI timings](docs/PPA.md#sign-in-measurements) compare the same
storage mode in both builds. Consumers update their own version pins.

Verification covered 28 race-tested packages, both vet configurations,
tagged builds for macOS and Linux, 36 local SDK scenarios and both
Express/Swagger payload versions. No live AWS calls ran.

## v0.28.0 design and verification at [057dccb](https://github.com/lyeith/eventbus/actions/runs/52408278882)
[Resource ownership](docs/ARCHITECTURE.md#resource-ownership) distinguishes
a name lookup, work bound to one registration and already admitted work.
[The review](docs/PPA.md#registration-and-retirement) records the failures,
design choices, guards, limitations and measurements.

- SQS and SNS share owner checks and retirement. Queue transfers check
  both registrations and eligibility while holding the ordered pair.
- Standard SNS publication snapshots routes once, rechecks at capture
  and releases the topic for integrations. FIFO keeps ordered submission.
  Restoration checks current subscription rules. A capture sink must never
  reenter the broker.
- A failed Firehose delete retains the stream until retry. EventBridge rule
  writes recheck cancellation after waiting for the current rule.
- [Messaging](docs/MESSAGING.md) describes fair queues, visibility, lease
  settlement and FIFO replay. [Backlog](docs/BACKLOG.md#remaining-sqs-and-sns-behavior)
  tracks parity gaps. Plans publishers opt in using `MessageGroupId`.
- [The review](docs/PPA.md) also covers Cognito invitation contacts, shared
  SES validation and bulk rendering, and Lambda destination resolution.
- [Gateway and service review](docs/PPA.md#gateway-and-service-ownership-review)
  records the route ordering, escaped path, Lambda envelope and socket
  lifetime fixes. Check existing recipes for unbound or unused path mappings
  before upgrading. Invalid mappings are rejected at startup.
- [Lifecycle](internal/lifecycle/join.go) shares one-shot results and bounded
  waiting. Keep retryable receipt and stream cleanup independent. Lambda
  reload and warm tuning now join retirement through the worker pool.
- Scheduler checks time and token replay again after target validation.
  EventBridge keeps retry input private. SSM bounds history by revision.
- Internal activity and source observers return [a lease](internal/devactivity/ports.go).
  Run HTTP envelopes through it. Use inline release for caller-owned work
  or join when the worker must continue after an interrupted callback.

On 29 December the race suite passed all 28 packages with tests. Default
and tagged vet passed, as did tagged compilation on macOS arm64 and Linux
amd64. All 36 local SDK scenarios passed under the race detector, including
boto3 1.40.61 and 1.39.4 and the recurring EventBridge minute schedule.
Express/Swagger passed through both gateway payload formats. Native RustFS
verified six retained records across a 503, recovery to zero and final drain.
Both CLIs built for all four release targets and all eight checksums matched.
The packaged macOS arm64 pair exercised route precedence, recipe rejection,
SSM version eviction and graceful shutdown on loopback. No live AWS tests
ran. Removed temporary SDK environments, build outputs and storage fixtures.
Logs use host temporary storage.

## Previous releases

- [v0.24.0](https://github.com/lyeith/eventbus/releases/tag/v0.24.0)
  (a86d91b, [CI](https://github.com/lyeith/eventbus/actions/runs/47984341343))
  added managed login OAuth 2.0, OIDC and native relying-party verification.
  `TestConsumerOwnershipFailureFencesAllPollersAndJoinsActualCleanup` once
  exceeded its five-second cleanup wait on a loaded laptop. It passed five
  isolated runs and CI.
- [v0.23.0](https://github.com/lyeith/eventbus/releases/tag/v0.23.0)
  (2a8b22b, [CI](https://github.com/lyeith/eventbus/actions/runs/45557958852))
  added SQS mapping CRUD and tags, filtering, windowed batches, SNS retries,
  HTTP/S confirmations and Lambda async destinations. The release checked
  the packaged Linux CLI, shared S3 transport and all nine public assets.
  [The earlier handoff](https://github.com/lyeith/eventbus/blob/08f2d2b/HANDOFF.md)
  has the release verification details.
