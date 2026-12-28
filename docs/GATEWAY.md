# API gateway

`eventbus-gateway` is a separate request gateway executable in this repository.
It calls authorizers and Lambda integrations through AWS Lambda Invoke HTTP,
including EventBus's [Go, Python and Node runtime](LAMBDA.md). Applications own
routes, authorizers and mappings. No application identity store or policy is
imported by the gateway.

```sh
go build -o eventbus-gateway ./cmd/gateway
./eventbus-gateway -config gateway.yaml -port 14180
curl -fsS http://localhost:14180/.eventbus/ready
```

`-host 127.0.0.1` listens on that address only; the default is every address.
`-port 0` binds a free port. Once its listeners are bound, the gateway logs a
JSON `EventBus gateway ready` line whose `port` and
`retained_owner_continuation_port` fields hold the bound ports (0 when off); see
[Start](../README.md#start).

## Local recipe

```yaml
port: 14180
region: us-east-1
account_id: "000000000000"
api_id: local
stage: $default
base_path: /local
dev_health_path: /.eventbus/ready
authorizers:
  app:
    type: REQUEST
    payload_format_version: "2.0"
    enable_simple_responses: true
    invoke_url: http://localhost:14100/2015-03-31/functions/authorize:local/invocations
    ttl: 0
    identity_sources: [$request.header.Authorization]
    timeout: 10s
routes:
  - path: /api/{proxy+}
    method: ANY
    authorizer: app
    integration:
      type: AWS_PROXY
      payload_format_version: "1.0"
      invoke_url: http://localhost:14100/2015-03-31/functions/application:local/invocations
      timeout: 10s
      remove_headers: [Authorization, Cookie]
```

Call `/local/api/...`. `base_path` is an optional local API mapping; matching
strips it. Format 1.0 preserves the original path; 2.0 rawPath omits the mapping.
Exact routes, named parameters and terminal greedy parameters are supported.

Trailing slashes match literally: `/docs` and `/docs/` are distinct routes with
independent authorization and integrations. For Swagger UI, configure public
GET routes `/docs`, `/docs/` and `/docs/{proxy+}` to the same Lambda. The slash is
retained in native events under the API mapping rules above; incoming paths are
not cleaned or redirected. A greedy parameter still requires a nonempty child
path, so `/docs/{proxy+}` alone does not match `/docs/`. Dot segments and empty
interior segments remain invalid, and greedy parameters must be terminal.
Full matches precede greedy matches, followed by `$default`. Static segments
precede named parameters within each class. For paths of equal specificity,
an exact method wins over `ANY` regardless of declaration order. For example,
`ANY /books/new` beats `GET /books/{id}` for `GET /books/new`, and
`GET /books/{id}` beats `ANY /books/{name}` for `GET /books/42`.
The [AWS route reference](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-develop-routes.html)
defines this precedence but does not specify trailing-slash equivalence. Literal
slash matching is covered locally; a live AWS parity result is not claimed.

### Escaped path components

Routing splits the wire path at literal slashes, then decodes each component
once. `/items/example%2Fhistory` can match `/items/{id}` with
`id: "example/history"`; it cannot select `/items/example/history`.
`%5C` stays component data and `%252F` becomes a literal `%2F` without
a second decode. Spaces/Unicode and escaped spelling reach the native event;
2.0 `rawPath` excludes only the configured API mapping.

Mapping prefixes also match original component boundaries: `/edge%2Fv1`
cannot select `base_path: /edge/v1`. REQUEST policy ARNs keep separators,
percent signs and wildcard characters inside a component escaped, so a policy
for a neighboring literal route cannot authorize its encoded lookalike.
Malformed escapes, framing/control bytes, dot components and interior empty
components still fail before invocation. Readiness uses the same boundary rule.

HTTP_PROXY substitutions retain raw path-capture provenance, including renamed
and greedy captures. Captured text cannot become another template placeholder.
Explicit recipe-owned mappings keep their existing multi-segment behavior.
The listener and upstream URI retain encoded separators even beside raw
Unicode or braces. An escaped placeholder such as `%7Bid%7D` in a recipe
binds the same way as `{id}`.
Original query bytes pass through when no recipe query override is selected.

AWS documents [decoded backend parameters and route precedence](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-develop-routes.html)
and [rawPath/API mapping behavior](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-develop-integrations-lambda.html).
Those references do not specify encoded-separator route normalization.
Component-preserving matching is verified locally. AWS-maintained HTTP v2
fixtures also preserve escaped slash/percent spelling in `requestContext.http.path`;
that field and its authorizer identity source share one protected decode.
Live AWS normalization parity remains unverified. Applications still own
their component-boundary decisions.

A native `$default` route is expressed as `route_key: $default`, `method: ANY`
and `path: /{proxy+}`. This is a fallback with no path captures. It cannot
supply `method.request.path.proxy`. The `$default` stage is independent.

Authorizer and integration formats are independent. Omitting authorizer
`payload_format_version` preserves the existing REST REQUEST event. Selecting
`1.0` or `2.0` chooses the corresponding HTTP API authorizer contract. Integrations
select `AWS_PROXY` with explicit `1.0`/`2.0`, or existing `HTTP_PROXY` with `uri`.
The Invoke URL resolves registered function names/ARNs and aliases.

## Development readiness

`dev_health_path` defaults to `/health`; choose `/.eventbus/ready` when the
application owns `/health`. It is an absolute listener path, independent of
`base_path`. GET there returns `{"status":"healthy","service":"eventbus-gateway"}`
without calling an authorizer or integration. This is an unauthenticated harness
endpoint on the same listener. Applications own public ingress rules and must
block the selected management path there. Queries do not change readiness matching; other
methods and trailing slashes follow application routing. Closed gateways return
503, and all requests pass canonical path validation before readiness matching.

Startup rejects readiness collisions with GET/ANY literal or non-greedy parameter
routes, after applying the API mapping. For example, readiness `/local/health`
conflicts with application `/health` under `base_path: /local`. Greedy routes
(including prefixed `{proxy+}` routes) and `$default` retain the selected GET
readiness path as an explicit reservation. Select a deeper readiness path if a
parameter route such as `/{id}` overlaps the default.

With readiness at `/.eventbus/ready`, application GET `/health` uses its real
REQUEST authorizer and integration, including through a protected `$default`.
No harness prefix is added: AWS_PROXY 1.0 receives its original `path` and 2.0 its
original `rawPath`, subject only to the documented API mapping above.

## Retained-owner ingress

For an exclusively owned [retained application suite](RETAINED-OWNER.md), start
EventBus first and add this gateway recipe setting:

```yaml
retained_owner_control_url: http://127.0.0.1:14100/__eventbus/dev/retained-owner
# Optional private application HTTP continuation listener:
retained_owner_continuation_port: 14181
```

`--retained-owner-control-url` provides the same optional CLI override.
In the recipe above, change **both** authorizer and AWS_PROXY integration Invoke
origins to `http://127.0.0.1:14101`, the owner's advertised `callback_origin`.
Preserve authentication and native payload-format settings. The control URL must
be literal loopback HTTP at the exact control path, without credentials/query/
fragment; `localhost` is not accepted. Startup validates owner identity and every
Invoke origin. HTTP_PROXY integrations and `-frontend-proxy` are rejected because
their external work is outside the joined profile. Local static frontend files
remain supported.

Each root acquires a shared source lease before body read, authorization or Invoke.
Accepted roots and independently admitted callbacks remain joined despite lost
responses; leases do not expire. Refused candidates cannot execute after resume
in a later generation. New roots return 503 while fenced. Immediately after resume,
cache refresh may briefly cause 503; retry with a new request. Keep the gateway and
broker controls/callbacks available during join: reversible `draining`/`held` does
not shut the gateway down. See the retained guide for cleanup/rejoin, dirty
recovery and generation rules.

### Trusted HTTP continuations

`retained_owner_continuation_port` defaults to `0` (off). When selected, it must
be `1..65535`, differ from the public gateway port and have a retained-owner
control URL. `--retained-owner-continuation-port` is the equivalent CLI override.
The command binds a separate listener on `127.0.0.1`; embedded hosts use
`RetainedContinuationHandler()` (nil when disabled). Bind both owned listeners
before serving. Canonical readiness GET keeps its existing unleased behavior.

Keep suite/user requests on the public origin, e.g. `http://127.0.0.1:14180/local`.
Point registered handlers and declared cleanup functions' **existing application
HTTP endpoint settings** at `http://127.0.0.1:14181/local`. This private origin uses
the same routes, REQUEST authorizers and native Lambda Invoke payloads. Protected
routes still require their normal credentials and JWT signature/claim checks;
continuation admission grants no authentication bypass. No caller header can
turn a public root into a continuation.

The private port is trusted and exclusively owned by this process/suite. It has
no causal token or per-suite authorization: unrelated callers must not use it.
Admission counts `http.gateway.continuation` before body read through handler
return, using the same owner/generation and nonexpiring, idempotent lease ledger.
It permits clean `open`, `draining` or `shutdown` only with actual accepted work;
idle `open`/`held`, resuming, stale generations and uncertain ownership refuse admission.
Declared cleanup first creates real accepted work; an idle cleanup transition
alone does not grant a continuation.

Keep the private listener live through owner shutdown until accepted work and
cleanup continuations join. After shutdown is observed, unjoined work or control
loss beyond the bounded join-monitor budget exits with dirty ownership; ordinary
open-state poll failures do not start that shutdown timeout. An owner identity
change fails closed immediately. Lost acknowledgments never prove completion. Configure cold
JWKS fetches at the broker's **native callback** endpoint, not either gateway
origin or the fenced source. If the application derives JWKS from its issuer,
configure the issuer/JWKS binding at that callback origin; preserve the expected
issuer, audience and token-use validation. An explicit JWKS override can retain
a stable expected issuer. See [endpoint setup](RETAINED-OWNER.md#configure-the-owner-and-endpoints).

## Authorization

| Contract | Behavior |
| --- | --- |
| REST/HTTP 1.0 REQUEST | Method ARN, headers/query including repeated values, path/stage parameters and native request context; no body. |
| HTTP 2.0 REQUEST | Route ARN/key, raw path/query, identity array, cookies and HTTP context; no body. |
| REQUEST policy result | Invoke action, string/array actions/resources, wildcards, implicit deny and explicit Deny precedence. |
| Simple result | `isAuthorized` only when 2.0 plus `enable_simple_responses`; structured 2.0 context is retained. |
| Missing/empty selected HTTP API identity | 401 before Invoke, even at TTL zero. |
| Function error `Unauthorized` / valid refusal | 401 / 403. |
| Malformed policy/result or Invoke failure | 500; integration is not called. |

REST/HTTP 1.0 authorizer context is scalar. A 1.0 integration can still receive
structured context from a selected 2.0 authorizer. HTTP 2.0 supports structured context. IAM conditions,
NotAction/NotResource and policy variables fail closed. TTL defaults to 300
seconds; `ttl: 0` bypasses caching. A positive TTL requires identity sources.
Include `$context.routeKey` in HTTP API identities to scope a cache entry by
route; otherwise a cached simple result applies to the same identity across
routes, matching native behavior. Native HTTP identity syntax includes
`$request.header.NAME`, `$request.querystring.NAME`, `$stageVariables.NAME` and supported `$context` fields.
Native HTTP authorizers allow at most ten seconds; integrations at most thirty.
Invoke requests/results are capped at 6 MiB including JSON/base64 overhead.

## Local IAM caller authentication

Set a route's native `authorization_type: AWS_IAM` and bind explicit local
credentials to a caller identity. The gateway verifies the real incoming SigV4
request; the registry is a local fixture, with no IAM/STS provisioning. Native
effective Invoke permissions are supplied by explicit fixture policies.

```yaml
region: us-east-1
account_id: "111111111111"  # API owner
iam_credentials:
  LOCAL_SERVICE:
    secret_access_key: local-only-example-secret
    # session_token: optional-local-session-token
    principal_arn: arn:aws:iam::222222222222:user/service
    account_id: "222222222222"  # authenticated caller
    user_id: AIDAEXAMPLE        # optional; never inferred from the ARN
    caller_id: AIDAEXAMPLE      # optional
routes:
  - path: /{proxy+}
    method: ANY
    route_key: $default
    authorization_type: AWS_IAM
    integration:
      type: AWS_PROXY
      payload_format_version: "2.0"
      invoke_url: http://localhost:14100/2015-03-31/functions/application/invocations
```

Use an ordinary SDK SigV4 signer or presigner with service `execute-api`, the configured
region and these local credentials. Sign the full listener URL, including any
API mapping, original headers and actual body bytes. No identity header/body
field or separate ingress verifier is needed. Principal ARNs must match their
explicit caller account; optional user/caller IDs remain fixture facts.

Header `AWS4-HMAC-SHA256` signing requires signed host and the selected date
header: `x-amz-date` takes precedence, with `Date` (ISO UTC or UTC HTTP-date)
as fallback. Scope must match date/region/`execute-api`. Timestamp freshness is
bounded to five minutes. A configured session token must match and be signed.

Query signing uses `X-Amz-Algorithm/Credential/Date/SignedHeaders/Signature` and
optional `X-Amz-Security-Token`. It shares the same verifier and actual-body hash;
only `X-Amz-Signature` is omitted from its own canonical query. Optional positive
`X-Amz-Expires` may shorten the five-minute bound. Longer execute-api lifetimes
remain unqualified; S3's seven-day behavior is not assumed. Mixed header/query
authentication, duplicate controls and invalid credentials return 403 before
integration. Malformed auth metadata is refused before reading the body.
Body read errors return 400; IAM hashing caps bodies at 10 MiB with 413 on overflow.
AWS_PROXY retains its smaller 6 MiB encoded Invoke budget. IAM HTTP_PROXY reuses
verified bytes; other proxy routes retain streaming.

Native 2.0 exposes `requestContext.authorizer.iam` with `accessKey`, `accountId`,
`userArn` and optional `userId`/`callerId`. Native 1.0 uses
`requestContext.identity.accessKey/accountId/userArn/user/caller`.
The outer `requestContext.accountId` remains the API owner's account.
Only a verified credential lookup supplies identity. Header removal/generated
IDs happen on a separate integration view and cannot change authenticated bytes.

Existing named REQUEST authorizers select CUSTOM when `authorization_type` is
omitted; unnamed routes select NONE. Explicit NONE/CUSTOM/AWS_IAM selections
are validated. IAM cannot also select a REQUEST authorizer. `-no-auth` bypasses
authentication and emits no verified IAM identity. Anonymous and REQUEST routes
never parse IAM credentials.

Query verification percent-decodes/URI-encodes names and values, then sorts
encoded pairs. Literal `+` stays plus, rather than form-decoding to space. Wire
query bytes remain untouched for integration. Frozen botocore Date/query vectors,
the maintained Smithy signer (including literal plus/semicolon/noncanonical
escapes), and Go SDK signed/presigned controls cover this one canonicalization.
Raw-URL botocore signatures can differ; live service acceptance still needs
observation. There is no fallback verifier.

### Effective permissions and credential lifetime

Supply an AWS identity-policy document under a credential's `policy` field.
Explicit policies use implicit deny and explicit Deny precedence, evaluated
against the current component-safe execution ARN with the API owner's account.
For v0.21 fixture compatibility, omitted/null `policy` becomes an explicit local
allow-all Invoke grant; `policy: {Statement: []}` denies all.

```yaml
    policy:
      Version: "2012-10-17"
      Statement:
        - Effect: Allow
          Action: execute-api:Invoke
          Resource: arn:aws:execute-api:us-east-1:111111111111:local/dev/GET/items/allowed
          Condition:
            StringEquals:
              aws:PrincipalAccount: "222222222222"
```

The shared native evaluator owns Action/NotAction, Resource/NotResource,
wildcards, standard condition families/set qualifiers and policy variables.
REQUEST outputs reuse its matching/deny owner while retaining their own parser,
512-character resource limit, simple responses and context/cache contracts.
Malformed, duplicate or unknown native policy elements reject the entire
candidate. Effective Invoke policies do not resolve organization SCPs, role trust,
permission boundaries or account resource policies.

Condition facts come from the verified principal and original ingress:
account/ARN/type/explicit user ID, IAM username, optional `principal_tags`, source
IP, TLS, current time, region, user agent and referer. Optional `issued_at` and
`mfa_present` supply explicit token/MFA fixture facts. Assumed-role fixtures can
supply `policy_principal_arn` (the IAM role ARN for `aws:PrincipalArn`); role
paths are not guessed from STS session ARNs. Unsupplied facts stay absent.
As AWS specifies, ordinary variable/tag wildcard characters affect Resource/
Like matching; fixed escape variables remain literal and Equals stays exact.

Optional RFC3339 `expires_at` is independent of signature freshness. Credentials
must remain current/unexpired after hashing and at authorization admission.
`DevReplaceIAMCredentials` validates and detaches a whole candidate before
atomically publishing it. Removal, expiry and same-key replacement fence pending
old authentications; already-admitted work retains its normal native lifetime.

The CLI's explicit local `SIGHUP` control reloads only IAM credential fixtures
from `--config`. Invalid candidates retain the active generation. Routes,
listeners and integrations keep their existing owners. Overlap old/new keys,
then remove old keys; an empty registry is a valid deny-all generation.
SDK refresh and credential issuance belong to the caller/IAM/STS.

### Remaining qualification

Combined set-qualifier+IfExists operators and non-string-family variables remain
unsupported. ARN condition patterns must have six fields; malformed/lone-star
patterns are rejected pending qualification. Numeric/date/JSON compilation is
bounded (256 numeric characters, exponent ±1024, ISO fractions ≤9 digits,
JSON nesting ≤64).

Unsigned payloads and AWS chunk-signature framing remain rejected: generic/S3
signer support does not establish execute-api acceptance. Ordinary HTTP chunked
transport with an actual payload hash is supported. AWS HTTP APIs do not
officially support SigV4a; REST SigV4a is a separate request expansion.
Live encoded-route/raw-query normalization and longer presign lifetimes remain
unverified. The [opt-in AWS observer](../tests/sdk/README.md#optional-live-aws-gateway-observations)
uses explicitly selected existing echo fixtures and writes private sanitized
evidence; offline passes do not attest live parity.

See [AWS IAM route authorization](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-access-control-iam.html),
[Date fallback](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv-signing-elements.html),
[AWS CRT query canonicalization](https://github.com/awslabs/aws-c-auth/blob/main/source/aws_signing.c),
[AWS HTTP API limitations](https://docs.aws.amazon.com/apigateway/latest/developerguide/api-gateway-known-issues.html)
and [principal-tag variable behavior](https://docs.aws.amazon.com/cognito/latest/developerguide/attributes-for-access-control.html).

## Integration and development controls

AWS_PROXY events include authorizer context, method/path/query/headers/cookies,
path/stage parameters and encoded bodies. Authorizer and integration share one
incoming request ID/time. Responses retain status, repeated headers/cookies and
binary bytes. Only 2.0 applies response inference. FunctionError, malformed or
oversized results produce 502, Invoke failure 500, timeout 504 and oversized
input 413; they never produce a fabricated successful application response.

Format 2.0 treats JSON without the exact `statusCode` key as application
data. In an explicit envelope use the exact spelling of reserved fields.
A case variant, a null header value or a null entry in a header or cookie
list fails with 502 before any application headers are sent. Optional
containers such as `headers` may still be null.

For local execution-capacity failures, optional
[private Lambda diagnostics](LAMBDA.md#private-invocation-diagnostics) identify
the native 429 as `admission_error` on the exact `not_started` request.
Both integration and REQUEST-authorizer rejection keep their existing gateway
500 response; that response does not imply the handler ran.

HTTP_PROXY retains streaming and upgrades. `request_parameters` maps
`integration.request.path/header/querystring.NAME` from
`method.request.path/header/querystring.NAME`, `context.authorizer.NAME`,
`context.requestId`, `stageVariables.NAME` or a single-quoted literal. These
mappings apply to HTTP_PROXY; AWS_PROXY receives its native event instead.

Validation and startup compile the same routes. Every URI path placeholder
needs a route capture or explicit mapping. Every path mapping must name a
placeholder in the destination. Unknown sources, missing bindings, unused
path mappings, dot segments and empty interior segments now fail at startup.
Availability of dynamic values and validity of the expanded path are still
checked on the request.

The API and frontend share the gateway's transfer buffer pool. At most one
cleared 32 KiB buffer is retained when idle. Concurrent transfers use their
own buffers. Close stops new dials, cancels pending dials and joins socket
cleanup once. A later close can retry outstanding retained-owner receipts
without reopening the gateway.

Top-level `remove_headers` edits the REQUEST-authorizer/integration view.
IAM always verifies untouched incoming headers first. Integration
`remove_headers` edits forwarding without mutating shared authorization data.
These fields, file loading, frontend proxy/static hosting and `-no-auth` are
explicit local harness controls. Logs contain route templates and request IDs,
without request bodies, credentials or mapped paths.

API Gateway management/deployment APIs, VTL, TOKEN/Cognito authorizers,
usage plans and WebSocket API management remain outside this request scope.
SIGTERM drains HTTP and closes upgraded connections. Tests use real registered
Go, Python and Node handlers, both payload formats and independent combinations;
application acceptance tests still own actual policy decisions and configuration.

After installing the [frozen JavaScript test dependencies](../tests/sdk/README.md),
run `go test -race -tags sdksmoke ./internal/gateway -run '^TestNativeGatewayUnchangedExpressSwagger$'`
for unchanged Express/Swagger redirect, HTML and asset behavior through Node
Lambda integrations in both formats. The proof also exercises an application-owned
public ingress guard; gateway route authorization does not protect its private
readiness reservation.

AWS: [HTTP authorizers](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-lambda-authorizer.html),
[REST authorizer output](https://docs.aws.amazon.com/apigateway/latest/developerguide/api-gateway-lambda-authorizer-output.html),
[proxy formats](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-develop-integrations-lambda.html).
