# Cognito contracts and agent workflow

EventBus emulates the Cognito user-pool APIs below through ordinary AWS SDK
calls. Use the EventBus endpoint, local credentials and configured region.
Native resource settings persist in SQLite; local fixtures, trigger execution
and notification capture belong to the development harness.

Start a source-built EventBus with a separate evidence file:

```sh
mkdir -p .local
./eventbus --port 14100 --issuer-base http://localhost:14100 \
  --cognito-db "$PWD/.local/cognito.db" \
  --cognito-log "$PWD/.local/cognito.jsonl"
```

For an agent scenario, provision a pool/client, make the SDK request, read the
matching captured code, submit it and assert the API result and user state.
Keep endpoint, issuer, IDs and database stable for restart assertions.
See [SDK verification](../tests/sdk/README.md) for repeatable Python/JavaScript
proofs and [agent workflow](AGENT-HARNESS.md) for application-owned scenarios.

## Disposable test accounts

For synthetic users that live for one process, run EventBus v0.28.2 or later with

```sh
./eventbus --host 127.0.0.1 --port 14100 --cognito-db :memory:
```

Only the exact value `:memory:` selects a [private SQLite database](https://www.sqlite.org/inmemorydb.html)
and a fast password check. The store generates a random key at open and
a fresh salt for each password. It checks the salted HMAC-SHA256 tag with
[`hmac.Equal`](https://pkg.go.dev/crypto/hmac#Equal). Use synthetic passwords
only. The API still checks the supplied password, account state, policy and
MFA. SRP, challenge expiry, token signing and revocation use the same code
as a file-backed store.

Closing the store loses its pools, clients, accounts, signing keys and
challenges. Recreate them or reapply seeds for the next run. Configured
capture files have their own lifetime and can contain codes or temporary
passwords. For restart tests use a database file. All file paths, including
the default `/tmp/cognito-dev.db`, keep bcrypt and existing credentials.
See [first sign-in measurements](PPA.md#sign-in-measurements).

## Operation coverage

| Operations | Implemented behavior |
| --- | --- |
| CreateUserPool, DescribeUserPool, DeleteUserPool | Generated identity, schema, password/sign-in/workflow settings and persisted metadata |
| CreateUserPoolClient, DescribeUserPoolClient, DeleteUserPoolClient | Client identity/secret, auth flows, attribute permissions, token/challenge lifetimes and managed-login OAuth settings |
| ListUserPools, ListUserPoolClients | Read-only scoped summaries, empty inventories and authenticated pagination; client lists omit secrets |
| AdminCreateUser, AdminSetUserPassword | Temporary/permanent password, SUPPRESS, RESEND and captured invitations |
| AdminGetUser, ListUsers | Attributes, enabled/status/timestamps; email `=`/`^=` filters, pagination, disabled users |
| AdminDisableUser, AdminEnableUser, AdminDeleteUser | Account lifecycle and grant invalidation |
| SignUp, ConfirmSignUp, AdminConfirmSignUp, ResendConfirmationCode | Self-signup policy, required attributes and confirmation |
| ForgotPassword, ConfirmForgotPassword | Verified recovery destination, captured code and password reset |
| GetUser, UpdateUserAttributes, AdminUpdateUserAttributes | Client-aware reads/writes and atomic attribute batches |
| GetUserAttributeVerificationCode, VerifyUserAttribute | Email/phone verification with captured codes |
| InitiateAuth, AdminInitiateAuth | Password, refresh, USER_SRP_AUTH, SRP-backed CUSTOM_AUTH and [USER_AUTH](#choice-based-sign-in-and-emailed-codes) |
| RespondToAuthChallenge, AdminRespondToAuthChallenge | SELECT_CHALLENGE, PASSWORD, PASSWORD_SRP, EMAIL_OTP, PASSWORD_VERIFIER, CUSTOM_CHALLENGE, NEW_PASSWORD_REQUIRED and software TOTP; legacy fixture SMS MFA |
| ChangePassword | Authorized password replacement with existing grants preserved |
| AssociateSoftwareToken, VerifySoftwareToken, SetUserMFAPreference, AdminSetUserMFAPreference | Software TOTP enrollment and preferences |
| GlobalSignOut, AdminUserGlobalSignOut, RevokeToken | Cognito-side grant revocation |
| `/<pool-id>/.well-known/jwks.json` | Persisted RSA keys for signed tokens; unknown pools return 404 |
| `/<pool-id>/.well-known/openid-configuration` | OIDC discovery for the pool issuer; unknown pools return 404 |
| `/oauth2/authorize`, `/login`, `/oauth2/token`, `/oauth2/userInfo`, `/oauth2/revoke`, `/logout` | Managed login: authorization code grant with PKCE S256, refresh grant, userInfo, revocation and sign-out redirects; see [Managed login](#managed-login-oauth-20-and-oidc) |

Unknown operations return `InvalidAction`; optional settings are limited to
the supported subset below.

## Pool and client inventory

[ListUserPools](https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_ListUserPools.html)
requires `MaxResults` from 1 to 60.
[ListUserPoolClients](https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_ListUserPoolClients.html)
requires `UserPoolId`; `MaxResults` is optional, defaults to 60 and accepts 1–60.
Both return empty arrays for empty inventories. Missing client-list pools return
`ResourceNotFoundException`; invalid requests or tokens return
`InvalidParameterException`.

Pool summaries include supported identity, name, status, configuration and stable
creation/modification timestamps. Client summaries contain only `ClientId`,
`ClientName` and `UserPoolId`; they never expose secrets. Use Describe for the
supported detailed metadata.

All three list APIs share Cognito's authenticated cursor owner. Inventory is
ordered by persisted ID and uses live keysets: unchanged inventories traverse
without duplicates or omissions; insertions behind a cursor belong to a new
scan. Tokens bind the operation, store, page size and relevant query/pool
incarnation. They survive restart of the same store and reject tampering,
cross-instance/cross-pool use or delete/recreate of a selected pool. Continue
with the same request parameters.

Upgrade note: older unsigned `ListUsers` pagination tokens are rejected. Restart
that scan after upgrading; existing identities, metadata and authentication state
remain persisted.

## Native configuration

Provision with AWS member names. Describe operations retain supported settings,
names, timestamps and client secrets across restart. Pool IDs include the
configured region; ARNs retain the resource's region/account and appropriate
AWS partition.

| Resource settings | Behavior/default |
| --- | --- |
| UsernameAttributes / AliasAttributes | Email only, mutually exclusive; omitted means canonical username sign-in |
| UsernameConfiguration.CaseSensitive | Defaults true; false normalizes sign-in identities |
| Policies.PasswordPolicy | Defaults: minimum 8, uppercase/lowercase/numbers/symbols required, temporary password lifetime 7 days |
| Policies.SignInPolicy.AllowedFirstAuthFactors | `PASSWORD` and `EMAIL_OTP`; `SMS_OTP` and `WEB_AUTHN` are refused |
| Schema | Standard defaults plus declared custom/developer attributes; constraints enforced |
| AutoVerifiedAttributes | Email and/or phone; omitted sends no signup confirmation code |
| AdminCreateUserConfig.AllowAdminCreateUserOnly | Defaults false; true refuses SignUp |
| AccountRecoverySetting.RecoveryMechanisms | Prioritized verified_email/verified_phone_number, or sole admin_only; omitted tries verified phone then email |
| GenerateSecret / ClientSecret | Generated secret or supplied valid secret; mutually exclusive |
| ExplicitAuthFlows | Defaults ALLOW_REFRESH_TOKEN_AUTH, ALLOW_USER_SRP_AUTH, ALLOW_CUSTOM_AUTH |
| PreventUserExistenceErrors | `LEGACY` (default) or `ENABLED`; see [Unknown users](#unknown-users) |
| AuthSessionValidity | Challenge lifetime 3–15 minutes; defaults 3 |
| ReadAttributes / WriteAttributes | Client attribute permissions described below |
| AccessTokenValidity / IdTokenValidity / RefreshTokenValidity / TokenValidityUnits | Persisted independent token lifetimes described below |

Enable `ALLOW_USER_PASSWORD_AUTH` for direct password authentication and
`ALLOW_ADMIN_USER_PASSWORD_AUTH` for admin password authentication. Supported
legacy flow names cannot be mixed with `ALLOW_*` names. `ALLOW_USER_AUTH` enables
choice-based sign-in; no client has it without asking. Sign-in rules cannot change after users exist.

Username, email and `sub` are separate: `sub` is the durable identity; an email
alias signs in only after verification. Email-as-username pools generate a
canonical Username equal to `sub`. Admin lookup accepts the pool-scoped canonical
username/sub and configured aliases; ListUsers email search does not change
identity or enable email sign-in. Passwords accept up to 256 non-whitespace
characters. The store derives both a direct password verifier and an SRP
verifier without storing plaintext in the account.

For a case-insensitive pool the store normalizes email on both assignment
and lookup. Account creation rejects an existing identity after request
validation and checks ownership again in the transaction. A change to the
observed pool settings during credential preparation rejects the write
with `ResourceNotFoundException`. Reload the pool before retrying.

A directory page includes profiles and attributes from one SQLite snapshot.
A later page can reflect changes made since the previous request. The first
open of an older database creates indexes for case-insensitive email and
pool-scoped subject order. Existing identities and pagination keys remain
in place. See [measured costs](PPA.md#measured-costs).

### Schema and permissions

Schema supports String/Number/Boolean/DateTime, string/numeric bounds,
mutable/immutable fields and required standard attributes. DateTime
values use RFC3339. Custom/developer attributes cannot be required. Use
`custom:<name>` or `dev:<name>` in user data; undeclared attributes are rejected.
`sub` is generated and immutable. Only administrators can write verification
flags or developer attributes.

Omitted client permissions grant standard attributes; custom/developer access
must be explicit. An empty list grants no optional access. `sub` remains readable,
and required non-developer attributes remain writable. `oidc:profile` expands to
standard profile attributes. Read restrictions apply to GetUser and ID-token
attributes; admin APIs retain the complete view. Native access tokens contain
protocol claims rather than profile attributes and use
`aws.cognito.signin.user.admin` for user APIs. User attributes cannot replace
signed protocol claims.

SignUp enforces required values and client write permissions. AdminCreateUser
may omit required values; NEW_PASSWORD_REQUIRED reports missing
`userAttributes.<name>` values and completes attributes, password and session
consumption atomically. Already-valued required attributes cannot be replaced
in that challenge. Admin updates can fill mutable omissions incrementally. Attribute
batches reject forbidden/immutable writes and required deletions before changing
state. Blank optional values delete attributes; changing/deleting a contact
invalidates its verification and old destination codes.

### Token lifetimes

| Token | Native default | Supported duration |
| --- | --- | --- |
| Access | 1 hour | 5 minutes–1 day |
| ID | 1 hour | 5 minutes–1 day |
| Refresh | 30 days | 1 hour–3,650 days |

Each TokenValidityUnits member accepts seconds/minutes/hours/days. Omitted units
are hours for access/ID and days for refresh; refresh validity 0 uses 30 days.
A unit-only selection preserves the default duration when representable;
otherwise supply an explicit numeric value. Each token set uses one account
snapshot and issue time. Before returning it, EventBus checks the admitted
client settings, account revision and grant revocation together.
REFRESH_TOKEN_AUTH returns new access/ID tokens while
preserving the original refresh token and its expiry; it does not rotate or
extend that token.

## Confirmation, recovery and captured messages

SignUp creates UNCONFIRMED users. With an available auto-verified contact, it
captures a confirmation code; if both contacts qualify, phone is selected first.
ConfirmSignUp confirms the user and verifies that contact. Without auto-verification,
use AdminConfirmSignUp; administrative confirmation does not invent verification.
ForgotPassword uses a verified contact selected by recovery priority;
`admin_only` or no eligible verified contact refuses self-service recovery.

AdminCreateUser normally creates FORCE_CHANGE_PASSWORD users. NEW_PASSWORD_REQUIRED
or AdminSetUserPassword(Permanent=true) confirms them. Permanent=false starts
another temporary-password cycle. RESEND replaces the temporary password while
retaining username/sub, creation time, attributes and enabled state.

SUPPRESS sends no invitation. A supplied TemporaryPassword still works.
If it is omitted in a password-only pool, the user stays in FORCE_CHANGE_PASSWORD
with a unique SRP verifier and the usual PASSWORD and PASSWORD_SRP choices.
The store skips the direct hash for the random password nobody receives.
Set a password, use RESEND or complete eligible recovery before signing in.
Pools that allow [EMAIL_OTP](#choice-based-sign-in-and-emailed-codes) instead
create a CONFIRMED passwordless user when given an email and SUPPRESS.

For delivery, DesiredDeliveryMediums selects EMAIL/SMS, defaulting to SMS.
The corresponding contact is required. EventBus checks every selected medium
before creating the account or replacing a password. A custom email sender
covers EMAIL only. SMS still requires a notification sink. A failure during
actual delivery can occur after the account change.

Native Cognito messages use the typed NotificationSink port, with local
[dev_notifications.go](../internal/cognito/dev_notifications.go) JSONL capture.
`--cognito-log` defaults to `-` (stdout); use a file to keep agent evidence separate
from process logs. Records append across restart and have discriminator
`eventbus.cognito.notification.v1`:

```json
{"schema_version":"eventbus.cognito.notification.v1","operation":"SignUp","pool_id":"us-east-1_example","client_id":"exampleclient","username":"stable-user","user_sub":"durable-sub","destination":"invitee@example.test","delivery_medium":"EMAIL","attribute_name":"email","purpose":"signup","code":"012345","timestamp":"2026-10-07T00:00:00Z"}
```

Match `operation`, `pool_id`, `username`/`user_sub` and `purpose` to the scenario.
The API returns a masked CodeDeliveryDetails destination; capture retains the
full destination and `code` or `temporary_password` for agent verification.
Purposes are signup, recovery, attribute:email, attribute:phone_number,
invitation and signin. The built-in capture sends no email or SMS.
Application-owned custom challenge mail sent through SES appears in [SES capture](SES.md).

Signup/attribute codes last 24 hours; recovery codes last 1 hour. Codes are
single-use and bind user, destination and account revision; reissue replaces
that purpose's code. Five incorrect attempts block that code until reissue.
SQLite stores salted code digests; plaintext codes live in capture evidence.
Capture failure returns CodeDeliveryFailureException. An admitted user/attribute
mutation can remain after delivery fails, so inspect state before retrying.
A concurrent account/contact change may leave an obsolete captured intent while
the API refuses issuance; capture alone does not prove successful admission.

A pool with a [custom email sender](CUSTOM-TRIGGERS.md#custom-email-sender)
sends all its email through that handler. Only SMS reaches the capture.
For verification and recovery, the database transaction covers admission to
the sender. A refusal preserves the previous code. The handler runs
asynchronously and can fail after admission, in which case the new code
remains in effect. Check the server warning and request another code.
Sign-in stores a separate challenge before delivery for each request.

## Choice-based sign-in and emailed codes

A client with `ALLOW_USER_AUTH` starts InitiateAuth or [AdminInitiateAuth](https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_AdminInitiateAuth.html) with `AuthFlow: USER_AUTH`
([selection](https://docs.aws.amazon.com/cognito/latest/developerguide/authentication-flows-selection-sdk.html),
[methods](https://docs.aws.amazon.com/cognito/latest/developerguide/amazon-cognito-user-pools-authentication-flow-methods.html)).
`AuthParameters` are `USERNAME`, `SECRET_HASH` for a confidential client,
optionally `PREFERRED_CHALLENGE`, and `PASSWORD` or `SRP_A` for those choices.

1. Without an available preference the answer is `SELECT_CHALLENGE` with
   `AvailableChallenges` and a `Session`.
2. Answer with `ChallengeName: SELECT_CHALLENGE` and `ANSWER: EMAIL_OTP`. The
   result is an `EMAIL_OTP` challenge with a new `Session`, the medium and the
   masked destination. `ANSWER: PASSWORD` or `PASSWORD_SRP`, or either as the
   `ChallengeName`, continues with the password.
3. Answer `EMAIL_OTP` with `EMAIL_OTP_CODE`. The result carries tokens.

Every response repeats `USERNAME`, the submitted name or the canonical
Username, and its `SECRET_HASH`. A password choice is always available to a user
who has a password. An emailed code is offered when the pool allows `EMAIL_OTP`
and the user is CONFIRMED or UNCONFIRMED, has an email address, and has no active
MFA preference. A correct code verifies the address and confirms an UNCONFIRMED
user.

A code has six digits, kept as a string with its leading zeros. It is stored,
digested, in the challenge session that sent it and nowhere else, so it cannot
answer another challenge, client or person. It lives as long as that session:
`AuthSessionValidity`, 3 to 15 minutes, 3 by default. It is dead once used, and
when the address or the account's grants change.

| Answer | Error |
| --- | --- |
| Wrong code | `CodeMismatchException`; the fifth wrong answer ends the session |
| Right code after five wrong ones, a used session, another client or username | `NotAuthorizedException` |
| Expired session or changed address | `ExpiredCodeException` |

A pool that allows `EMAIL_OTP` also accepts accounts without a password: SignUp
without `Password` but with an email address, and AdminCreateUser without
`TemporaryPassword`, which creates a CONFIRMED user
([passwordless](https://docs.aws.amazon.com/cognito/latest/developerguide/amazon-cognito-user-pools-authentication-flow-methods.html)).

Not documented by AWS, and decided here:

- The number of wrong codes, and that a session survives them.
- FORCE_CHANGE_PASSWORD and RESET_REQUIRED users are offered no emailed code.
- AdminCreateUser without `TemporaryPassword` in such a pool needs
  `MessageAction=SUPPRESS`, because the invitation such a user gets is not described.

AvailableChallenges lists every available factor in a fixed order.
EventBus does not implement [immediate sign-in after confirmation](https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_InitiateAuth.html).
Both initiation APIs ignore a top-level `Session` and start a new flow.
`ACCESS_TOKEN`, `TARGET_ACR_VALUES` and `MAX_AGE` in AuthParameters return
`InvalidParameterException`.

### Unknown users

With `PreventUserExistenceErrors: ENABLED`, a user who does not exist or is
disabled is answered as [AWS describes](https://docs.aws.amazon.com/cognito/latest/developerguide/cognito-user-pool-managing-errors.html):

| Request | Answer |
| --- | --- |
| USER_AUTH | A challenge the pool allows; no code is sent and no answer completes it |
| Password | `NotAuthorizedException`, "Incorrect username or password." |
| ForgotPassword, ResendConfirmationCode | Simulated `CodeDeliveryDetails`; also for a user without a verified recovery address |
| ConfirmForgotPassword, ConfirmSignUp | `CodeMismatchException` |

With `LEGACY` these return `UserNotFoundException`. SignUp returns
`UsernameExistsException` for a taken username in both. Differences: AWS picks a random challenge
for USER_AUTH, and simulates the first SRP step, which EventBus refuses with
`NotAuthorizedException`. Response times are not equalized.

### Authentication methods in tokens

For compatibility with v0.26.0, only clients with `ALLOW_USER_AUTH` get
`amr` on new sign-ins. This differs from [Cognito's AMR behavior](https://docs.aws.amazon.com/cognito/latest/developerguide/cognito-user-pools-step-up-authentication.html).
Enabling the flow adds the claim to access and ID tokens for the methods
below, including managed login. Update exact claim comparisons before
enabling it. Refresh preserves the original grant's methods.

| Sign-in | `amr` |
| --- | --- |
| Password, SRP, new password | `["pwd"]` |
| Emailed code | `["email_otp"]` |
| Password and authenticator app | `["pwd","otp","mfa"]` |
| Password and the fixture SMS code | `["pwd","sms","mfa"]` |

Tokens from custom authentication have no `amr`, because AWS does not document its
value. Neither do tokens refreshed from a sign-in made before this
version. The `acr` claim is not emulated.

## Development fixtures and custom auth

Native behavior is the default. Select `--cognito-profile legacy-fixtures`
explicitly for retained local consumers. This permits local PoolId/ClientId and
flat PasswordPolicy extensions, fixture policy spellings, and digit-only
software/SMS MFA only for non-native fixture clients. Native clients remain
strict even in that process. Snake-case policy members and RequireDigits also
require an explicit fixture PoolId; generated native pools keep native member
validation. Legacy fixture pools skip invitation delivery.
Non-native fixture clients with omitted read permissions retain their complete
attribute view. Custom auth always requires enrolled TOTP when software MFA is
used.

[dev_seed.go](../internal/cognito/dev_seed.go) loads `--cognito-pools` YAML into
the same store. Seeds may supply username, enabled, sign_in, totp_secret and
attributes. Omitted username preserves legacy email-as-username fixtures.
Unchanged seed passwords preserve identity/lifecycle state; changed passwords
replace credentials. A bcrypt-only legacy row needs its plaintext seed reapplied
or password set once to establish an SRP verifier; keep the identity database.
Legacy clients without explicit policy use process `--access-token-ttl` /
`--refresh-token-ttl` (defaults 1 hour / 24 hours). YAML client
access_token_validity, id_token_validity, refresh_token_validity and
token_validity_units override those defaults and persist. Pools also take
allowed_first_auth_factors and auto_verified_attributes, and clients
explicit_auth_flows, auth_session_validity and prevent_user_existence_errors,
with the values of the native settings. Omitted settings retain stored values.
An empty list clears auto_verified_attributes or explicit_auth_flows.
allowed_first_auth_factors requires at least one entry. Token validity units
use access_token, id_token and refresh_token.

Configure application-owned Node Define/Create/Verify handlers through
[custom trigger configuration](CUSTOM-TRIGGERS.md), with ALLOW_CUSTOM_AUTH.
CUSTOM_AUTH requires SRP_A → PASSWORD_VERIFIER, any enrolled software MFA,
then CUSTOM_CHALLENGE. Sessions are single-use and bind pool/client/user/revision.
Private parameters/history persist in SQLite; public parameters reach the
client. RespondToAuthChallenge ClientMetadata reaches
handlers; initiation ClientMetadata does not. Secret clients hash the submitted
login on initiation, canonical Username on challenge responses, and canonical
Username (or sub in email-only pools) on refresh.

Disabling, admin password reset, recovery reset or global sign-out invalidates
old emulator grants/challenges. Re-enabling never restores them. Self-service
ChangePassword preserves grants. Offline JWT consumers validate signature/expiry
without current Cognito account/revocation state. Signing keys, users, settings
and codes persist across restart.

## Managed login (OAuth 2.0 and OIDC)

EventBus serves the Cognito managed-login endpoints so an OIDC relying party
(for example a backend-for-frontend using go-oidc and x/oauth2) runs unchanged
against a local pool. Discovery is at `<issuer-base>/<pool-id>/.well-known/openid-configuration`;
its `issuer` is `<issuer-base>/<pool-id>`, the issuer every token carries.

Enable a client with the CreateUserPoolClient members
`AllowedOAuthFlowsUserPoolClient: true`, `AllowedOAuthFlows: ["code"]`,
`AllowedOAuthScopes` (`openid`, `email`, `phone`, `profile`,
`aws.cognito.signin.user.admin`), `CallbackURLs`, optional `LogoutURLs` and
`DefaultRedirectURI`, and `SupportedIdentityProviders: ["COGNITO"]`.
DescribeUserPoolClient returns them. Validation follows the API reference:
URLs are absolute without fragments, HTTPS except `http://localhost`/loopback,
app schemes allowed; the default redirect must be a callback URL; enabling
OAuth needs flows and scopes (`InvalidOAuthFlowException`); the code flow needs
a callback URL; unknown scopes return `ScopeDoesNotExistException`. Without the
flag the settings are stored but the endpoints refuse the client. Seed clients
take the same settings in an `oauth:` block (see
[examples/cognito_pools.yaml](../examples/cognito_pools.yaml)); with the block,
the flag defaults to true and identity providers to `[COGNITO]`, and omitting
it on reapplication keeps the stored settings.

| Endpoint | Behavior |
| --- | --- |
| `GET /oauth2/authorize` | Validates `client_id`, `redirect_uri` (exact match; registered loopback HTTP callbacks accept any port), `response_type=code`, `scope`, PKCE (`S256` only) and federation parameters, then redirects to `/login` with the same query. An unknown client or unregistered redirect shows a 400 page; other errors redirect with `error` (`invalid_request`, `unauthorized_client`, `invalid_scope`) and `state`. Reserved scopes the client lacks are ignored; omitted scope means all client scopes. |
| `GET/POST /login` | Local sign-in form ([dev_managed_login.go](../internal/cognito/dev_managed_login.go)); `login_hint` pre-fills the username. The password check is the one `USER_PASSWORD_AUTH` uses, so disabled, unconfirmed and reset-required users get its messages. Success redirects to `redirect_uri` with `code` and `state`. |
| `POST /oauth2/token` | `authorization_code` and `refresh_token` grants; `client_secret_basic`, `client_secret_post`, or `client_id` alone for clients without a secret. Codes are single-use, last five minutes and bind client, redirect URI, scope, nonce, PKCE challenge and account revision. Returns access, ID (with `openid`) and refresh (code grant only) tokens with `expires_in`; the ID token carries `nonce`, `aud`, `token_use=id` and boolean `email_verified`. Errors are 400 JSON: `invalid_request`, `invalid_client`, `invalid_grant`, `unauthorized_client` (`invalid_redirect`), `unsupported_grant_type`. |
| `GET/POST /oauth2/userInfo` | Bearer access token with the `openid` scope; returns the attributes the client may read, selected by `profile`/`email`/`phone`, with string verification flags. Bad requests return 400 and bad tokens 401 with `WWW-Authenticate`. API-issued access tokens (no `openid`) are refused, as in Cognito. |
| `POST /oauth2/revoke` | Revokes a refresh token and its access tokens; shares one implementation with RevokeToken. Unknown or revoked tokens return 200; access/ID tokens return `unsupported_token_type`; bad client authentication returns 401 `invalid_client`. |
| `GET /logout` | `client_id` with a registered `logout_uri` redirects there; the `redirect_uri`/`response_type` form returns to sign-in. Tokens stay valid, as in Cognito. |

Deviations and gaps:

- No user pool domain. Cognito serves these endpoints on a prefix or custom
  domain; EventBus serves them for every pool at `--issuer-base`, and
  CreateUserPoolDomain is unsupported. Point the relying party at discovery.
- No managed-login session cookie: every authorization shows the form,
  `prompt=none` returns `login_required`, and `/logout` only redirects.
- The form presents no challenges. A user who must set a new password or
  answer software MFA gets an explicit error naming the challenge; complete it
  through the API first.
- Federation is not emulated. `identity_provider` other than `COGNITO`,
  `idp_identifier`, and SupportedIdentityProviders other than `COGNITO` are
  rejected rather than ignored. The `resource` parameter is rejected.
- Only the `code` flow: `response_type=token` and `implicit` /
  `client_credentials` flows are refused (`unauthorized_client` or
  InvalidParameterException), and discovery advertises `["code"]`.
- No branding, localization (`lang`), passkeys, or sign-in by emailed code: the
  form takes a password. The API has [emailed codes](#choice-based-sign-in-and-emailed-codes).
  `acr_values`, `max_age` and `lang` are ignored.

AWS references: [authorize](https://docs.aws.amazon.com/cognito/latest/developerguide/authorization-endpoint.html),
[login](https://docs.aws.amazon.com/cognito/latest/developerguide/login-endpoint.html),
[token](https://docs.aws.amazon.com/cognito/latest/developerguide/token-endpoint.html),
[userInfo](https://docs.aws.amazon.com/cognito/latest/developerguide/userinfo-endpoint.html),
[revoke](https://docs.aws.amazon.com/cognito/latest/developerguide/revocation-endpoint.html),
[logout](https://docs.aws.amazon.com/cognito/latest/developerguide/logout-endpoint.html),
[PKCE](https://docs.aws.amazon.com/cognito/latest/developerguide/using-pkce-in-authorization-code.html),
[domains](https://docs.aws.amazon.com/cognito/latest/developerguide/cognito-user-pools-assign-domain.html),
[ID token](https://docs.aws.amazon.com/cognito/latest/developerguide/amazon-cognito-user-pools-using-the-id-token.html).

## Explicit limits

Selected unsupported non-default provisioning settings return
InvalidParameterException before mutation: OAuth flows other than `code`,
identity providers other than `COGNITO`,
analytics/threat protection, device, passkey and SMS-code sign-in,
AWS LambdaConfig ARNs, native email/SMS delivery configuration or message/link
templates, pool MFA configuration other than OFF, custom invitation templates,
non-default deprecated UnusedAccountValidityDays, refresh-token rotation
and disabling token revocation. Workflow
Session, ForceAliasCreation, risk/analytics input and pre-signup ValidationData
are also rejected. ClientMetadata reaches configured triggers only.

Repeated wrong passwords do not lock a user out. AWS
[locks sign-in](https://docs.aws.amazon.com/cognito/latest/developerguide/authentication-flow-things-to-know.html) for one second after
five failures and doubles that up to about 15 minutes.

UpdateUserPool/UpdateUserPoolClient, user pool domains, IAM enforcement, cloud delivery and other
unlisted APIs remain unsupported. These contracts describe the tested local
subset; SDK proofs are not cloud parity comparisons.

AWS references: [pool settings](https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_CreateUserPool.html),
[client settings](https://docs.aws.amazon.com/cognito-user-identity-pools/latest/APIReference/API_CreateUserPoolClient.html),
[signup/confirmation](https://docs.aws.amazon.com/cognito/latest/developerguide/signing-up-users-in-your-app.html),
[password recovery](https://docs.aws.amazon.com/cognito/latest/developerguide/managing-users-passwords.html).
