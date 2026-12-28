import assert from "node:assert/strict";
import {
  AdminGetUserCommand, ConfirmForgotPasswordCommand, ConfirmSignUpCommand, CreateUserPoolClientCommand, CreateUserPoolCommand,
  DescribeUserPoolCommand, ForgotPasswordCommand, InitiateAuthCommand, RespondToAuthChallengeCommand, SignUpCommand,
} from "@aws-sdk/client-cognito-identity-provider";
import { expectError, parameters, poolID, secretHash, send, verifyTokens } from "./common.mjs";

function assertAMR(result, method) {
  for (const token of [result.IdToken, result.AccessToken]) {
    assert.deepEqual(JSON.parse(Buffer.from(token.split(".")[1], "base64url")).amr, [method]);
  }
}
async function mail(source) {
  const response = await fetch(process.env.MAILBOX_URL, { signal: AbortSignal.timeout(20000) });
  const letter = await response.json();
  assert.equal(letter.source, `CustomEmailSender_${source}`);
  assert.equal(letter.type, "customEmailSenderRequestV1");
  assert.deepEqual(letter.context, { "userpool-id": poolID });
  assert.match(letter.code, /^\d{6}$/);
  return letter;
}

// The native settings exist on CreateUserPool too; the seeded pool has them
// because its ID must be known to the sender's configuration.
const created = await send(new CreateUserPoolCommand({ PoolName: "native", Policies: { SignInPolicy: { AllowedFirstAuthFactors: ["PASSWORD", "EMAIL_OTP"] } } }));
const described = await send(new DescribeUserPoolCommand({ UserPoolId: created.UserPool.Id }));
assert.deepEqual(described.UserPool.Policies.SignInPolicy.AllowedFirstAuthFactors, ["PASSWORD", "EMAIL_OTP"]);

const { UserPoolClient } = await send(new CreateUserPoolClientCommand({
  UserPoolId: poolID, ClientName: "backend", GenerateSecret: true, PreventUserExistenceErrors: "ENABLED",
  ExplicitAuthFlows: ["ALLOW_USER_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
}));
const email = "person@example.test", username = "person", password = "Initial-Pass1";
const state = { clientID: UserPoolClient.ClientId, secret: UserPoolClient.ClientSecret, email, username };
const ClientId = state.clientID, SecretHash = secretHash(state.secret, username, ClientId);
const initiate = (name, values) => send(new InitiateAuthCommand({ ClientId, AuthFlow: "USER_AUTH", AuthParameters: parameters(state, name, values) }));
const respond = (ChallengeName, name, Session, values, attempt) => send(new RespondToAuthChallengeCommand({
  ClientId, ChallengeName, Session, ChallengeResponses: parameters(state, name, values), ClientMetadata: { attempt },
}));

const signup = await send(new SignUpCommand({ ClientId, SecretHash, Username: username, Password: password, UserAttributes: [{ Name: "email", Value: email }], ClientMetadata: { attempt: "sign-up" } }));
state.sub = signup.UserSub;
let letter = await mail("SignUp");
assert.deepEqual([letter.to, letter.metadata, letter.client], [email, { attempt: "sign-up" }, ClientId]);
await send(new ConfirmSignUpCommand({ ClientId, SecretHash, Username: username, ConfirmationCode: letter.code }));

const choice = await initiate(username);
assert.equal(choice.ChallengeName, "SELECT_CHALLENGE");
assert(choice.AvailableChallenges.includes("EMAIL_OTP"));
const challenge = await respond("SELECT_CHALLENGE", username, choice.Session, { ANSWER: "EMAIL_OTP" }, "reference-7");
assert.equal(challenge.ChallengeName, "EMAIL_OTP");
assert.deepEqual(challenge.ChallengeParameters, { CODE_DELIVERY_DELIVERY_MEDIUM: "EMAIL", CODE_DELIVERY_DESTINATION: "p***@e***" });
letter = await mail("Authentication");
assert.deepEqual([letter.to, letter.metadata], [email, { attempt: "reference-7" }]);
const wrong = letter.code.replace(/^./, digit => String((Number(digit) + 1) % 10));
await expectError(() => respond("EMAIL_OTP", username, challenge.Session, { EMAIL_OTP_CODE: wrong }, "x"), "CodeMismatchException");
const signedIn = (await respond("EMAIL_OTP", username, challenge.Session, { EMAIL_OTP_CODE: letter.code }, "x")).AuthenticationResult;
await verifyTokens(signedIn, state);
assertAMR(signedIn, "email_otp");
await expectError(() => respond("EMAIL_OTP", username, challenge.Session, { EMAIL_OTP_CODE: letter.code }, "x"), "NotAuthorizedException");

const byPassword = await initiate(username, { PREFERRED_CHALLENGE: "PASSWORD", PASSWORD: password });
assertAMR(byPassword.AuthenticationResult, "pwd");

const stranger = await initiate("nobody@example.test", { PREFERRED_CHALLENGE: "EMAIL_OTP" });
assert.equal(stranger.ChallengeName, "EMAIL_OTP");
await expectError(() => respond("EMAIL_OTP", "nobody@example.test", stranger.Session, { EMAIL_OTP_CODE: "000000" }, "x"), "CodeMismatchException");

// The next letter is the recovery one: the stranger was sent none.
await send(new ForgotPasswordCommand({ ClientId, SecretHash, Username: username, ClientMetadata: { attempt: "forgot" } }));
letter = await mail("ForgotPassword");
assert.deepEqual(letter.metadata, { attempt: "forgot" });
await send(new ConfirmForgotPasswordCommand({ ClientId, SecretHash, Username: username, ConfirmationCode: letter.code, Password: "Changed-Pass2" }));
assert.equal((await send(new AdminGetUserCommand({ UserPoolId: poolID, Username: username }))).UserStatus, "CONFIRMED");
console.log("PASS");
