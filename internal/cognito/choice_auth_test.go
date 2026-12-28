package cognito

import (
	"errors"
	"fmt"
	"maps"
	"math/big"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

var choiceFactors = map[string]any{"Policies": map[string]any{"SignInPolicy": map[string]any{"AllowedFirstAuthFactors": []string{"PASSWORD", "EMAIL_OTP"}}},
	"AliasAttributes": []string{"email"}}

func newChoiceEnvironment(t *testing.T, client map[string]any) *workflowEnvironment {
	t.Helper()
	settings := map[string]any{"GenerateSecret": true, "ExplicitAuthFlows": []string{"ALLOW_USER_AUTH", "ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"}}
	maps.Copy(settings, client)
	return newWorkflowEnvironment(t, choiceFactors, settings)
}

func (e *workflowEnvironment) withHash(username string, values map[string]string) map[string]string {
	out := map[string]string{"USERNAME": username}
	if e.secret != "" {
		out["SECRET_HASH"] = computeSecretHash(e.secret, username, e.client)
	}
	maps.Copy(out, values)
	return out
}

func (e *workflowEnvironment) choose(t *testing.T, username string, values map[string]string) (int, map[string]any) {
	return postCognito(t, e.server.URL, "InitiateAuth", map[string]any{"ClientId": e.client, "AuthFlow": "USER_AUTH", "AuthParameters": e.withHash(username, values), "ClientMetadata": map[string]string{"from": "InitiateAuth"}})
}

func (e *workflowEnvironment) respond(t *testing.T, name, username string, session any, values map[string]string) (int, map[string]any) {
	return postCognito(t, e.server.URL, "RespondToAuthChallenge", map[string]any{"ClientId": e.client, "ChallengeName": name, "Session": session, "ChallengeResponses": e.withHash(username, values), "ClientMetadata": map[string]string{"attempt": "ref-1"}})
}

func (e *workflowEnvironment) confirmed(t *testing.T, username string) string {
	email := username + "@example.test"
	e.confirm(t, username, e.signup(t, username, email).Code)
	return email
}

// startCode chooses the emailed code and returns its session and the code.
func (e *workflowEnvironment) startCode(t *testing.T, username string) (string, string) {
	t.Helper()
	status, body := e.choose(t, username, map[string]string{"PREFERRED_CHALLENGE": "EMAIL_OTP"})
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, "EMAIL_OTP", body["ChallengeName"])
	return body["Session"].(string), e.capture.last(t).Code
}

func requireRefusal(t *testing.T, code string, status int, body map[string]any) {
	t.Helper()
	require.Equal(t, http.StatusBadRequest, status, body)
	require.Equal(t, code, body["__type"], body)
}

func requireAMR(t *testing.T, body map[string]any, want ...string) map[string]any {
	t.Helper()
	result, ok := body["AuthenticationResult"].(map[string]any)
	require.True(t, ok, body)
	for _, name := range []string{"AccessToken", "IdToken"} {
		requireTokenAMR(t, result[name].(string), want...)
	}
	return result
}

func requireTokenAMR(t *testing.T, token string, want ...string) {
	t.Helper()
	claims := jwt.MapClaims{}
	_, _, err := jwt.NewParser().ParseUnverified(token, claims)
	require.NoError(t, err)
	if len(want) == 0 {
		require.NotContains(t, claims, "amr")
		return
	}
	var got []string
	for _, value := range claims["amr"].([]any) {
		got = append(got, value.(string))
	}
	require.Equal(t, want, got)
}

func TestChoiceSignInByEmailedCode(t *testing.T) {
	env := newChoiceEnvironment(t, map[string]any{"AuthSessionValidity": 5})
	email := env.confirmed(t, "person")
	for _, login := range []string{"person", email} {
		status, body := env.choose(t, login, nil)
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, "SELECT_CHALLENGE", body["ChallengeName"])
		require.ElementsMatch(t, []any{"PASSWORD", "PASSWORD_SRP", "EMAIL_OTP"}, body["AvailableChallenges"])
		selected := body["Session"]
		status, body = env.respond(t, "SELECT_CHALLENGE", login, selected, map[string]string{"ANSWER": "EMAIL_OTP"})
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, "EMAIL_OTP", body["ChallengeName"])
		require.Equal(t, map[string]any{"CODE_DELIVERY_DELIVERY_MEDIUM": "EMAIL", "CODE_DELIVERY_DESTINATION": "p***@e***"}, body["ChallengeParameters"])
		sent := env.capture.last(t)
		require.Equal(t, []string{"RespondToAuthChallenge", "signin", email}, []string{sent.Operation, sent.Purpose, sent.Destination})
		session := body["Session"]

		status, body = env.respond(t, "SELECT_CHALLENGE", login, selected, map[string]string{"ANSWER": "EMAIL_OTP"})
		requireRefusal(t, "NotAuthorizedException", status, body)
		status, body = env.respond(t, "EMAIL_OTP", login, session, map[string]string{"EMAIL_OTP_CODE": sent.Code})
		require.Equal(t, http.StatusOK, status, body)
		requireAMR(t, body, "email_otp")
		status, body = env.respond(t, "EMAIL_OTP", login, session, map[string]string{"EMAIL_OTP_CODE": sent.Code})
		requireRefusal(t, "NotAuthorizedException", status, body)
	}
}

// A code answers its own challenge, client and person, and nothing else.
func TestSignInCodeWorksNowhereElse(t *testing.T) {
	env := newChoiceEnvironment(t, nil)
	env.confirmed(t, "person")
	env.confirmed(t, "other")
	first, firstCode := env.startCode(t, "person")
	second, secondCode := env.startCode(t, "person")
	third, thirdCode := env.startCode(t, "other")
	codes := map[string]string{first: firstCode, second: secondCode, third: thirdCode}
	owner := map[string]string{first: "person", second: "person", third: "other"}
	for session, code := range codes {
		for from, answer := range codes {
			if from != session && answer != code {
				status, body := env.respond(t, "EMAIL_OTP", owner[session], session, map[string]string{"EMAIL_OTP_CODE": answer})
				requireRefusal(t, "CodeMismatchException", status, body)
			}
		}
	}
	status, body := env.respond(t, "EMAIL_OTP", "other", first, map[string]string{"EMAIL_OTP_CODE": firstCode})
	requireRefusal(t, "NotAuthorizedException", status, body)
	for _, challenge := range []string{"SELECT_CHALLENGE", "SOFTWARE_TOKEN_MFA", "SMS_MFA", "NEW_PASSWORD_REQUIRED", "CUSTOM_CHALLENGE", "PASSWORD"} {
		status, body = env.respond(t, challenge, "person", first, map[string]string{"EMAIL_OTP_CODE": firstCode, "ANSWER": "EMAIL_OTP", "SMS_MFA_CODE": firstCode, "SOFTWARE_TOKEN_MFA_CODE": firstCode, "NEW_PASSWORD": "Another1!x", "PASSWORD": "InitialPass1!"})
		requireRefusal(t, "NotAuthorizedException", status, body)
	}
	for action, request := range map[string]map[string]any{
		"ConfirmForgotPassword": {"Password": "Another1!x"}, "ConfirmSignUp": {},
	} {
		maps.Copy(request, env.request("person"))
		request["ConfirmationCode"] = firstCode
		status, body = postCognito(t, env.server.URL, action, request)
		require.Equal(t, http.StatusBadRequest, status, body)
	}
	mine, mySecret := env.client, env.secret
	status, body = postCognito(t, env.server.URL, "CreateUserPoolClient", map[string]any{"UserPoolId": env.pool, "ClientName": "second", "GenerateSecret": true, "ExplicitAuthFlows": []string{"ALLOW_USER_AUTH"}})
	require.Equal(t, http.StatusOK, status, body)
	client := body["UserPoolClient"].(map[string]any)
	env.client, env.secret = client["ClientId"].(string), client["ClientSecret"].(string)
	status, body = env.respond(t, "EMAIL_OTP", "person", first, map[string]string{"EMAIL_OTP_CODE": firstCode})
	requireRefusal(t, "NotAuthorizedException", status, body)

	env.client, env.secret = mine, mySecret
	for session, code := range codes {
		status, body = env.respond(t, "EMAIL_OTP", owner[session], session, map[string]string{"EMAIL_OTP_CODE": code})
		require.Equal(t, http.StatusOK, status, "each code still answers its own challenge: %v", body)
	}
}

func TestSignInCodeAttemptsAndLifetime(t *testing.T) {
	env := newChoiceEnvironment(t, nil)
	env.confirmed(t, "person")
	wrong := func(code string) string { return string('0'+('9'-code[0])%10) + code[1:] }
	session, code := env.startCode(t, "person")
	if wrong(code) == code {
		t.Fatal("test needs a different code")
	}
	for range maxCodeAttempts - 1 {
		status, body := env.respond(t, "EMAIL_OTP", "person", session, map[string]string{"EMAIL_OTP_CODE": wrong(code)})
		requireRefusal(t, "CodeMismatchException", status, body)
	}
	status, body := env.respond(t, "EMAIL_OTP", "person", session, map[string]string{"EMAIL_OTP_CODE": code})
	require.Equal(t, http.StatusOK, status, body)

	session, code = env.startCode(t, "person")
	for range maxCodeAttempts {
		status, body = env.respond(t, "EMAIL_OTP", "person", session, map[string]string{"EMAIL_OTP_CODE": wrong(code)})
		requireRefusal(t, "CodeMismatchException", status, body)
	}
	status, body = env.respond(t, "EMAIL_OTP", "person", session, map[string]string{"EMAIL_OTP_CODE": code})
	requireRefusal(t, "NotAuthorizedException", status, body)

	session, code = env.startCode(t, "person")
	env.clock.Add(int64((3 * time.Minute).Seconds()))
	status, body = env.respond(t, "EMAIL_OTP", "person", session, map[string]string{"EMAIL_OTP_CODE": code})
	requireRefusal(t, "ExpiredCodeException", status, body)
}

func TestSignInCodeFollowsTheAccount(t *testing.T) {
	env := newChoiceEnvironment(t, nil)
	// A correct code confirms the person and verifies the address it went to.
	env.signup(t, "new", "new@example.test")
	session, code := env.startCode(t, "new")
	status, body := env.respond(t, "EMAIL_OTP", "new", session, map[string]string{"EMAIL_OTP_CODE": code})
	require.Equal(t, http.StatusOK, status, body)
	status, body = postCognito(t, env.server.URL, "AdminGetUser", map[string]any{"UserPoolId": env.pool, "Username": "new"})
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "CONFIRMED", body["UserStatus"])
	assertAttribute(t, body["UserAttributes"], "email_verified", "true")

	session, code = env.startCode(t, "new")
	status, body = postCognito(t, env.server.URL, "AdminUpdateUserAttributes", map[string]any{"UserPoolId": env.pool, "Username": "new", "UserAttributes": []map[string]string{{"Name": "email", "Value": "moved@example.test"}}})
	require.Equal(t, http.StatusOK, status, body)
	status, body = env.respond(t, "EMAIL_OTP", "new", session, map[string]string{"EMAIL_OTP_CODE": code})
	require.Equal(t, http.StatusBadRequest, status, "a code for the old address is dead: %v", body)

	// States that keep only their password.
	for state, prepare := range map[string]func(username string){
		"FORCE_CHANGE_PASSWORD": func(username string) {
			status, body := postCognito(t, env.server.URL, "AdminSetUserPassword", map[string]any{"UserPoolId": env.pool, "Username": username, "Password": "Temporary1!", "Permanent": false})
			require.Equal(t, http.StatusOK, status, body)
		},
		"MFA": func(username string) {
			_, err := env.store.db.Exec(`UPDATE users SET mfa_enabled=1,totp_secret='JBSWY3DPEHPK3PXP' WHERE pool_id=? AND username=?`, env.pool, username)
			require.NoError(t, err)
		},
	} {
		username := strings.ToLower(state)
		env.confirmed(t, username)
		prepare(username)
		status, body = env.choose(t, username, map[string]string{"PREFERRED_CHALLENGE": "EMAIL_OTP"})
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, "SELECT_CHALLENGE", body["ChallengeName"], state)
		require.NotContains(t, body["AvailableChallenges"], "EMAIL_OTP", state)
		status, body = env.respond(t, "SELECT_CHALLENGE", username, body["Session"], map[string]string{"ANSWER": "EMAIL_OTP"})
		requireRefusal(t, "InvalidParameterException", status, body)
	}
}

func TestChoiceByPassword(t *testing.T) {
	env := newChoiceEnvironment(t, nil)
	env.confirmed(t, "person")
	password := map[string]string{"PASSWORD": "InitialPass1!"}
	status, body := env.choose(t, "person", map[string]string{"PREFERRED_CHALLENGE": "PASSWORD", "PASSWORD": "InitialPass1!"})
	require.Equal(t, http.StatusOK, status, body)
	requireAMR(t, body, "pwd")
	_, body = env.choose(t, "person", nil)
	status, body = env.respond(t, "PASSWORD", "person", body["Session"], password)
	require.Equal(t, http.StatusOK, status, body)
	requireAMR(t, body, "pwd")
	_, body = env.choose(t, "person", nil)
	status, body = env.respond(t, "SELECT_CHALLENGE", "person", body["Session"], map[string]string{"ANSWER": "PASSWORD", "PASSWORD": "wrong"})
	requireRefusal(t, "NotAuthorizedException", status, body)
	_, body = env.choose(t, "person", nil)
	A := new(big.Int).Exp(big.NewInt(2), big.NewInt(123456789), mustModulus(t))
	status, body = env.respond(t, "PASSWORD_SRP", "person", body["Session"], map[string]string{"SRP_A": A.Text(16)})
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, "PASSWORD_VERIFIER", body["ChallengeName"])
	for _, parameter := range []string{"ACCESS_TOKEN", "TARGET_ACR_VALUES", "MAX_AGE"} {
		status, body = env.choose(t, "person", map[string]string{parameter: "1"})
		requireRefusal(t, "InvalidParameterException", status, body)
	}
}

func mustModulus(t *testing.T) *big.Int {
	t.Helper()
	N, ok := new(big.Int).SetString(srpModulusHex, 16)
	require.True(t, ok)
	return N
}

func TestPreventUserExistenceErrors(t *testing.T) {
	hidden := newChoiceEnvironment(t, map[string]any{"PreventUserExistenceErrors": "ENABLED"})
	legacy := newChoiceEnvironment(t, nil)
	hidden.confirmed(t, "gone")
	status, body := postCognito(t, hidden.server.URL, "AdminDisableUser", map[string]any{"UserPoolId": hidden.pool, "Username": "gone"})
	require.Equal(t, http.StatusOK, status, body)
	sent := hidden.capture.count()
	for _, username := range []string{"nobody@example.test", "nobody", "gone"} {
		status, body = hidden.choose(t, username, map[string]string{"PREFERRED_CHALLENGE": "EMAIL_OTP"})
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, "EMAIL_OTP", body["ChallengeName"])
		require.Contains(t, body["ChallengeParameters"].(map[string]any)["CODE_DELIVERY_DESTINATION"], "***@")
		session := body["Session"]
		for range maxCodeAttempts {
			status, body = hidden.respond(t, "EMAIL_OTP", username, session, map[string]string{"EMAIL_OTP_CODE": "000000"})
			requireRefusal(t, "CodeMismatchException", status, body)
		}
		status, body = hidden.respond(t, "EMAIL_OTP", username, session, map[string]string{"EMAIL_OTP_CODE": "000000"})
		requireRefusal(t, "NotAuthorizedException", status, body)
		_, body = hidden.choose(t, username, nil)
		require.Equal(t, "SELECT_CHALLENGE", body["ChallengeName"])
		status, body = hidden.respond(t, "SELECT_CHALLENGE", username, body["Session"], map[string]string{"ANSWER": "PASSWORD", "PASSWORD": "InitialPass1!"})
		requireRefusal(t, "NotAuthorizedException", status, body)
		require.Equal(t, "Incorrect username or password.", body["message"])

		for _, action := range []string{"ForgotPassword", "ResendConfirmationCode"} {
			status, body = postCognito(t, hidden.server.URL, action, hidden.request(username))
			require.Equal(t, http.StatusOK, status, body)
			require.Equal(t, "EMAIL", body["CodeDeliveryDetails"].(map[string]any)["DeliveryMedium"])
		}
		for action, extra := range map[string]map[string]any{"ConfirmSignUp": {"ConfirmationCode": "000000"}, "ConfirmForgotPassword": {"ConfirmationCode": "000000", "Password": "Another1!x"}} {
			maps.Copy(extra, hidden.request(username))
			status, body = postCognito(t, hidden.server.URL, action, extra)
			requireRefusal(t, "CodeMismatchException", status, body)
		}
	}
	require.Equal(t, sent, hidden.capture.count(), "nobody is written to")
	status, body = legacy.choose(t, "nobody", nil)
	requireRefusal(t, "UserNotFoundException", status, body)
	status, body = postCognito(t, legacy.server.URL, "ForgotPassword", legacy.request("nobody"))
	requireRefusal(t, "UserNotFoundException", status, body)
}

func TestChoiceNeedsPoolAndClient(t *testing.T) {
	env := newWorkflowEnvironment(t, nil, map[string]any{"ExplicitAuthFlows": []string{"ALLOW_USER_AUTH"}})
	env.confirmed(t, "person")
	_, body := env.choose(t, "person", nil)
	require.ElementsMatch(t, []any{"PASSWORD", "PASSWORD_SRP"}, body["AvailableChallenges"], "the pool allows no code")
	plain := newWorkflowEnvironment(t, choiceFactors, nil)
	plain.confirmed(t, "person")
	status, body := plain.choose(t, "person", nil)
	require.Equal(t, http.StatusBadRequest, status, body)
	require.False(t, clientAllowsAuthFlow(&CognitoClient{}, authFlowChoice), "a client without explicit flows never asked for this")
}

func TestPasswordlessAccounts(t *testing.T) {
	env := newChoiceEnvironment(t, nil)
	request := env.request("free")
	request["UserAttributes"] = []map[string]string{{"Name": "email", "Value": "free@example.test"}}
	status, body := postCognito(t, env.server.URL, "SignUp", request)
	require.Equal(t, http.StatusOK, status, body)
	env.confirm(t, "free", env.capture.last(t).Code)
	status, body = postCognito(t, env.server.URL, "AdminCreateUser", map[string]any{"UserPoolId": env.pool, "Username": "made", "MessageAction": "SUPPRESS", "UserAttributes": []map[string]string{{"Name": "email", "Value": "made@example.test"}}})
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, "CONFIRMED", body["User"].(map[string]any)["UserStatus"])
	for _, username := range []string{"free", "made"} {
		_, body = env.choose(t, username, nil)
		require.Equal(t, []any{"EMAIL_OTP"}, body["AvailableChallenges"])
		status, body = postCognito(t, env.server.URL, "InitiateAuth", map[string]any{"ClientId": env.client, "AuthFlow": "USER_PASSWORD_AUTH", "AuthParameters": env.withHash(username, map[string]string{"PASSWORD": "x"})})
		requireRefusal(t, "NotAuthorizedException", status, body)
		session, code := env.startCode(t, username)
		status, body = env.respond(t, "EMAIL_OTP", username, session, map[string]string{"EMAIL_OTP_CODE": code})
		require.Equal(t, http.StatusOK, status, body)
	}
	for _, bad := range []map[string]any{{}, {"UserAttributes": []map[string]string{{"Name": "email", "Value": "x@example.test"}}}} {
		bad["UserPoolId"], bad["Username"] = env.pool, "refused"
		status, body = postCognito(t, env.server.URL, "AdminCreateUser", bad)
		requireRefusal(t, "InvalidParameterException", status, body)
	}
	delete(request, "UserAttributes")
	request["Username"], request["SecretHash"] = "bare", computeSecretHash(env.secret, "bare", env.client)
	status, body = postCognito(t, env.server.URL, "SignUp", request)
	requireRefusal(t, "InvalidPasswordException", status, body)
}

func TestPasswordWithoutChoicePreservesClaims(t *testing.T) {
	env := newWorkflowEnvironment(t, nil, nil)
	env.confirmed(t, "person")
	status, body := postCognito(t, env.server.URL, "InitiateAuth", map[string]any{"ClientId": env.client, "AuthFlow": "USER_PASSWORD_AUTH", "AuthParameters": env.withHash("person", map[string]string{"PASSWORD": "InitialPass1!"})})
	require.Equal(t, http.StatusOK, status, body)
	result := requireAMR(t, body)
	requireTokenAMR(t, result["RefreshToken"].(string))
}

// Choice-enabled clients keep the original methods on refresh.
func TestAMR(t *testing.T) {
	env := newChoiceEnvironment(t, nil)
	env.confirmed(t, "person")
	signIn := func() (int, map[string]any) {
		return postCognito(t, env.server.URL, "InitiateAuth", map[string]any{"ClientId": env.client, "AuthFlow": "USER_PASSWORD_AUTH", "AuthParameters": env.withHash("person", map[string]string{"PASSWORD": "InitialPass1!"})})
	}
	refresh := func(token any, want ...string) {
		t.Helper()
		status, body := postCognito(t, env.server.URL, "InitiateAuth", map[string]any{"ClientId": env.client, "AuthFlow": "REFRESH_TOKEN_AUTH", "AuthParameters": env.withHash("person", map[string]string{"REFRESH_TOKEN": token.(string)})})
		require.Equal(t, http.StatusOK, status, body)
		requireAMR(t, body, want...)
	}
	_, body := signIn()
	result := requireAMR(t, body, "pwd")
	refresh(result["RefreshToken"], "pwd")
	session, code := env.startCode(t, "person")
	_, body = env.respond(t, "EMAIL_OTP", "person", session, map[string]string{"EMAIL_OTP_CODE": code})
	refresh(requireAMR(t, body, "email_otp")["RefreshToken"], "email_otp")

	secret := enrol(t, env.server.URL, result["AccessToken"].(string))
	_, body = signIn()
	require.Equal(t, "SOFTWARE_TOKEN_MFA", body["ChallengeName"])
	status, body := env.respond(t, "SOFTWARE_TOKEN_MFA", "person", body["Session"], map[string]string{"SOFTWARE_TOKEN_MFA_CODE": totpCode(t, secret)})
	require.Equal(t, http.StatusOK, status, body)
	refresh(requireAMR(t, body, "pwd", "otp", "mfa")["RefreshToken"], "pwd", "otp", "mfa")

	claims := jwt.MapClaims{"amr": "forged"}
	tokenGrant{}.setAMR(claims)
	require.NotContains(t, claims, "amr", "an attribute cannot state a method")
}

type sentEmail struct {
	event  map[string]any
	secret string
}
type captureSender struct {
	sent    []sentEmail
	failure error
}

func (*captureSender) Sends(string) bool { return true }
func (c *captureSender) Send(_ string, event map[string]any, secret string) error {
	if c.failure != nil {
		return c.failure
	}
	c.sent = append(c.sent, sentEmail{event, secret})
	return nil
}

// Every letter goes through the sender, with the caller's metadata exactly
// where Cognito documents it.
func TestCustomEmailSenderReceivesEveryLetter(t *testing.T) {
	sender := &captureSender{}
	env := newChoiceEnvironmentWithSender(t, sender)
	last := func(source string, metadata bool, username string) string {
		t.Helper()
		require.NotEmpty(t, sender.sent)
		sent := sender.sent[len(sender.sent)-1]
		require.Equal(t, "CustomEmailSender_"+source, sent.event["triggerSource"])
		require.Equal(t, username, sent.event["userName"])
		require.Equal(t, env.pool, sent.event["userPoolId"])
		request := sent.event["request"].(map[string]any)
		require.Equal(t, "customEmailSenderRequestV1", request["type"])
		require.Contains(t, request["userAttributes"], "email")
		require.NotContains(t, request, "code", "the secret travels beside the event until it is encrypted")
		if metadata {
			require.Equal(t, map[string]string{"attempt": "ref-1"}, request["clientMetadata"], source)
		} else {
			require.NotContains(t, request, "clientMetadata", source)
		}
		return sent.secret
	}
	call := func(action string, request map[string]any) map[string]any {
		t.Helper()
		request["ClientMetadata"] = map[string]string{"attempt": "ref-1"}
		status, body := postCognito(t, env.server.URL, action, request)
		require.Equal(t, http.StatusOK, status, "%s: %v", action, body)
		return body
	}
	signup := env.request("person")
	signup["Password"], signup["UserAttributes"] = "InitialPass1!", []map[string]string{{"Name": "email", "Value": "person@example.test"}}
	call("SignUp", signup)
	last("SignUp", true, "person")
	call("ResendConfirmationCode", env.request("person"))
	env.confirm(t, "person", last("ResendCode", false, "person"))
	call("ForgotPassword", env.request("person"))
	last("ForgotPassword", true, "person")

	env.choose(t, "person", map[string]string{"PREFERRED_CHALLENGE": "EMAIL_OTP"})
	request := sender.sent[len(sender.sent)-1].event["request"].(map[string]any)
	require.Empty(t, request["clientMetadata"], "InitiateAuth's metadata is not passed on")
	_, body := env.choose(t, "person", nil)
	_, body = env.respond(t, "SELECT_CHALLENGE", "person", body["Session"], map[string]string{"ANSWER": "EMAIL_OTP"})
	status, body := env.respond(t, "EMAIL_OTP", "person", body["Session"], map[string]string{"EMAIL_OTP_CODE": last("Authentication", true, "person")})
	require.Equal(t, http.StatusOK, status, body)
	access := body["AuthenticationResult"].(map[string]any)["AccessToken"]
	call("GetUserAttributeVerificationCode", map[string]any{"AccessToken": access, "AttributeName": "email"})
	last("VerifyUserAttribute", false, "person")
	call("UpdateUserAttributes", map[string]any{"AccessToken": access, "UserAttributes": []map[string]string{{"Name": "email", "Value": "moved@example.test"}}})
	checkRecipient := func(want string) {
		t.Helper()
		last("UpdateUserAttribute", false, "person")
		request := sender.sent[len(sender.sent)-1].event["request"].(map[string]any)
		require.Equal(t, want, request["userAttributes"].(map[string]string)["email"])
	}
	checkRecipient("moved@example.test")
	call("AdminUpdateUserAttributes", map[string]any{"UserPoolId": env.pool, "Username": "person", "UserAttributes": []map[string]string{{"Name": "email", "Value": "again@example.test"}}})
	checkRecipient("again@example.test")
	call("AdminCreateUser", map[string]any{"UserPoolId": env.pool, "Username": "guest", "TemporaryPassword": "Tmp<Pass>1!", "DesiredDeliveryMediums": []string{"EMAIL"}, "UserAttributes": []map[string]string{{"Name": "email", "Value": "guest@example.test"}}})
	require.Equal(t, "Tmp&lt;Pass&gt;1!", last("AdminCreateUser", false, "guest"))
	require.Zero(t, env.capture.count(), "the sender replaces the built-in delivery")

	sender.failure = errors.New("closed")
	refused := env.request("late")
	refused["Password"], refused["UserAttributes"] = "InitialPass1!", signup["UserAttributes"]
	refused["UserAttributes"] = []map[string]string{{"Name": "email", "Value": "late@example.test"}}
	status, body = postCognito(t, env.server.URL, "SignUp", refused)
	requireRefusal(t, "CodeDeliveryFailureException", status, body)
}

func newChoiceEnvironmentWithSender(t *testing.T, sender EmailSender) *workflowEnvironment {
	t.Helper()
	env := newChoiceEnvironment(t, nil)
	handler := NewHandler(env.store, Options{IssuerBase: "http://localhost:4100", Notifications: env.capture, EmailSender: sender, Clock: func() time.Time { return time.Unix(env.clock.Load(), 0) }})
	env.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeAction(w, r, Action(r.Header.Get("X-Amz-Target")))
	})
	return env
}

func TestConcurrentCorrectAnswersSignInOnce(t *testing.T) {
	env := newChoiceEnvironment(t, nil)
	env.confirmed(t, "person")
	_, code := env.startCode(t, "person")
	var key string
	require.NoError(t, env.store.db.QueryRow(`SELECT session FROM challenge_sessions WHERE challenge_name='EMAIL_OTP'`).Scan(&key))
	row, err := env.store.LookupChallengeSession(t.Context(), key)
	require.NoError(t, err)
	var won atomic.Int32
	done := make(chan struct{})
	for range 8 {
		go func() {
			if _, err := env.store.redeemSignInCode(t.Context(), row, code); err == nil {
				won.Add(1)
			}
			done <- struct{}{}
		}()
	}
	for range 8 {
		<-done
	}
	require.EqualValues(t, 1, won.Load())
}

// A v0.26.0 database lacks authorization_codes.amr and the new settings.
func TestStoreOpensBeforeAMR(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	store, err := OpenCognitoStore(path)
	require.NoError(t, err)
	_, err = store.db.Exec(`ALTER TABLE authorization_codes DROP COLUMN amr`)
	require.NoError(t, err)
	require.NoError(t, store.Close())
	for range 2 {
		store, err = OpenCognitoStore(path)
		require.NoError(t, err)
		var count int
		require.NoError(t, store.db.QueryRow(`SELECT COUNT(*) FROM authorization_codes WHERE amr=''`).Scan(&count))
		require.NoError(t, store.Close())
	}
}

func TestSeedNativeSignInSettings(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	seed := CognitoSeedPool{ID: "us-east-1_seed", Region: "us-east-1", AllowedFirstAuthFactors: []string{"PASSWORD", "EMAIL_OTP"}, AutoVerifiedAttributes: []string{"email"},
		Clients: []CognitoSeedClient{{ID: "client", ExplicitAuthFlows: []string{"ALLOW_USER_AUTH"}, PreventUserExistenceErrors: "ENABLED"}}}
	require.NoError(t, ApplyCognitoSeed(t.Context(), store, &CognitoSeedFile{Pools: []CognitoSeedPool{seed}}))
	// Reapplying without the settings keeps them.
	require.NoError(t, ApplyCognitoSeed(t.Context(), store, &CognitoSeedFile{Pools: []CognitoSeedPool{{ID: seed.ID, Region: seed.Region, Clients: []CognitoSeedClient{{ID: "client"}}}}}))
	pool, err := store.LookupPool(t.Context(), seed.ID)
	require.NoError(t, err)
	client, err := store.LookupClient(t.Context(), "client")
	require.NoError(t, err)
	require.True(t, pool.offersEmailCode())
	require.Equal(t, []string{"email"}, pool.AutoVerifiedAttributes)
	require.True(t, slices.Contains(client.ExplicitAuthFlows, "ALLOW_USER_AUTH"), fmt.Sprint(client.ExplicitAuthFlows))
	require.Equal(t, "ENABLED", client.PreventUserExistenceErrors)
	seed.AutoVerifiedAttributes = []string{}
	seed.Clients[0].ExplicitAuthFlows = []string{}
	require.NoError(t, ApplyCognitoSeed(t.Context(), store, &CognitoSeedFile{Pools: []CognitoSeedPool{seed}}))
	pool, err = store.LookupPool(t.Context(), seed.ID)
	require.NoError(t, err)
	require.Empty(t, pool.AutoVerifiedAttributes)
	client, err = store.LookupClient(t.Context(), "client")
	require.NoError(t, err)
	require.Equal(t, []string{}, client.ExplicitAuthFlows)
	seed.AllowedFirstAuthFactors = []string{}
	require.Error(t, ApplyCognitoSeed(t.Context(), store, &CognitoSeedFile{Pools: []CognitoSeedPool{seed}}))
	seed.AllowedFirstAuthFactors = []string{"SMS_OTP"}
	require.Error(t, ApplyCognitoSeed(t.Context(), store, &CognitoSeedFile{Pools: []CognitoSeedPool{seed}}))
}
