package cognito

import (
	"database/sql"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPasswordlessCreationRefusesTemporaryPasswordStatus(t *testing.T) {
	store := newCognitoTestStore(t)
	ctx := t.Context()
	const pool = "us-east-1_passwordless"
	require.NoError(t, store.SavePool(ctx, &CognitoPool{ID: pool, Name: "test", Region: "us-east-1"}))
	_, err := store.CreatePasswordlessUser(ctx, pool, "person", "", "FORCE_CHANGE_PASSWORD", nil)
	require.ErrorContains(t, err, "passwordless account")
	_, err = store.LookupPoolUser(ctx, pool, "person")
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func TestUnissuedInvitationThenPermanentPassword(t *testing.T) {
	env := newWorkflowEnvironment(t, map[string]any{
		"UsernameAttributes": []string{"email"}, "UsernameConfiguration": map[string]bool{"CaseSensitive": false},
	}, map[string]any{"ExplicitAuthFlows": []string{"ALLOW_USER_AUTH", "ALLOW_USER_PASSWORD_AUTH", "ALLOW_USER_SRP_AUTH"}})
	ctx := t.Context()
	const address = "first@example.test"
	create := map[string]any{"UserPoolId": env.pool, "Username": address, "MessageAction": "SUPPRESS"}
	status, body := postCognito(t, env.server.URL, "AdminCreateUser", create)
	require.Equal(t, http.StatusOK, status, body)
	first, err := env.store.LookupPoolUser(ctx, env.pool, address)
	require.NoError(t, err)
	require.Equal(t, first.Sub, body["User"].(map[string]any)["Username"])
	require.Equal(t, "FORCE_CHANGE_PASSWORD", first.Status)
	require.NotZero(t, first.PasswordChangedAt)
	require.Empty(t, first.credential.hash)
	require.NotEmpty(t, first.credential.salt)
	require.NotEmpty(t, first.credential.verifier)
	require.Zero(t, env.capture.count())

	status, body = postCognito(t, env.server.URL, "AdminCreateUser", create)
	requireRefusal(t, "UsernameExistsException", status, body)
	again, err := env.store.LookupPoolUser(ctx, env.pool, address)
	require.NoError(t, err)
	require.Equal(t, first, again)

	status, body = env.choose(t, address, nil)
	require.Equal(t, http.StatusOK, status, body)
	require.ElementsMatch(t, []any{"PASSWORD", "PASSWORD_SRP"}, body["AvailableChallenges"])
	status, body = postCognito(t, env.server.URL, "InitiateAuth", map[string]any{
		"ClientId": env.client, "AuthFlow": "USER_SRP_AUTH", "AuthParameters": map[string]string{"USERNAME": address, "SRP_A": "2"},
	})
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, "PASSWORD_VERIFIER", body["ChallengeName"])
	session := body["Session"].(string)

	const password = "FirstPermanentPass1!"
	login := map[string]any{"ClientId": env.client, "AuthFlow": "USER_PASSWORD_AUTH", "AuthParameters": map[string]string{"USERNAME": address, "PASSWORD": password}}
	status, body = postCognito(t, env.server.URL, "InitiateAuth", login)
	requireRefusal(t, "NotAuthorizedException", status, body)
	status, body = postCognito(t, env.server.URL, "AdminSetUserPassword", map[string]any{
		"UserPoolId": env.pool, "Username": address, "Permanent": true, "Password": password,
	})
	require.Equal(t, http.StatusOK, status, body)
	set, err := env.store.LookupUserBySub(ctx, first.Sub)
	require.NoError(t, err)
	require.Equal(t, "CONFIRMED", set.Status)
	require.Equal(t, first.AuthVersion+1, set.AuthVersion)
	require.NotEqual(t, first.credential.verifier, set.credential.verifier)
	require.True(t, env.store.passwordMatches(set, password))
	_, err = env.store.LookupChallengeSession(ctx, session)
	require.ErrorIs(t, err, sql.ErrNoRows)
	status, body = postCognito(t, env.server.URL, "InitiateAuth", login)
	require.Equal(t, http.StatusOK, status, body)
	require.NotEmpty(t, body["AuthenticationResult"].(map[string]any)["IdToken"])
	require.Zero(t, env.capture.count())
}

func TestUnissuedInvitationsSurviveRestartAndRecovery(t *testing.T) {
	capture := &workflowCapture{}
	env := newNativeProvisioningEnvironment(t, Options{Notifications: capture})
	pool := env.createPool(t, map[string]any{
		"UsernameAttributes": []string{"email"}, "AutoVerifiedAttributes": []string{"email"},
	})["Id"].(string)
	client := env.createClient(t, pool, map[string]any{
		"ExplicitAuthFlows": []string{"ALLOW_USER_PASSWORD_AUTH"},
	})["ClientId"].(string)
	ctx := t.Context()
	create := func(address string) *CognitoUser {
		t.Helper()
		status, body := postCognito(t, env.server.URL, "AdminCreateUser", map[string]any{
			"UserPoolId": pool, "Username": address, "MessageAction": "SUPPRESS",
			"UserAttributes": []map[string]string{{"Name": "email_verified", "Value": "true"}},
		})
		require.Equal(t, http.StatusOK, status, body)
		user, err := env.store.LookupPoolUser(ctx, pool, address)
		require.NoError(t, err)
		return user
	}
	first, second := create("recover@example.test"), create("other@example.test")
	require.NotEqual(t, first.credential.salt, second.credential.salt)
	require.NotEqual(t, first.credential.verifier, second.credential.verifier)
	require.Zero(t, capture.count())

	env.restart(t)
	reopened, err := env.store.LookupUserBySub(ctx, first.Sub)
	require.NoError(t, err)
	require.Equal(t, first, reopened)
	request := map[string]any{"ClientId": client, "Username": first.Email}
	status, body := postCognito(t, env.server.URL, "ForgotPassword", request)
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, 1, capture.count())
	request["ConfirmationCode"] = capture.last(t).Code
	request["Password"] = "RecoveredPass1!"
	status, body = postCognito(t, env.server.URL, "ConfirmForgotPassword", request)
	require.Equal(t, http.StatusOK, status, body)
	recovered, err := env.store.LookupUserBySub(ctx, first.Sub)
	require.NoError(t, err)
	require.Equal(t, "CONFIRMED", recovered.Status)
	require.NotEqual(t, first.credential.verifier, recovered.credential.verifier)
	status, body = postCognito(t, env.server.URL, "InitiateAuth", map[string]any{
		"ClientId": client, "AuthFlow": "USER_PASSWORD_AUTH",
		"AuthParameters": map[string]any{"USERNAME": first.Email, "PASSWORD": request["Password"]},
	})
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, "AuthenticationResult")
	untouched, err := env.store.LookupUserBySub(ctx, second.Sub)
	require.NoError(t, err)
	require.Equal(t, second, untouched)
}

func TestIssuedTemporaryPasswordsRemainUsable(t *testing.T) {
	env := newWorkflowEnvironment(t, nil, nil)
	for _, tc := range []struct{ name, action, password string }{
		{"supplied", "SUPPRESS", "SuppliedTemp1!"},
		{"delivered", "", ""},
		{"resent", "RESEND", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := map[string]any{
				"UserPoolId": env.pool, "Username": tc.name, "DesiredDeliveryMediums": []string{"EMAIL"},
				"UserAttributes": []map[string]string{{"Name": "email", "Value": tc.name + "@example.test"}},
			}
			before := env.capture.count()
			if tc.action == "RESEND" {
				request["MessageAction"] = "SUPPRESS"
				status, body := postCognito(t, env.server.URL, "AdminCreateUser", request)
				require.Equal(t, http.StatusOK, status, body)
				require.Equal(t, before, env.capture.count())
			}
			request["MessageAction"], request["TemporaryPassword"] = tc.action, tc.password
			status, body := postCognito(t, env.server.URL, "AdminCreateUser", request)
			require.Equal(t, http.StatusOK, status, body)
			password := tc.password
			if tc.action == "SUPPRESS" {
				require.Equal(t, before, env.capture.count())
			} else {
				require.Equal(t, before+1, env.capture.count())
				password = env.capture.last(t).TemporaryPassword
				require.NotEmpty(t, password)
			}
			user, err := env.store.LookupPoolUser(t.Context(), env.pool, tc.name)
			require.NoError(t, err)
			require.NotEmpty(t, user.credential.verifier)
			require.True(t, env.store.passwordMatches(user, password))
			status, body = postCognito(t, env.server.URL, "InitiateAuth", map[string]any{
				"ClientId": env.client, "AuthFlow": "USER_PASSWORD_AUTH", "AuthParameters": map[string]string{"USERNAME": tc.name, "PASSWORD": password},
			})
			require.Equal(t, http.StatusOK, status, body)
			require.Equal(t, "NEW_PASSWORD_REQUIRED", body["ChallengeName"])
		})
	}
}
