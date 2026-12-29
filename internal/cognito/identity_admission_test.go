package cognito

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPoolConfigurationUsesPersistedColumns(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx := t.Context()
	const pool = "policy-owner"
	require.NoError(t, store.SavePool(ctx, &CognitoPool{ID: pool, Region: "us-east-1", Name: "test", PasswordPolicy: &PasswordPolicy{MinLength: 24}}))
	// Previous stores duplicated both fields in metadata. A later fixture write
	// is allowed to clear the policy without changing the name or schema.
	_, err := store.db.ExecContext(ctx, `UPDATE pools SET metadata='{"Name":"test","PasswordPolicy":{"min_length":24},"SignIn":{"email_alias":true}}' WHERE id=?`, pool)
	require.NoError(t, err)
	require.NoError(t, store.SetPoolPasswordPolicy(ctx, pool, ""))
	require.NoError(t, store.SetPoolSignInConfig(ctx, pool, PoolSignInConfig{EmailAsUsername: true}))
	got, err := store.LookupPool(ctx, pool)
	require.NoError(t, err)
	require.Equal(t, "test", got.Name)
	require.Equal(t, PoolSignInConfig{EmailAsUsername: true}, got.SignIn)
	require.Nil(t, got.PasswordPolicy)
}

func TestAccountAdmissionRequiresTheObservedPool(t *testing.T) {
	for _, change := range []string{"deleted", "replaced", "sign-in", "policy", "metadata"} {
		t.Run(change, func(t *testing.T) {
			store, _ := newCognitoTestStore(t)
			ctx := t.Context()
			const id = "us-east-1_changed"
			create := func() {
				require.NoError(t, store.SavePool(ctx, &CognitoPool{ID: id, Region: "us-east-1", Name: "original"}))
			}
			create()
			seen, err := store.LookupPool(ctx, id)
			require.NoError(t, err)
			switch change {
			case "deleted", "replaced":
				deleted, err := store.DeletePool(ctx, id)
				require.NoError(t, err)
				require.True(t, deleted)
				if change == "replaced" {
					create()
				}
			case "sign-in":
				require.NoError(t, store.SetPoolSignInConfig(ctx, id, PoolSignInConfig{EmailAlias: true}))
			case "policy":
				require.NoError(t, store.SetPoolPasswordPolicy(ctx, id, `{"min_length":24}`))
			case "metadata":
				require.NoError(t, store.SavePool(ctx, &CognitoPool{ID: id, Region: "us-east-1", Name: "updated"}))
			}

			_, err = store.createInPool(ctx, seen, "before", "before@example.org", "", "CONFIRMED", nil)
			var failure *workflowError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, "ResourceNotFoundException", failure.Code)
			var count int
			require.NoError(t, store.db.QueryRowContext(ctx, "SELECT count(*) FROM users WHERE pool_id=?", id).Scan(&count))
			require.Zero(t, count)
		})
	}
}

func TestAccountCreationReturnsCommittedAttributes(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx := t.Context()
	const id = "us-east-1_snapshot"
	require.NoError(t, store.SavePool(ctx, &CognitoPool{ID: id, Region: "us-east-1", SignIn: PoolSignInConfig{EmailAsUsername: true}, FirstAuthFactors: []string{"EMAIL_OTP"}}))
	pool, err := store.LookupPool(ctx, id)
	require.NoError(t, err)
	in := map[string]string{"email": "A@example.org", "name": "First", "sub": "ignored"}
	account, err := store.createInPool(ctx, pool, in["email"], in["email"], "", "CONFIRMED", in)
	require.NoError(t, err)
	sub := account.user.Sub
	require.NotEmpty(t, sub)
	require.Equal(t, sub, account.user.Username)
	stored, err := store.LoadUserAttributes(ctx, sub)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"email": "a@example.org", "name": "First", "sub": sub}, stored)
	in["name"] = "Second"
	deleted, err := store.DeletePoolUser(ctx, id, sub)
	require.NoError(t, err)
	require.True(t, deleted)
	require.Equal(t, stored, account.attributes)
}

func TestResendCommitsCredentialAndContactTogether(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx := t.Context()
	const id = "us-east-1_resend"
	require.NoError(t, store.UpsertPool(ctx, id, "us-east-1"))
	pool, err := store.LookupPool(ctx, id)
	require.NoError(t, err)
	user, err := store.CreateUserIdentity(ctx, id, "one", "one@example.org", "Before123!", "CONFIRMED", map[string]string{"email": "one@example.org"})
	require.NoError(t, err)
	reset := &passwordReset{status: "FORCE_CHANGE_PASSWORD", invitation: &resendInvitation{contacts: []string{"email"}}}
	// The contact admitted by the handler disappears before the write.
	_, err = store.db.ExecContext(ctx, "DELETE FROM user_attributes WHERE sub=? AND name='email'", user.Sub)
	require.NoError(t, err)
	_, err = store.replaceUserPassword(ctx, pool, user, "After123!", reset, nil)
	var failure *workflowError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, "InvalidParameterException", failure.Code)
	unchanged, err := store.LookupUserBySub(ctx, user.Sub)
	require.NoError(t, err)
	require.Equal(t, user, unchanged)

	require.NoError(t, store.SetUserAttribute(ctx, user.Sub, "email", "second@example.org"))
	snapshot, err := store.replaceUserPassword(ctx, pool, user, "After123!", reset, nil)
	require.NoError(t, err)
	require.Equal(t, "FORCE_CHANGE_PASSWORD", snapshot.user.Status)
	require.Equal(t, user.AuthVersion+1, snapshot.user.AuthVersion)
	require.NoError(t, store.SetUserAttribute(ctx, user.Sub, "email", "third@example.org"))
	require.Equal(t, "second@example.org", snapshot.attributes["email"])
	require.Equal(t, "second@example.org", snapshot.user.Email)
}

func TestStalePasswordPolicyPreservesCodeChallengeAndGrants(t *testing.T) {
	ctx := t.Context()
	env := newWorkflowEnvironment(t, nil, nil)
	capture := env.signup(t, "recover", "recover@example.org")
	env.confirm(t, "recover", capture.Code)
	status, body := postCognito(t, env.server.URL, "ForgotPassword", env.request("recover"))
	require.Equal(t, http.StatusOK, status, "%v", body)
	code := env.capture.last(t).Code
	user, err := env.store.LookupPoolUser(ctx, env.pool, "recover")
	require.NoError(t, err)
	invited, _ := inviteForCompletion(t, env, []map[string]string{{"Name": "email", "Value": "invited@example.org"}})
	require.NoError(t, env.store.CreateChallengeSession(ctx, "old-rules", invited.Sub, env.pool, env.client, "NEW_PASSWORD_REQUIRED", time.Minute))
	row, err := env.store.LookupChallengeSession(ctx, "old-rules")
	require.NoError(t, err)
	client, err := env.store.LookupClient(ctx, env.client)
	require.NoError(t, err)
	pool, err := env.store.LookupPool(ctx, env.pool)
	require.NoError(t, err)
	require.NoError(t, env.store.SetPoolPasswordPolicy(ctx, env.pool, `{"min_length":24}`))
	rejected := func(err error) {
		t.Helper()
		var failure *workflowError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "ResourceNotFoundException", failure.Code)
	}
	const password = "WasValid2!"
	rejected(env.store.confirmPasswordRecovery(ctx, pool, user, code, password))
	_, err = env.store.completeNewPassword(ctx, invited, row, password, nil, pool, client)
	rejected(err)
	_, err = env.store.replaceUserPassword(ctx, pool, user, password, &passwordReset{status: "CONFIRMED"}, nil)
	rejected(err)
	_, err = env.store.replaceUserPassword(ctx, pool, user, password, nil, &user.AuthVersion)
	rejected(err)
	for _, before := range []*CognitoUser{user, invited} {
		after, err := env.store.LookupUserBySub(ctx, before.Sub)
		require.NoError(t, err)
		require.Equal(t, before, after)
	}
	after, err := env.store.LookupChallengeSession(ctx, "old-rules")
	require.NoError(t, err)
	require.False(t, after.Used)
	// The original proof still works under the new rules.
	request := env.request("recover")
	request["ConfirmationCode"] = code
	request["Password"] = "NewPolicyCompliantPassword2!"
	status, body = postCognito(t, env.server.URL, "ConfirmForgotPassword", request)
	require.Equal(t, http.StatusOK, status, "%v", body)
}

func TestDuplicateAdmissionPreservesAdminValidationAndAccount(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx := t.Context()
	const pool = "us-east-1_existing"
	schema, err := NormalizeSchema(nil)
	require.NoError(t, err)
	require.NoError(t, store.SavePool(ctx, &CognitoPool{ID: pool, Region: "us-east-1", Native: true, Name: "existing", SignIn: PoolSignInConfig{EmailAsUsername: true}, PasswordPolicy: &PasswordPolicy{MinLength: 8}, SchemaAttributes: schema}))
	const address = "existing@example.org"
	attrs := map[string]string{"name": "Original", "email": address, "email_verified": "true"}
	existing, err := store.CreateUserIdentity(ctx, pool, address, address, "FirstExample1!", "CONFIRMED", attrs)
	require.NoError(t, err)
	h := NewHandler(store, Options{})
	for _, tc := range []struct{ extra, code string }{
		{"", "UsernameExistsException"},
		{`,"TemporaryPassword":"x"`, "InvalidPasswordException"},
		{`,"ForceAliasCreation":true`, "InvalidParameterException"},
	} {
		w := httptest.NewRecorder()
		body := `{"UserPoolId":"us-east-1_existing","Username":"EXISTING@example.org","MessageAction":"SUPPRESS","UserAttributes":[{"Name":"name","Value":"Replacement"}]` + tc.extra + "}"
		h.handleAdminCreateUser(w, httptest.NewRequest("POST", "/", strings.NewReader(body)))
		require.Equal(t, http.StatusBadRequest, w.Code)
		require.Contains(t, w.Body.String(), tc.code)
	}
	found, err := store.ResolveSignInUser(ctx, pool, address)
	require.NoError(t, err)
	require.Equal(t, existing, found)
	stored, err := store.LoadUserAttributes(ctx, found.Sub)
	require.NoError(t, err)
	require.Equal(t, "Original", stored["name"])
}

func TestAccountInsertDistinguishesConflictsFromOtherConstraints(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx := t.Context()
	require.NoError(t, store.UpsertPool(ctx, "p", "us-east-1"))
	_, err := store.CreatePasswordlessUser(ctx, "p", "one", "first@example.org", "CONFIRMED", nil)
	require.NoError(t, err)
	_, err = store.CreatePasswordlessUser(ctx, "p", "one", "other@example.org", "CONFIRMED", nil)
	require.ErrorIs(t, err, errUsernameExists)
	_, err = store.db.ExecContext(ctx, `CREATE TRIGGER invalid_user BEFORE INSERT ON users BEGIN SELECT RAISE(ABORT, 'fixture constraint failed'); END`)
	require.NoError(t, err)
	_, err = store.CreatePasswordlessUser(ctx, "p", "two", "different@example.org", "CONFIRMED", nil)
	require.ErrorContains(t, err, "fixture constraint failed")
	require.NotErrorIs(t, err, errUsernameExists)
}

func TestOnlyVerifiedAliasOwnsAddressAcrossWrites(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx := t.Context()
	const id = "us-east-1_alias"
	require.NoError(t, store.SavePool(ctx, &CognitoPool{ID: id, Region: "us-east-1", SignIn: PoolSignInConfig{EmailAlias: true}}))
	pool, err := store.LookupPool(ctx, id)
	require.NoError(t, err)
	const address = "x@example.org"
	first, err := store.CreatePasswordlessUser(ctx, id, "one", address, "CONFIRMED", map[string]string{"email": address, "email_verified": "true"})
	require.NoError(t, err)
	second, err := store.CreatePasswordlessUser(ctx, id, "two", address, "CONFIRMED", map[string]string{"email": address})
	require.NoError(t, err)
	require.NoError(t, pool.SignIn.checkNewIdentity(ctx, store.db, id, "other", address, false))
	require.ErrorIs(t, pool.SignIn.checkNewIdentity(ctx, store.db, id, "other", address, true), errEmailAliasExists)
	require.ErrorIs(t, pool.SignIn.checkNewIdentity(ctx, store.db, id, "one", "other@example.org", false), errUsernameExists)
	require.ErrorIs(t, store.SetUserAttribute(ctx, second.Sub, "email_verified", "true"), errEmailAliasExists)
	_, err = store.updateWorkflowAttributes(ctx, second, pool, map[string]string{"email_verified": "true"}, true)
	require.ErrorIs(t, err, errEmailAliasExists)
	require.NoError(t, store.SetUserAttribute(ctx, first.Sub, "email_verified", "false"))
	attrs, err := store.updateWorkflowAttributes(ctx, second, pool, map[string]string{"email_verified": "true"}, true)
	require.NoError(t, err)
	require.Equal(t, address, attrs["email"])
	owner, err := store.ResolveSignInUser(ctx, id, "X@example.org")
	require.NoError(t, err)
	require.Equal(t, second.Sub, owner.Sub)
	require.NoError(t, store.SetUserAttribute(ctx, second.Sub, "email", "moved@example.org"))
	require.Equal(t, address, attrs["email"])
}

// Competing requests may both see an available address before deriving
// credentials. Only the final transactional check decides the winner.
func TestEmailOwnershipConcurrentCreators(t *testing.T) {
	for _, tc := range []struct {
		name     string
		config   PoolSignInConfig
		conflict error
	}{
		{"email", PoolSignInConfig{EmailAsUsername: true}, errUsernameExists},
		{"alias", PoolSignInConfig{EmailAlias: true}, errEmailAliasExists},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := newCognitoTestStore(t)
			ctx := t.Context()
			require.NoError(t, store.UpsertPool(ctx, "pool", "us-east-1"))
			require.NoError(t, store.SetPoolSignInConfig(ctx, "pool", tc.config))
			var wg sync.WaitGroup
			start := make(chan struct{})
			result := make(chan error, 2)
			for _, name := range []string{"alice", "bob"} {
				wg.Go(func() {
					<-start
					_, err := store.CreateUserIdentity(ctx, "pool", name, "x@example.org", "ExamplePassword1!", "CONFIRMED", map[string]string{"email_verified": "true", "email": "x@example.org"})
					result <- err
				})
			}
			close(start)
			wg.Wait()
			a, b := <-result, <-result
			if a != nil {
				a, b = b, a
			}
			require.NoError(t, a)
			require.ErrorIs(t, b, tc.conflict)
			user, err := store.ResolveSignInUser(ctx, "pool", "X@example.org")
			require.NoError(t, err)
			require.NotEmpty(t, user.PasswordHash)
			require.NotEmpty(t, user.SRPVerifier)
		})
	}
}
