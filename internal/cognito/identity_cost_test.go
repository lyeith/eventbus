package cognito

import (
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// Each client provisions a different user. Include both credential writes
// and the repeated create before login. The pool signing key is shared, so exclude
// its one-time generation. Run with -cpu=1,8 for serial and parallel costs.
func BenchmarkFirstPasswordLogin(b *testing.B) {
	b.Run("file", func(b *testing.B) {
		benchmarkFirstPasswordLogin(b, filepath.Join(b.TempDir(), "first-login.db"))
	})
	b.Run("memory", func(b *testing.B) {
		benchmarkFirstPasswordLogin(b, InMemoryDB)
	})
}

func benchmarkFirstPasswordLogin(b *testing.B, path string) {
	ctx := b.Context()
	store, err := OpenCognitoStore(path)
	require.NoError(b, err)
	defer store.Close()
	const pool = "us-east-1_firstlogin"
	const client, secret = "firstlogin", "client-secret"
	require.NoError(b, store.SavePool(ctx, &CognitoPool{
		ID: pool, Region: "us-east-1", Native: true, Name: "login",
		SignIn: PoolSignInConfig{EmailAsUsername: true}, SchemaAttributes: defaultAttributeSchema(),
		PasswordPolicy: &PasswordPolicy{MinLength: 8},
	}))
	require.NoError(b, store.SaveClient(ctx, &CognitoClient{
		ID: client, PoolID: pool, Native: true, Secret: secret,
		ExplicitAuthFlows: []string{"ALLOW_USER_PASSWORD_AUTH"}, AuthSessionValidity: 3,
	}))
	_, err = store.EnsureSigningKey(ctx, pool)
	require.NoError(b, err)
	h := NewHandler(store, Options{IssuerBase: "http://localhost:4100"})
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		call := func(handle http.HandlerFunc, body string, status int, expected string) bool {
			w := httptest.NewRecorder()
			handle(w, httptest.NewRequest("POST", "/", strings.NewReader(body)))
			if w.Code != status || !strings.Contains(w.Body.String(), expected) {
				b.Errorf("expected %d with %q, got %d", status, expected, w.Code)
				return false
			}
			return true
		}
		for pb.Next() {
			email := fmt.Sprintf("person%d@example.test", seq.Add(1))
			create := fmt.Sprintf(`{"UserPoolId":%q,"Username":%q,"MessageAction":"SUPPRESS","UserAttributes":[{"Name":"email","Value":%q},{"Name":"email_verified","Value":"true"},{"Name":"name","Value":"Example"}]}`, pool, email, email)
			set := fmt.Sprintf(`{"UserPoolId":%q,"Username":%q,"Password":"RealPassword1!","Permanent":true}`, pool, email)
			login := fmt.Sprintf(`{"ClientId":%q,"AuthFlow":"USER_PASSWORD_AUTH","AuthParameters":{"USERNAME":%q,"PASSWORD":"RealPassword1!","SECRET_HASH":%q}}`, client, email, computeSecretHash(secret, email, client))
			if !call(h.handleAdminCreateUser, create, http.StatusOK, "FORCE_CHANGE_PASSWORD") ||
				!call(h.handleAdminSetUserPassword, set, http.StatusOK, "{}") ||
				!call(h.handleAdminCreateUser, create, http.StatusBadRequest, "UsernameExistsException") ||
				!call(h.handleInitiateAuth, login, http.StatusOK, "IdToken") {
				return
			}
		}
	})
}

// Measure the authenticated response separately from password verification.
func BenchmarkIssueTokens(b *testing.B) {
	ctx := b.Context()
	store := newCognitoTestStore(b)
	const pool, client, address = "us-east-1_issue", "issue-client", "person@example.test"
	require.NoError(b, store.SavePool(ctx, &CognitoPool{
		ID: pool, Native: true, Region: "us-east-1", Name: "issue",
		SignIn: PoolSignInConfig{EmailAsUsername: true}, SchemaAttributes: defaultAttributeSchema(),
	}))
	require.NoError(b, store.SaveClient(ctx, &CognitoClient{
		ID: client, PoolID: pool, Native: true,
		ExplicitAuthFlows: []string{"ALLOW_USER_PASSWORD_AUTH"}, AuthSessionValidity: 3,
	}))
	user, err := store.CreateUserIdentity(ctx, pool, address, address, "RealPassword1!", "CONFIRMED",
		map[string]string{"email": address, "email_verified": "true", "name": "Example"})
	require.NoError(b, err)
	_, err = store.EnsureSigningKey(ctx, pool)
	require.NoError(b, err)
	admitted, err := store.LookupClient(ctx, client)
	require.NoError(b, err)
	handler := NewHandler(store, Options{IssuerBase: "http://localhost:4100"})
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			grant := tokenGrant{AuthTime: store.now(), OriginJTI: newJTI(), AuthVersion: user.AuthVersion}
			set, err := handler.mintTokens(ctx, admitted, user, grant, true)
			if err != nil || set.Access == "" || set.ID == "" || set.Refresh == "" {
				b.Errorf("incomplete token set, err=%v", err)
				return
			}
		}
	})
}

// Model an email-username pool and a retained address at the end of its index.
// Populate unrelated accounts outside the measurement without generating secrets.
func BenchmarkEmailIdentity(b *testing.B) {
	ctx := b.Context()
	store, err := OpenCognitoStore(filepath.Join(b.TempDir(), "users.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	schema, err := NormalizeSchema(nil)
	if err != nil {
		b.Fatal(err)
	}
	config := PoolSignInConfig{EmailAsUsername: true}
	pool := &CognitoPool{ID: "us-east-1_example", Region: "us-east-1", Native: true, Name: "demo", SignIn: config, PasswordPolicy: &PasswordPolicy{MinLength: 8}, SchemaAttributes: schema}
	if err := store.SavePool(ctx, pool); err != nil {
		b.Fatal(err)
	}
	_, err = store.db.ExecContext(ctx, `WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<10000)
 INSERT INTO users(sub,pool_id,email,username,username_key,created_at) SELECT i,?,printf('u%05d@example.org',i),i,i,1 FROM seq`, pool.ID)
	if err != nil {
		b.Fatal(err)
	}
	h := NewHandler(store, Options{})
	b.Run("duplicate", func(b *testing.B) {
		const body = `{"UserPoolId":"us-east-1_example","Username":"U10000@example.org","MessageAction":"SUPPRESS","UserAttributes":[{"Name":"email","Value":"U10000@example.org"},{"Name":"email_verified","Value":"true"},{"Name":"name","Value":"Example"}]}`
		for b.Loop() {
			w := httptest.NewRecorder()
			h.handleAdminCreateUser(w, httptest.NewRequest("POST", "/", strings.NewReader(body)))
			if w.Code != 400 || !strings.Contains(w.Body.String(), "UsernameExistsException") {
				b.Fatal(w.Code, w.Body.String())
			}
		}
	})
	b.Run("lookup", func(b *testing.B) {
		for b.Loop() {
			user, err := store.ResolveSignInUser(ctx, pool.ID, "U10000@example.org")
			if err != nil || user.Sub != "10000" {
				b.Fatal(err)
			}
		}
	})
	b.Run("miss", func(b *testing.B) {
		for b.Loop() {
			if _, err := store.ResolveSignInUser(ctx, pool.ID, "absent@example.org"); !errors.Is(err, sql.ErrNoRows) {
				b.Fatal(err)
			}
		}
	})
	b.Run("duplicate-store", func(b *testing.B) {
		for b.Loop() {
			_, err := store.CreateUserIdentity(ctx, pool.ID, "u10000@example.org", "u10000@example.org", "example-credential", "FORCE_CHANGE_PASSWORD", nil)
			if !errors.Is(err, errUsernameExists) {
				b.Fatal(err)
			}
		}
	})
}
