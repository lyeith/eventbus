package cognito

import (
	"database/sql"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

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
