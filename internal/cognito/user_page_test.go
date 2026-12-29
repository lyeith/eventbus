package cognito

import (
	"database/sql"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDirectoryProjection(t *testing.T) {
	store := newCognitoTestStore(t)
	ctx := t.Context()
	require.NoError(t, store.UpsertPool(ctx, "pool", "us-east-1"))
	_, err := store.db.ExecContext(ctx, `
		INSERT INTO users(sub,pool_id,username,username_key,email,enabled,status,created_at,updated_at,mfa_enabled,password_hash)
		VALUES ('a','pool','Alpha','Alpha','person@example.org',0,'CONFIRMED',11,12,1,'private'),
		       ('b','pool','Bravo','Bravo','',1,'UNCONFIRMED',13,14,0,'private')`)
	require.NoError(t, err)
	// Legacy data may have a bogus stored sub. The next user has no attributes at all.
	_, err = store.db.ExecContext(ctx, `INSERT INTO user_attributes(sub,name,value)
		VALUES ('a','sub','forged'),('a','name',?),('a','email_verified','true'),('a','email','person@example.org')`, `雪 "Dev"`)
	require.NoError(t, err)
	h := NewHandler(store, Options{})
	w := httptest.NewRecorder()
	h.handleListUsers(w, httptest.NewRequest("POST", "/", strings.NewReader(`{"UserPoolId":"pool"}`)))
	require.Equal(t, 200, w.Code, w.Body.String())
	const attrs = `[{"Name":"sub","Value":"a"},{"Name":"email","Value":"person@example.org"},
		{"Name":"email_verified","Value":"true"},{"Name":"name","Value":"雪 \"Dev\""}]`
	require.JSONEq(t, `{"Users":[
		{"Username":"Alpha","Enabled":false,"UserStatus":"CONFIRMED","UserCreateDate":11,"UserLastModifiedDate":12,"Attributes":`+attrs+`},
		{"Username":"Bravo","Enabled":true,"UserStatus":"UNCONFIRMED","UserCreateDate":13,"UserLastModifiedDate":14,
		 "Attributes":[{"Name":"sub","Value":"b"}]}]}`, w.Body.String())
	w = httptest.NewRecorder()
	h.handleAdminGetUser(w, httptest.NewRequest("POST", "/", strings.NewReader(`{"UserPoolId":"pool","Username":"a"}`)))
	require.Equal(t, 200, w.Code, w.Body.String())
	require.JSONEq(t, `{"Username":"Alpha","Enabled":false,"UserStatus":"CONFIRMED","UserCreateDate":11,"UserLastModifiedDate":12,
		"UserAttributes":`+attrs+`,"UserMFASettingList":["SOFTWARE_TOKEN_MFA"],"PreferredMfaSetting":"SOFTWARE_TOKEN_MFA"}`, w.Body.String())

	// Don't validate AttributesToGet against the lookahead row on the first page.
	options := UserListOptions{Limit: 1, AttributesToGet: []string{"name", "sub", "name"}}
	users, next, err := store.ListPoolUsers(ctx, "pool", options)
	require.NoError(t, err)
	require.NotEmpty(t, next)
	require.Len(t, users, 1)
	require.Equal(t, []cognitoAttribute{{Name: "sub", Value: "a"}, {Name: "name", Value: `雪 "Dev"`}}, users[0].Attributes)
	options.PaginationToken = next
	_, _, err = store.ListPoolUsers(ctx, "pool", options)
	require.ErrorAs(t, err, new(*invalidUserListParameter))
	require.ErrorContains(t, err, "missing")

	tx, err := store.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	values, err := readUserAttributes(ctx, tx, "a")
	require.NoError(t, err)
	require.Equal(t, "a", values["sub"])
}

func TestDirectoryValidationOrder(t *testing.T) {
	_, server, store := newCognitoTestServer(t)
	require.NoError(t, store.UpsertPool(t.Context(), "pool", "us-east-1"))
	for _, tc := range []struct {
		pool, filter, attribute, kind, message string
		limit                                  int
	}{
		{"gone", "bad", "", "ResourceNotFoundException", "User pool", 61},
		{"pool", "bad", "", "InvalidParameterException", "Limit", 61},
		{"pool", "bad", "", "InvalidParameterException", "email equality", 0},
		{"pool", "", "a\x00b", "InvalidParameterException", "AttributesToGet", 0},
		{"pool", "", strings.Repeat("雪", 33), "InvalidParameterException", "AttributesToGet", 1},
	} {
		status, body := postCognito(t, server.URL, "ListUsers", map[string]any{
			"UserPoolId": tc.pool, "Limit": tc.limit, "Filter": tc.filter, "AttributesToGet": []string{tc.attribute},
		})
		require.Equal(t, 400, status, body)
		require.Equal(t, tc.kind, body["__type"])
		require.Contains(t, body["message"], tc.message)
	}
}

func TestDirectoryReadsOneSnapshot(t *testing.T) {
	store, path := newFileCognitoTestStore(t)
	ctx := t.Context()
	require.NoError(t, store.UpsertPool(ctx, "pool", "us-east-1"))
	writer, err := OpenCognitoStore(path)
	require.NoError(t, err)
	defer writer.Close()
	original, err := store.CreatePasswordlessUser(ctx, "pool", "Alice", "", "CONFIRMED", map[string]string{"name": "Alice"})
	require.NoError(t, err)
	// Cursor expiry reads the clock after the pool generation has been read.
	// Commit a deletion from another WAL connection at that exact point.
	deleted := false
	h := NewHandler(store, Options{Clock: func() time.Time {
		if !deleted {
			ok, err := writer.DeletePool(ctx, "pool")
			require.NoError(t, err)
			require.True(t, ok)
			deleted = true
		}
		return time.Now()
	}})
	w := httptest.NewRecorder()
	h.handleListUsers(w, httptest.NewRequest("POST", "/", strings.NewReader(`{"UserPoolId":"pool"}`)))
	require.True(t, deleted)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"Name":"sub","Value":"`+original.Sub+`"`)
	require.Contains(t, w.Body.String(), `"Name":"name","Value":"Alice"`)
	_, _, err = store.ListPoolUsers(ctx, "pool", UserListOptions{Limit: 1})
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func TestIdentityResolutionKeepsPoolNamingRulesWithUser(t *testing.T) {
	const email = "alice@example.org"
	for _, tc := range []struct {
		name   string
		config PoolSignInConfig
		lookup identityLookup
		misses int
	}{
		{"admin", PoolSignInConfig{EmailAlias: true}, identityLookup{use: adminName, identifier: strings.ToUpper(email)}, 2},
		{"login", PoolSignInConfig{EmailAlias: true}, identityLookup{use: signInName, identifier: strings.ToUpper(email)}, 1},
		{"seed", PoolSignInConfig{EmailAsUsername: true}, identityLookup{use: seedName, identifier: "Alice", seedEmail: strings.ToUpper(email)}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, path := newFileCognitoTestStore(t)
			ctx := t.Context()
			require.NoError(t, store.UpsertPool(ctx, "pool", "us-east-1"))
			require.NoError(t, store.SetPoolSignInConfig(ctx, "pool", tc.config))
			writer, err := OpenCognitoStore(path)
			require.NoError(t, err)
			defer writer.Close()
			verified := map[string]string{"email_verified": "true"}
			original, err := store.CreatePasswordlessUser(ctx, "pool", "Alice", email, "CONFIRMED", verified)
			require.NoError(t, err)

			// Replace the pool after the username miss, before the email lookup.
			// Only the old pool permits login by verified email or email username.
			var user listedUser
			misses := 0
			_, err = store.readIdentity(ctx, "pool", tc.lookup, profileColumns, func(row *sql.Row) error {
				_, err := user.scan(row, nil, make(map[string]string))
				if err != sql.ErrNoRows {
					return err
				}
				misses++
				if misses == tc.misses {
					ok, writeErr := writer.DeletePool(ctx, "pool")
					require.NoError(t, writeErr)
					require.True(t, ok)
					require.NoError(t, writer.UpsertPool(ctx, "pool", "us-east-1"))
					_, writeErr = writer.CreatePasswordlessUser(ctx, "pool", "Bob", email, "CONFIRMED", verified)
					require.NoError(t, writeErr)
				}
				return err
			})
			require.NoError(t, err)
			require.Equal(t, tc.misses, misses)
			require.Equal(t, original.Sub, user.Sub)
			_, _, err = store.resolveIdentity(ctx, "pool", tc.lookup)
			require.ErrorIs(t, err, sql.ErrNoRows)
		})
	}
}

// Match a directory scan with an opaque cursor and no other request options.
// Account setup, response decoding and the network are outside the measurement.
func BenchmarkUserDirectoryPage(b *testing.B) {
	store, err := OpenCognitoStore(filepath.Join(b.TempDir(), "directory.db"))
	require.NoError(b, err)
	defer store.Close()
	ctx := b.Context()
	const pool = "us-east-1_directory"
	require.NoError(b, store.UpsertPool(ctx, pool, "us-east-1"))
	require.NoError(b, store.SetPoolSignInConfig(ctx, pool, PoolSignInConfig{EmailAsUsername: true}))
	_, err = store.db.ExecContext(ctx, `
		WITH RECURSIVE sequence(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM sequence WHERE i<10000)
		INSERT INTO users (pool_id,sub,username,username_key,email,created_at,updated_at,password_hash,srp_verifier)
		SELECT ?, printf('user%06d', i), printf('user%06d', i), printf('user%06d', i),
			printf('user%06d@example.org', i), 100, 101, ?, ? FROM sequence`,
		pool, strings.Repeat("a", 60), strings.Repeat("a", 768))
	require.NoError(b, err)
	_, err = store.db.ExecContext(ctx, `INSERT INTO user_attributes(sub,name,value)
		SELECT sub,'email',email FROM users UNION ALL SELECT sub,'email_verified','true' FROM users
		UNION ALL SELECT sub,'name',username FROM users`)
	require.NoError(b, err)
	h := NewHandler(store, Options{})
	for _, tc := range []struct{ name, identifier string }{
		{"by-sub", "user005000"},
		{"by-username", "USER005000"},
		{"by-email", "user005000@example.org"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			body := fmt.Sprintf(`{"UserPoolId":%q,"Username":%q}`, pool, tc.identifier)
			b.ReportAllocs()
			for b.Loop() {
				w := httptest.NewRecorder()
				h.handleAdminGetUser(w, httptest.NewRequest("POST", "/", strings.NewReader(body)))
				if w.Code != 200 {
					b.Fatal(w.Body.String())
				}
			}
		})
	}
	_, cursor, err := store.ListPoolUsers(ctx, pool, UserListOptions{Limit: 60})
	require.NoError(b, err)
	require.NotEmpty(b, cursor)
	for _, tc := range []struct{ name, field string }{
		{"default", ""},
		{"next", fmt.Sprintf(`,"PaginationToken":%q`, cursor)},
		{"project", `,"AttributesToGet":["email","sub"]`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			body := fmt.Sprintf(`{"UserPoolId":%q%s}`, pool, tc.field)
			b.ReportAllocs()
			for b.Loop() {
				w := httptest.NewRecorder()
				h.handleListUsers(w, httptest.NewRequest("POST", "/", strings.NewReader(body)))
				if w.Code != 200 {
					b.Fatal(w.Body.String())
				}
			}
		})
	}
}
