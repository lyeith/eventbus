package cognito

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

func TestCredentialHashSupportsAWSLengthAndLegacy(t *testing.T) {
	store, _ := newFileCognitoTestStore(t)
	// This row predates the store's long-password encoding. Its embedded
	// cost belongs to the input, independent of today's write policy.
	legacy, err := bcrypt.GenerateFromPassword([]byte("Legacy1!"), bcrypt.MinCost)
	require.NoError(t, err)
	user := &CognitoUser{credential: passwordCredential{hash: string(legacy)}}
	require.True(t, store.passwordMatches(user, "Legacy1!"))
	require.False(t, store.passwordMatches(user, "Wrong1!"))
	for _, password := range []string{"Short1!", strings.Repeat("a", 255) + "!", strings.Repeat("界", 100) + "1!"} {
		hash, err := store.passwordVerifier().hash(password)
		require.NoError(t, err)
		user := &CognitoUser{credential: passwordCredential{hash: hash}}
		require.True(t, store.passwordMatches(user, password))
		require.False(t, store.passwordMatches(user, password+"x"))
		require.Equal(t, len(password) > 72, strings.HasPrefix(hash, digestPasswordPrefix))
		requireStoredPassword(t, user)
	}
}

func requireStoredPassword(t *testing.T, user *CognitoUser) {
	t.Helper()
	cost, err := bcrypt.Cost([]byte(strings.TrimPrefix(user.credential.hash, digestPasswordPrefix)))
	require.NoError(t, err)
	require.Equal(t, bcrypt.DefaultCost, cost)
}

func TestCredentialLifetimeBelongsToStore(t *testing.T) {
	ctx := t.Context()
	const pool = "us-east-1_test"
	password := strings.Repeat("界", 80) + "Aa1!"
	first, second := newCognitoTestStore(t), newCognitoTestStore(t)
	// A file that happens to have the special name is still a file.
	path := filepath.Join(t.TempDir(), InMemoryDB)
	durable, err := OpenCognitoStore(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = durable.Close() })
	for _, store := range []*CognitoStore{first, second, durable} {
		var filename string
		require.NoError(t, store.db.QueryRowContext(ctx, "SELECT file FROM pragma_database_list WHERE name='main'").Scan(&filename))
		require.Equal(t, store != durable, filename == "")
		require.NoError(t, store.UpsertPool(ctx, pool, "us-east-1"))
	}
	create := func(store *CognitoStore, name string) *CognitoUser {
		t.Helper()
		user, err := store.CreateUserIdentity(ctx, pool, name, "", password, "CONFIRMED", nil)
		require.NoError(t, err)
		require.True(t, user.credential.hasSRP())
		require.NotContains(t, user.credential.hash, password)
		require.True(t, store.passwordMatches(user, password))
		require.False(t, store.passwordMatches(user, password+"x"))
		return user
	}
	one, two := create(first, "same"), create(second, "same")
	another := create(first, "other")
	require.NotEqual(t, one.credential.hash, another.credential.hash)
	require.False(t, first.passwordMatches(two, password))
	require.False(t, second.passwordMatches(one, password))
	require.False(t, durable.passwordMatches(one, password))
	stored := create(durable, "same")
	requireStoredPassword(t, stored)
	require.False(t, first.passwordMatches(stored, password))
	require.NoError(t, first.Close())
	require.False(t, first.passwordMatches(one, password))
	reopened := newCognitoTestStore(t)
	found, err := reopened.PoolExists(ctx, pool)
	require.NoError(t, err)
	require.False(t, found)
	require.False(t, reopened.passwordMatches(one, password))

	require.NoError(t, durable.Close())
	restored, err := OpenCognitoStore(path)
	require.NoError(t, err)
	defer restored.Close()
	user, err := restored.LookupUserBySub(ctx, stored.Sub)
	require.NoError(t, err)
	require.True(t, restored.passwordMatches(user, password))
}
