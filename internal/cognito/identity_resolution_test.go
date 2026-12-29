package cognito

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestIdentityResolutionMatchesStorageCaseRules(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx := t.Context()
	const address = "Éva@Example.org"
	for _, tc := range []struct {
		pool   string
		config PoolSignInConfig
	}{
		{"alias", PoolSignInConfig{EmailAlias: true}},
		{"email", PoolSignInConfig{EmailAsUsername: true}},
		{"sensitive", PoolSignInConfig{CaseSensitive: true, EmailAsUsername: true}},
	} {
		t.Run(tc.pool, func(t *testing.T) {
			require.NoError(t, store.UpsertPool(ctx, tc.pool, "us-east-1"))
			require.NoError(t, store.SetPoolSignInConfig(ctx, tc.pool, tc.config))
			account, err := store.CreatePasswordlessUser(ctx, tc.pool, "Éva", address, "CONFIRMED", map[string]string{"email_verified": "true"})
			require.NoError(t, err)
			resolved, err := store.ResolveSignInUser(ctx, tc.pool, address)
			require.NoError(t, err)
			require.Equal(t, account.Sub, resolved.Sub)
			admin, err := store.LookupPoolUser(ctx, tc.pool, address)
			require.NoError(t, err)
			require.Equal(t, account.Sub, admin.Sub)
			_, err = store.ResolveSignInUser(ctx, tc.pool, account.Sub)
			require.ErrorIs(t, err, sql.ErrNoRows, "a subject is not a configured login")
			if tc.config.CaseSensitive {
				_, err = store.ResolveSignInUser(ctx, tc.pool, "éva@example.org")
				require.ErrorIs(t, err, sql.ErrNoRows)
			} else {
				// Older stores retained mixed ASCII case in their email column.
				_, err = store.db.ExecContext(ctx, "UPDATE users SET email='éva@Example.org' WHERE sub=?", account.Sub)
				require.NoError(t, err)
				resolved, err = store.ResolveSignInUser(ctx, tc.pool, "éva@example.org")
				require.NoError(t, err)
				require.Equal(t, account.Sub, resolved.Sub)
			}
		})
	}
}

func TestIdentityResolutionNamePrecedence(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx := t.Context()
	require.NoError(t, store.UpsertPool(ctx, "pool", "us-east-1"))
	require.NoError(t, store.SetPoolSignInConfig(ctx, "pool", PoolSignInConfig{EmailAlias: true}))
	const alias = "alias@example.org"
	first, err := store.CreatePasswordlessUser(ctx, "pool", "first", alias, "CONFIRMED", map[string]string{"email_verified": "true"})
	require.NoError(t, err)
	second, err := store.CreatePasswordlessUser(ctx, "pool", first.Sub, "", "CONFIRMED", nil)
	require.NoError(t, err)
	third, err := store.CreatePasswordlessUser(ctx, "pool", alias, "", "CONFIRMED", nil)
	require.NoError(t, err)

	// Only admin gives the exact subject priority over a canonical username.
	admin, err := store.LookupPoolUser(ctx, "pool", first.Sub)
	require.NoError(t, err)
	require.Equal(t, first.Sub, admin.Sub)
	login, err := store.ResolveSignInUser(ctx, "pool", first.Sub)
	require.NoError(t, err)
	require.Equal(t, second.Sub, login.Sub)
	// Both give canonical names priority over verified aliases.
	admin, err = store.LookupPoolUser(ctx, "pool", alias)
	require.NoError(t, err)
	require.Equal(t, third.Sub, admin.Sub)
	login, err = store.ResolveSignInUser(ctx, "pool", alias)
	require.NoError(t, err)
	require.Equal(t, third.Sub, login.Sub)
	// Seeding a different username cannot adopt the owner of the email alias.
	_, _, err = store.resolveIdentity(ctx, "pool", identityLookup{use: seedName, identifier: "new", seedEmail: alias})
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func TestIdentityResolutionSeedReapply(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	require.NoError(t, store.UpsertPool(ctx, "pool", "us-east-1"))
	require.NoError(t, store.SetPoolSignInConfig(ctx, "pool", PoolSignInConfig{EmailAsUsername: true}))
	const email = "Éva@Example.org"
	sub, err := store.UpsertSeedUser(ctx, "pool", "", email, "FixturePass1!", false)
	require.NoError(t, err)
	again, err := store.UpsertSeedUser(ctx, "pool", "", email, "FixturePass1!", false)
	require.NoError(t, err)
	require.Equal(t, sub, again)
}

func TestIdentityResolutionSeedConflictWithoutMatchingUser(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	require.NoError(t, store.UpsertPool(ctx, "pool", "us-east-1"))
	// An older schema can reject an address even where the current pool
	// names users only by username. Never adopt another fixture or recurse.
	_, err := store.db.ExecContext(ctx, `CREATE UNIQUE INDEX legacy_address ON users(pool_id,email)`)
	require.NoError(t, err)
	owner, err := store.CreatePasswordlessUser(ctx, "pool", "owner", "same@example.org", "CONFIRMED", nil)
	require.NoError(t, err)
	_, err = store.UpsertSeedUser(ctx, "pool", "other", "same@example.org", "FixturePass1!", false)
	require.ErrorIs(t, err, errUsernameExists)
	current, err := store.LookupUserBySub(ctx, owner.Sub)
	require.NoError(t, err)
	require.Equal(t, owner, current)
}

func TestPoolSignInConfigFirstUserHasPriority(t *testing.T) {
	store, path := newCognitoTestStore(t)
	ctx := t.Context()
	require.NoError(t, store.UpsertPool(ctx, "pool", "us-east-1"))
	writer, err := OpenCognitoStore(path)
	require.NoError(t, err)
	defer writer.Close()
	tx, err := writer.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO users(sub,pool_id,email,username,username_key,created_at) VALUES ('sub','pool','','Alice','Alice',1)`)
	require.NoError(t, err)
	changed := make(chan error, 1)
	go func() {
		changed <- store.SetPoolSignInConfig(ctx, "pool", PoolSignInConfig{EmailAsUsername: true})
	}()
	require.NoError(t, tx.Commit())
	require.ErrorIs(t, <-changed, errPoolSignInConfigImmutable)
	original := PoolSignInConfig{CaseSensitive: true}
	require.NoError(t, store.SetPoolSignInConfig(ctx, "pool", original))
	cfg, err := store.GetPoolSignInConfig(ctx, "pool")
	require.NoError(t, err)
	require.Equal(t, original, cfg)
	require.ErrorIs(t, store.SetPoolSignInConfig(ctx, "missing", original), sql.ErrNoRows)
}
