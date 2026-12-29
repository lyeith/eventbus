// Same-package test helpers for challenge sessions, database inspection and grants.
package cognito

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Fixture sessions use the same conditional insert as the HTTP entry points.
// Load the current account revision so tests can sign out between sessions.
func seedStoredChallenge(t *testing.T, store *CognitoStore, session, sub, clientID, name string, ttl time.Duration, state string) {
	t.Helper()
	client, err := store.LookupClient(t.Context(), clientID)
	require.NoError(t, err)
	user, err := store.LookupUserBySub(t.Context(), sub)
	require.NoError(t, err)
	require.NoError(t, store.insertChallenge(t.Context(), session, client, user, name, ttl, state))
}

// MarkChallengeSessionUsed flips `used=1`. Idempotent: re-marking an already-
// used row is a no-op (UPDATE with no rows affected returns nil).
func (s *CognitoStore) MarkChallengeSessionUsed(ctx context.Context, sessionID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE challenge_sessions SET used = 1 WHERE session = ?`, sessionID)
	return err
}

// DB exposes storage only to same-package tests. Production callers use domain operations.
func (s *CognitoStore) DB() *sql.DB { return s.db }

// Fixture grants use wall time; production issuance uses the store clock.
func newTokenGrant() tokenGrant { return tokenGrant{AuthTime: time.Now(), OriginJTI: newJTI()} }
