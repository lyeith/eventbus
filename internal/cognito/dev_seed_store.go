// Development harness seed persistence preserves deterministic identities and
// fixture credentials through the shared Cognito identity/password operations.
package cognito

import (
	"context"
	"database/sql"
	"errors"
)

// UpsertSeedUser preserves identity and lifecycle state when reapplying the
// same credential. Plaintext exists only during hashing and SRP provisioning.
func (s *CognitoStore) UpsertSeedUser(ctx context.Context, poolID, username, email, plaintext string, mfaEnabled bool) (string, error) {
	if username == "" {
		username = email
	}
	lookup := identityLookup{use: seedName, identifier: username, seedEmail: email}
	user, config, err := s.resolveIdentity(ctx, poolID, lookup)
	created := false
	if errors.Is(err, sql.ErrNoRows) {
		user, err = s.CreateUserIdentity(ctx, poolID, username, email, plaintext, "CONFIRMED", nil)
		created = err == nil
		if errors.Is(err, errUsernameExists) {
			// A concurrent creator may have won. Resolve the winner once.
			// A conflicting key without a matching fixture is not retriable.
			user, config, err = s.resolveIdentity(ctx, poolID, lookup)
			if errors.Is(err, sql.ErrNoRows) {
				return "", errUsernameExists
			}
		}
	}
	if errors.Is(err, errAdminPoolMissing) {
		return "", sql.ErrNoRows
	}
	if err != nil {
		return "", err
	}
	// Successful creation already persisted bcrypt and SRP credentials for this
	// password. Existing users (including concurrent-create retries) still need
	// comparison before preserving lifecycle state or replacing credentials.
	samePassword := created || compareUserPasswordHash(user.PasswordHash, plaintext) == nil
	if !samePassword {
		if err = s.SetUserPassword(ctx, user.Sub, plaintext, "CONFIRMED"); err != nil {
			return "", err
		}
	} else if user.SRPSalt == "" || user.SRPVerifier == "" {
		// Adding a verifier for an unchanged legacy password must not renew its
		// temporary lifetime, change profile timestamps or revoke existing grants.
		salt, verifier, err := makeSRPCredentials(user.PoolID, user.Username, plaintext)
		if err != nil {
			return "", err
		}
		result, err := s.db.ExecContext(ctx, `UPDATE users SET srp_salt=?,srp_verifier=? WHERE sub=? AND password_hash=? AND auth_version=?`, salt, verifier, user.Sub, user.PasswordHash, user.AuthVersion)
		if err != nil {
			return "", err
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return "", err
		}
		if changed == 0 {
			return "", errTokenRevoked
		}
	}
	if !created && email != "" && normalizeSignIn(email, config) != user.Email {
		if err = s.SetUserAttribute(ctx, user.Sub, "email", email); err != nil {
			return "", err
		}
	}
	_, err = s.db.ExecContext(ctx, `UPDATE users SET mfa_enabled=?,updated_at=MAX(updated_at,?) WHERE sub=? AND mfa_enabled!=?`, boolToInt(mfaEnabled), s.now().Unix(), user.Sub, boolToInt(mfaEnabled))

	return user.Sub, err
}
