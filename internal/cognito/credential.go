package cognito

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// Direct and SRP verification belong to one account revision. Keep their
// stored forms private, including on user snapshots returned to callers.
type passwordCredential struct {
	hash, salt, verifier string
}

func (c passwordCredential) hasSRP() bool {
	return c.salt != "" && c.verifier != ""
}

func (c passwordCredential) offersPassword() bool {
	// Legacy users can have just a hash. Unissued invitations have only SRP.
	return c.hash != "" || c.hasSRP()
}

// A password is derived outside the write lock. Only then may the account
// operation start, against the pool whose rules admitted it. Passwordless
// creation opens the same transaction with empty credential fields.
type credentialWrite struct {
	store *CognitoStore
	tx    *sql.Tx
	passwordCredential
}

func generatePolicyPassword(policy *PasswordPolicy) (string, error) {
	length := 24
	if policy != nil && policy.MinLength > length {
		length = policy.MinLength
	}
	if length > 256 {
		return "", errors.New("failed to generate temporary password")
	}
	entropy := make([]byte, length)
	if _, err := rand.Read(entropy); err != nil {
		return "", errors.New("failed to generate temporary password")
	}
	password := "Aa1!" + base64.RawURLEncoding.EncodeToString(entropy)[:length-4]
	if message := lifecyclePasswordValidation(password, policy); message != "" {
		return "", workflowCodeError("InvalidPasswordException", message)
	}
	return password, nil
}

// Only a generated, suppressed invitation has a temporary password that
// nobody receives. Generate it here so it never reaches a delivery caller.
// The account must still offer its own SRP challenge until a password is set.
func (s *CognitoStore) beginInitialWrite(ctx context.Context, pool *CognitoPool, username, password, status string) (*credentialWrite, error) {
	if password != "" {
		return s.beginPasswordWrite(ctx, pool, username, password)
	}
	if status != "FORCE_CHANGE_PASSWORD" {
		return s.beginAccountWrite(ctx, pool, passwordCredential{})
	}
	temporary, err := generatePolicyPassword(pool.PasswordPolicy)
	if err != nil {
		return nil, err
	}
	salt, verifier, err := makeSRPCredentials(pool.ID, username, temporary)
	if err != nil {
		return nil, err
	}
	return s.beginAccountWrite(ctx, pool, passwordCredential{salt: salt, verifier: verifier})
}

func (s *CognitoStore) beginPasswordWrite(ctx context.Context, pool *CognitoPool, username, password string) (*credentialWrite, error) {
	if password == "" {
		return nil, errors.New("password required")
	}
	passwords := s.passwordVerifier()
	if passwords == nil {
		return nil, sql.ErrConnDone
	}
	hash, err := passwords.hash(password)
	if err != nil {
		return nil, err
	}
	salt, verifier, err := makeSRPCredentials(pool.ID, username, password)
	if err != nil {
		return nil, err
	}
	return s.beginAccountWrite(ctx, pool, passwordCredential{hash: hash, salt: salt, verifier: verifier})
}

func (s *CognitoStore) beginAccountWrite(ctx context.Context, pool *CognitoPool, credential passwordCredential) (*credentialWrite, error) {
	s.mu.Lock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	write := credentialWrite{store: s, tx: tx, passwordCredential: credential}
	if err := pool.checkSource(ctx, tx); err != nil {
		write.close()
		return nil, err
	}
	return &write, nil
}

// Every replacement installs the complete credential. The transition
// decides which proof, grant revision, lockout and session rules apply.
// Only administrative operations may act without a current user proof.
type passwordChange uint8

const (
	selfServiceChange passwordChange = iota + 1
	adminTemporary
	adminPermanent
	recoveryCompletion
	invitationCompletion
)

func (w *credentialWrite) replace(ctx context.Context, user *CognitoUser, change passwordChange) error {
	now := w.store.now().Unix()
	query := `UPDATE users SET password_hash=?,srp_salt=?,srp_verifier=?,
		password_changed_at=?,updated_at=MAX(updated_at,?)`
	args := []any{w.hash, w.salt, w.verifier, now, now}
	switch change {
	case selfServiceChange:
		// Preserve status and grants.
	case adminTemporary:
		query += ",status='FORCE_CHANGE_PASSWORD',auth_version=auth_version+1"
	case adminPermanent, recoveryCompletion, invitationCompletion:
		query += ",status='CONFIRMED',auth_version=auth_version+1"
	default:
		return errors.New("unknown password change")
	}
	if change == invitationCompletion {
		// Completing a challenge publishes its validated profile while
		// leaving the self-service ChangePassword attempt limit alone.
		query += ",email=?"
		args = append(args, user.Email)
	} else {
		query += ",password_failures=0,password_locked_until=0"
	}
	query += " WHERE sub=? AND pool_id=? AND username=?"
	args = append(args, user.Sub, user.PoolID, user.Username)
	admin := change == adminTemporary || change == adminPermanent
	if !admin {
		query += " AND enabled=1 AND auth_version=?"
		args = append(args, user.AuthVersion)
	}
	result, err := w.tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		if admin {
			return sql.ErrNoRows
		}
		return errTokenRevoked
	}
	if admin || change == recoveryCompletion {
		_, err = w.tx.ExecContext(ctx, `DELETE FROM challenge_sessions WHERE sub=?`, user.Sub)
	}
	return err
}

func (w *credentialWrite) close() {
	_ = w.tx.Rollback()
	w.store.mu.Unlock()
}

// One choice at store creation covers every password write and comparison.
// Request fields and stored hash bytes cannot select the verifier.
type passwordVerifier interface {
	hash(password string) (string, error)
	matches(hash, password string) bool
}

// Close drops the store's reference to the verifier. Copy it under the
// lock, then do all hashing and comparisons outside the critical section.
func (s *CognitoStore) passwordVerifier() passwordVerifier {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.passwords
}

func (s *CognitoStore) passwordMatches(user *CognitoUser, password string) bool {
	passwords := s.passwordVerifier()
	return passwords != nil && user.credential.hash != "" && password != "" && passwords.matches(user.credential.hash, password)
}

// Seeding an existing identity keeps a matching credential. Backfill only
// missing SRP material for old bcrypt rows, preserving expiry, timestamps
// and grants. A different password goes through the normal reset operation.
func (s *CognitoStore) ensureUserPassword(ctx context.Context, user *CognitoUser, password string) error {
	if !s.passwordMatches(user, password) {
		return s.SetUserPassword(ctx, user.Sub, password, "CONFIRMED")
	}
	if user.credential.hasSRP() {
		return nil
	}
	salt, verifier, err := makeSRPCredentials(user.PoolID, user.Username, password)
	if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE users SET srp_salt=?,srp_verifier=?
		WHERE sub=? AND password_hash=? AND auth_version=?`, salt, verifier, user.Sub, user.credential.hash, user.AuthVersion)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return errTokenRevoked
	}
	return nil
}

type storedPasswords struct{}

// Legacy short-password hashes keep their existing bcrypt representation.
// Cognito permits passwords beyond bcrypt's 72-byte input limit; an explicit
// prefix distinguishes the SHA-256 prehash used for those credentials.
const digestPasswordPrefix = "eventbus-sha256:"

func (storedPasswords) hash(password string) (string, error) {
	input := password
	prefix := ""
	if len(password) > 72 {
		input = passwordDigest(password)
		prefix = digestPasswordPrefix
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(input), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return prefix + string(hash), nil
}

func (storedPasswords) matches(hash, password string) bool {
	if strings.HasPrefix(hash, digestPasswordPrefix) {
		hash = strings.TrimPrefix(hash, digestPasswordPrefix)
		password = passwordDigest(password)
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}

func passwordDigest(password string) string {
	sum := sha256.Sum256([]byte(password))
	return hex.EncodeToString(sum[:])
}
