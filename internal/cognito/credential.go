package cognito

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// A password is derived outside the write lock. Only then may the account
// operation start, against the pool whose rules admitted it. Passwordless
// creation opens the same transaction with empty credential fields.
type credentialWrite struct {
	store                *CognitoStore
	tx                   *sql.Tx
	hash, salt, verifier string
}

func (s *CognitoStore) beginPasswordWrite(ctx context.Context, pool *CognitoPool, username, password string) (*credentialWrite, error) {
	if password == "" {
		return nil, errors.New("password required")
	}
	hash, err := hashUserPassword(password)
	if err != nil {
		return nil, err
	}
	salt, verifier, err := makeSRPCredentials(pool.ID, username, password)
	if err != nil {
		return nil, err
	}
	return s.beginAccountWrite(ctx, pool, credentialWrite{hash: hash, salt: salt, verifier: verifier})
}

func (s *CognitoStore) beginAccountWrite(ctx context.Context, pool *CognitoPool, write credentialWrite) (*credentialWrite, error) {
	s.mu.Lock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	write.store, write.tx = s, tx
	if err := pool.checkSource(ctx, tx); err != nil {
		write.close()
		return nil, err
	}
	return &write, nil
}

func (w *credentialWrite) close() {
	_ = w.tx.Rollback()
	w.store.mu.Unlock()
}

// Legacy short-password hashes keep their existing bcrypt representation.
// Cognito permits passwords beyond bcrypt's 72-byte input limit; an explicit
// prefix distinguishes the SHA-256 prehash used for those credentials.
const digestPasswordPrefix = "eventbus-sha256:"

func hashUserPassword(password string) (string, error) {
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

func compareUserPasswordHash(hash, password string) error {
	if strings.HasPrefix(hash, digestPasswordPrefix) {
		hash = strings.TrimPrefix(hash, digestPasswordPrefix)
		password = passwordDigest(password)
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password))
}

func passwordDigest(password string) string {
	sum := sha256.Sum256([]byte(password))
	return hex.EncodeToString(sum[:])
}
