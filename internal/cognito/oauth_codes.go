// Authorization codes issued by managed login and redeemed at the token
// endpoint. SQLite stores only a digest; each code is single-use and short-lived.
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
	"time"
)

// authorizationCodeTTL matches Cognito: an authorization code is valid for
// five minutes.
const authorizationCodeTTL = 5 * time.Minute

const authorizationCodesTable = `CREATE TABLE IF NOT EXISTS authorization_codes (
	code_digest TEXT PRIMARY KEY,
	pool_id TEXT NOT NULL,
	client_id TEXT NOT NULL,
	sub TEXT NOT NULL,
	auth_version INTEGER NOT NULL,
	auth_time INTEGER NOT NULL,
	redirect_uri TEXT NOT NULL,
	scope TEXT NOT NULL,
	nonce TEXT NOT NULL DEFAULT '',
	code_challenge TEXT NOT NULL DEFAULT '',
	used INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL
)`

// authorizationCode is what a code grant binds: the authenticated account
// revision, the authorization request and its PKCE challenge.
type authorizationCode struct {
	PoolID, ClientID, Sub string
	AuthVersion           int64
	AuthTime              time.Time
	RedirectURI           string
	Scope                 string
	Nonce                 string
	AMR                   []string
	CodeChallenge         string
	ExpiresAt             int64
}

var (
	errAuthorizationCodeInvalid = errors.New("authorization code is invalid, used or expired")
)

func authorizationCodeDigest(code string) string {
	sum := sha256.Sum256([]byte(code))
	return hex.EncodeToString(sum[:])
}

// createAuthorizationCode records a code for an enabled user at the given
// account revision. A disable or credential reset racing sign-in leaves no
// code: the insert selects the user row it binds.
func (s *CognitoStore) createAuthorizationCode(ctx context.Context, grant authorizationCode) (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	code := base64.RawURLEncoding.EncodeToString(raw)
	now := s.now()
	result, err := s.db.ExecContext(ctx, `INSERT INTO authorization_codes
		(code_digest,pool_id,client_id,sub,auth_version,auth_time,redirect_uri,scope,nonce,code_challenge,amr,used,created_at,expires_at)
		SELECT ?,pool_id,?,sub,auth_version,?,?,?,?,?,?,0,?,? FROM users WHERE sub=? AND pool_id=? AND enabled=1 AND auth_version=?`,
		authorizationCodeDigest(code), grant.ClientID, grant.AuthTime.Unix(), grant.RedirectURI, grant.Scope, grant.Nonce, grant.CodeChallenge, strings.Join(grant.AMR, " "),
		now.Unix(), now.Add(authorizationCodeTTL).Unix(), grant.Sub, grant.PoolID, grant.AuthVersion)
	if err != nil {
		return "", err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return "", err
	}
	if count != 1 {
		return "", errAuthenticationInvalid
	}
	return code, nil
}

// consumeAuthorizationCode marks the client's code used and returns its grant.
// A code presented by its own client is spent even if a later check (redirect
// URI or PKCE verifier) fails, so it can never be redeemed twice.
func (s *CognitoStore) consumeAuthorizationCode(ctx context.Context, code, clientID string) (*authorizationCode, error) {
	var grant authorizationCode
	var authTime int64
	var amr string
	err := s.db.QueryRowContext(ctx, `UPDATE authorization_codes SET used=1
		WHERE code_digest=? AND client_id=? AND used=0
		RETURNING pool_id,client_id,sub,auth_version,auth_time,redirect_uri,scope,nonce,code_challenge,amr,expires_at`,
		authorizationCodeDigest(code), clientID).Scan(&grant.PoolID, &grant.ClientID, &grant.Sub, &grant.AuthVersion, &authTime,
		&grant.RedirectURI, &grant.Scope, &grant.Nonce, &grant.CodeChallenge, &amr, &grant.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errAuthorizationCodeInvalid
	}
	if err != nil {
		return nil, err
	}
	if grant.ExpiresAt <= s.now().Unix() {
		return nil, errAuthorizationCodeInvalid
	}
	grant.AuthTime = time.Unix(authTime, 0).UTC()
	grant.AMR = strings.Fields(amr)
	return &grant, nil
}

// DeleteExpiredAuthorizationCodes reaps used and unused codes past expiry.
func (s *CognitoStore) DeleteExpiredAuthorizationCodes(ctx context.Context, now int64) (int, error) {
	result, err := s.db.ExecContext(ctx, `DELETE FROM authorization_codes WHERE expires_at < ?`, now)
	if err != nil {
		return 0, err
	}
	count, err := result.RowsAffected()
	return int(count), err
}
