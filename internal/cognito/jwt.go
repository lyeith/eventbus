// JWT signing and verification use one persisted RSA key pair per pool.
// Stable key IDs keep downstream JWKS caches valid across emulator restarts.
package cognito

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	rsaKeySize        = 2048
	rsaPublicExponent = 65537
	kidPrefixLen      = 16 // matches MockProvider mock.py:66
)

// SigningKey is a per-pool RSA keypair plus its derived `kid`.
type SigningKey struct {
	PoolID    string
	Kid       string
	Private   *rsa.PrivateKey
	Public    *rsa.PublicKey
	CreatedAt int64
}

// JWK is the JSON shape served at /.well-known/jwks.json. Field order in JSON
// is alphabetical via encoding/json, which matches the MockProvider output
// ordering closely enough that downstream consumers (PyJWT PyJWKClient,
// keyfunc.NewJWKSet) parse it identically.
type JWK struct {
	Kty string `json:"kty"`
	Alg string `json:"alg"`
	Use string `json:"use"`
	Kid string `json:"kid"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// JWKS wraps a slice of JWKs.
type JWKS struct {
	Keys []JWK `json:"keys"`
}

// BuildJWKS returns the JSON document published at
// /{pool}/.well-known/jwks.json. Shape matches mock.py:44-79 exactly.
func (s *CognitoStore) BuildJWKS(ctx context.Context, poolID string) ([]byte, error) {
	key, err := s.ensureSigningKey(ctx, poolID)
	if err != nil {
		return nil, err
	}
	jwk := PublicKeyToJWK(key.Public, key.Kid)
	doc := JWKS{Keys: []JWK{jwk}}
	return json.Marshal(doc)
}

// PublicKeyToJWK converts an RSA public key + kid into the JWK shape used in
// the published document. Modulus and exponent are big-endian, base64url
// without padding (RFC 7518 §6.3).
func PublicKeyToJWK(pub *rsa.PublicKey, kid string) JWK {
	n := pub.N.Bytes()
	// Right-strip leading zero bytes (unlikely with our keys, but conform to RFC).
	// RFC 7518 says the integer's big-endian representation MUST NOT have any
	// leading zero octets.
	for len(n) > 0 && n[0] == 0x00 {
		n = n[1:]
	}
	// Exponent (typically 65537 = 0x010001 = 3 bytes).
	e := bigEndianBytes(pub.E)
	return JWK{
		Kty: "RSA",
		Alg: "RS256",
		Use: "sig",
		Kid: kid,
		N:   base64.RawURLEncoding.EncodeToString(n),
		E:   base64.RawURLEncoding.EncodeToString(e),
	}
}

func bigEndianBytes(n int) []byte {
	if n == 0 {
		return []byte{0}
	}
	// Find minimum bytes to represent n big-endian without leading zeros.
	// AWS / RFC convention: 65537 → [0x01, 0x00, 0x01].
	bits := 0
	for x := n; x > 0; x >>= 8 {
		bits++
	}
	out := make([]byte, bits)
	for i := bits - 1; i >= 0; i-- {
		out[i] = byte(n & 0xff)
		n >>= 8
	}
	return out
}

func computeKid(pub *rsa.PublicKey) (string, error) {
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return "", fmt.Errorf("marshal pkix: %w", err)
	}
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:])[:kidPrefixLen], nil
}

// --- PEM encode/decode helpers ------------------------------------------

func encodePrivateKeyPEM(priv *rsa.PrivateKey) (string, error) {
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return "", err
	}
	block := &pem.Block{Type: "PRIVATE KEY", Bytes: der}
	return string(pem.EncodeToMemory(block)), nil
}

func encodePublicKeyPEM(pub *rsa.PublicKey) (string, error) {
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return "", err
	}
	block := &pem.Block{Type: "PUBLIC KEY", Bytes: der}
	return string(pem.EncodeToMemory(block)), nil
}

func decodePrivateKeyPEM(s string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(s))
	if block == nil {
		return nil, errors.New("no PEM block found in private key")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		// Fall back to PKCS#1 just in case some external tool wrote one.
		if k1, err1 := x509.ParsePKCS1PrivateKey(block.Bytes); err1 == nil {
			return k1, nil
		}
		return nil, err
	}
	rsaKey, ok := key.(*rsa.PrivateKey)
	if !ok {
		return nil, errors.New("expected RSA private key")
	}
	return rsaKey, nil
}

// VerifyAccessToken parses and verifies an access JWT minted by this service.
// `token_use` must be `"access"`; refresh and ID tokens are never accepted on
// user operations. Failures are bare so callers map them all to one refusal,
// as Cognito collapses signature/expiry/format problems.
func VerifyAccessToken(ctx context.Context, store *CognitoStore, issuerBase, tokenString string) (jwt.MapClaims, error) {
	claims, err := verifyIssuedToken(ctx, store, issuerBase, tokenString)
	if err != nil {
		return nil, err
	}
	if tokenUse, _ := claims["token_use"].(string); tokenUse != "access" {
		return nil, fmt.Errorf("token_use %q is not %q", tokenUse, "access")
	}
	return claims, nil
}

// verifyIssuedToken is the one signature check for tokens minted here. It
// reads `iss` without trusting it only to select the pool, which must be
// `<issuerBase>/<pool-id>` as Cognito's iss → JWKS convention implies, then
// verifies signature, issuer and expiry with that pool's persisted key.
func verifyIssuedToken(ctx context.Context, store *CognitoStore, issuerBase, tokenString string, options ...jwt.ParserOption) (jwt.MapClaims, error) {
	if store == nil {
		return nil, errors.New("nil cognito store")
	}
	if tokenString == "" {
		return nil, errors.New("empty token")
	}
	parser := jwt.NewParser(jwt.WithValidMethods([]string{"RS256"}))
	unverified, _, err := parser.ParseUnverified(tokenString, jwt.MapClaims{})
	if err != nil {
		return nil, fmt.Errorf("parse unverified: %w", err)
	}
	claims, ok := unverified.Claims.(jwt.MapClaims)
	if !ok {
		return nil, errors.New("claims not a map")
	}
	issRaw, _ := claims["iss"].(string)
	if issRaw == "" {
		return nil, errors.New("missing iss claim")
	}
	prefix := strings.TrimRight(issuerBase, "/") + "/"
	if !strings.HasPrefix(issRaw, prefix) {
		return nil, fmt.Errorf("iss %q does not start with %q", issRaw, prefix)
	}
	poolID := strings.TrimPrefix(issRaw, prefix)
	if poolID == "" || strings.Contains(poolID, "/") {
		return nil, fmt.Errorf("invalid pool id derived from iss %q", issRaw)
	}
	signing, err := store.loadSigningKey(ctx, poolID)
	if err != nil {
		return nil, fmt.Errorf("load signing key for pool %q: %w", poolID, err)
	}
	options = append([]jwt.ParserOption{jwt.WithValidMethods([]string{"RS256"}), jwt.WithIssuer(issRaw), jwt.WithTimeFunc(store.now)}, options...)
	verified, err := jwt.Parse(tokenString, func(t *jwt.Token) (interface{}, error) { return signing.Public, nil }, options...)
	if err != nil {
		return nil, fmt.Errorf("verify: %w", err)
	}
	if !verified.Valid {
		return nil, errors.New("token not valid")
	}
	verifiedClaims, ok := verified.Claims.(jwt.MapClaims)
	if !ok {
		return nil, errors.New("verified claims not a map")
	}
	if sub, _ := verifiedClaims["sub"].(string); sub == "" {
		return nil, errors.New("missing sub claim")
	}
	return verifiedClaims, nil
}

func decodePublicKeyPEM(s string) (*rsa.PublicKey, error) {
	block, _ := pem.Decode([]byte(s))
	if block == nil {
		return nil, errors.New("no PEM block found in public key")
	}
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	pub, ok := key.(*rsa.PublicKey)
	if !ok {
		return nil, errors.New("expected RSA public key")
	}
	return pub, nil
}

// --- Token issuance  --------------------------------------

// tokenGrant is the authentication a token belongs to. AuthTime is when the
// person authenticated (password and any challenge); OriginJTI is the jti of
// the refresh token issued with that authentication. Every access token
// minted from the grant, at sign-in or by REFRESH_TOKEN_AUTH, carries both,
// so a refresh renews iat and expiry but never the authentication time, and revoking the
// refresh token (RevokeToken) also revokes its access tokens, as in Cognito.
//
// Scope is empty for API sign-in, whose access tokens carry only
// aws.cognito.signin.user.admin. An OAuth grant records its granted scopes;
// they persist in the refresh token so renewals keep them. Nonce belongs to
// one authorization request and appears only in the ID token minted for it.
type tokenGrant struct {
	AuthTime    time.Time
	OriginJTI   string
	AuthVersion int64
	Scope       string
	Nonce       string
	// AMR lists the methods the person completed (completedFactors). Like
	// AuthTime it belongs to the authentication, so refreshing keeps it. It is
	// empty for custom authentication and for grants from before it was kept.
	AMR []string
}

// The amr values Cognito documents for the factors implemented here:
// https://docs.aws.amazon.com/cognito/latest/developerguide/cognito-user-pools-step-up-authentication.html
const (
	factorPassword = "pwd"
	factorTOTP     = "otp"
	factorSMS      = "sms"
	factorEmailOTP = "email_otp"
	factorsCombine = "mfa"
)

// completedFactors is the amr of a sign-in that took these distinct factors.
func completedFactors(factors ...string) []string {
	if len(factors) > 1 {
		return append(factors, factorsCombine)
	}
	return factors
}

const defaultAPIScope = "aws.cognito.signin.user.admin"

// accessScope is the access token's scope claim.
func (grant tokenGrant) accessScope() string {
	if grant.Scope == "" {
		return defaultAPIScope
	}
	return grant.Scope
}

// issuesIDToken reports whether the grant receives an ID token: always for
// API sign-in, and only with the openid scope for OAuth grants.
func (grant tokenGrant) issuesIDToken() bool {
	return grant.Scope == "" || scopeIncludes(grant.Scope, "openid")
}

func scopeIncludes(scope, required string) bool {
	for _, item := range strings.Fields(scope) {
		if item == required {
			return true
		}
	}
	return false
}

const authVersionClaim = "eventbus:auth_version"

func (grant tokenGrant) valid() error {
	if grant.AuthTime.IsZero() {
		return errors.New("authentication time required")
	}
	if strings.TrimSpace(grant.OriginJTI) == "" {
		return errors.New("origin jti required")
	}
	if grant.AuthVersion < 0 {
		return errors.New("invalid authentication version")
	}
	return nil
}

// tokenIssue is one response. Signing receives a single profile, key and
// timestamp, with no store or clock from which to read a different revision.
type tokenIssue struct {
	issuer, sub, username, email string
	client                       *CognitoClient
	attributes                   map[string]string
	grant                        tokenGrant
	key                          *SigningKey
	issuedAt                     time.Time
}

// The caller supplies token-specific claims. Identity and grant fields
// always take precedence over mutable profile attributes.
func (i *tokenIssue) sign(use string, ttl time.Duration, claims jwt.MapClaims) (string, error) {
	claims["sub"] = i.sub
	claims["iss"] = i.issuer
	claims["iat"] = i.issuedAt.Unix()
	claims["exp"] = i.issuedAt.Add(ttl).Unix()
	claims["token_use"] = use
	claims["auth_time"] = i.grant.AuthTime.Unix()
	claims[authVersionClaim] = i.grant.AuthVersion
	i.grant.setAMR(claims)
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = i.key.Kid
	signed, err := token.SignedString(i.key.Private)
	if err != nil {
		return "", fmt.Errorf("sign %s token: %w", use, err)
	}
	return signed, nil
}

func (i *tokenIssue) access(ttl time.Duration) (string, error) {
	claims := jwt.MapClaims{
		"username":   i.username,
		"client_id":  i.client.ID,
		"scope":      i.grant.accessScope(),
		"origin_jti": i.grant.OriginJTI,
		"jti":        newJTI(),
	}
	if !i.client.Native {
		claims["email"] = i.email
		claims["aud"] = i.client.ID
	}
	return i.sign("access", ttl, claims)
}

func (i *tokenIssue) id(ttl time.Duration) (string, error) {
	claims := make(jwt.MapClaims, len(i.attributes)+13)
	for name, value := range i.attributes {
		if IsReservedTokenClaim(name) {
			continue
		}
		switch name {
		case "email_verified", "phone_number_verified":
			if verified, err := strconv.ParseBool(value); err == nil {
				claims[name] = verified
			}
		default:
			claims[name] = value
		}
	}
	claims["aud"] = i.client.ID
	claims["cognito:username"] = i.username
	claims["origin_jti"] = i.grant.OriginJTI
	claims["jti"] = newJTI()
	if i.grant.Nonce != "" {
		claims["nonce"] = i.grant.Nonce
	}
	return i.sign("id", ttl, claims)
}

// Renewals retain the original authentication time and refresh identifier.
func (i *tokenIssue) refresh(ttl time.Duration) (string, error) {
	claims := jwt.MapClaims{
		"aud":       i.client.ID,
		"client_id": i.client.ID,
		"jti":       i.grant.OriginJTI,
	}
	if i.grant.Scope != "" {
		claims["scope"] = i.grant.Scope
	}
	return i.sign("refresh", ttl, claims)
}

// VerifyRefreshToken verifies a refresh JWT minted by this service for
// expectedClientID: `token_use=="refresh"` and audience/client binding. All
// failures are bare so callers report one refusal.
func VerifyRefreshToken(
	ctx context.Context,
	store *CognitoStore,
	issuerBase, expectedClientID, tokenString string,
) (jwt.MapClaims, error) {
	claims, err := verifyIssuedToken(ctx, store, issuerBase, tokenString, jwt.WithAudience(expectedClientID))
	if err != nil {
		return nil, err
	}
	if tokenUse, _ := claims["token_use"].(string); tokenUse != "refresh" {
		return nil, fmt.Errorf("token_use %q is not %q", tokenUse, "refresh")
	}
	if clientID, _ := claims["client_id"].(string); clientID != expectedClientID {
		return nil, errors.New("refresh token client does not match")
	}
	return claims, nil
}

// setAMR states the grant's methods. Without any it removes the claim, which
// a user attribute of that name could otherwise have supplied.
func (grant tokenGrant) setAMR(claims jwt.MapClaims) {
	delete(claims, "amr")
	if len(grant.AMR) != 0 {
		claims["amr"] = grant.AMR
	}
}

// grantOf returns the grant a verified refresh token belongs to. A token
// minted before refresh tokens carried `auth_time` falls back to its `iat`:
// this service mints refresh tokens only when a person authenticates and
// never rotates them, so `iat` is that authentication's time. A token with
// neither is refused rather than given a fresh age.
func grantOf(claims jwt.MapClaims) (tokenGrant, error) {
	jti, _ := claims["jti"].(string)
	if strings.TrimSpace(jti) == "" {
		return tokenGrant{}, errors.New("refresh token carries no jti")
	}
	version, err := authVersionOf(claims)
	if err != nil {
		return tokenGrant{}, err
	}
	scope, _ := claims["scope"].(string)
	var amr []string
	if values, ok := claims["amr"].([]any); ok {
		for _, value := range values {
			if method, ok := value.(string); ok {
				amr = append(amr, method)
			}
		}
	}
	for _, name := range []string{"auth_time", "iat"} {
		if value, ok := claims[name].(float64); ok && value > 0 {
			return tokenGrant{AuthTime: time.Unix(int64(value), 0).UTC(), OriginJTI: jti, AuthVersion: version, Scope: scope, AMR: amr}, nil
		}
	}
	return tokenGrant{}, errors.New("refresh token carries no authentication time")
}

// Earlier grants omitted the private account version and represent version
// zero. Present values must be non-negative integers, never coerced strings or
// truncated fractions. Verification callers compare this to current state.
func authVersionOf(claims jwt.MapClaims) (int64, error) {
	value, present := claims[authVersionClaim]
	if !present {
		return 0, nil
	}
	switch value := value.(type) {
	case int64:
		if value >= 0 {
			return value, nil
		}
	case float64:
		if value >= 0 && value < math.Exp2(63) && value == math.Trunc(value) {
			return int64(value), nil
		}
	case json.Number:
		if version, err := value.Int64(); err == nil && version >= 0 {
			return version, nil
		}
	}
	return 0, errors.New("invalid authentication version claim")
}

// errTokenRevoked is a token that verified but was revoked by GlobalSignOut,
// AdminUserGlobalSignOut or RevokeToken.
var errTokenRevoked = errors.New("token has been revoked")

func revokedByCutoff(version, cutoff, authTime int64) bool {
	return version == 0 && cutoff > 0 && authTime <= cutoff
}

// checkNotRevoked checks the legacy timestamp cutoff for version-zero accounts
// and per-grant refresh revocation. Versioned accounts use the callers' exact
// AuthVersion comparison, allowing fresh authentication in the same second as
// global sign-out. Offline JWT verification does not consult either state.
func (s *CognitoStore) checkNotRevoked(ctx context.Context, user *CognitoUser, authTime int64, originJTI string) error {
	if revokedByCutoff(user.AuthVersion, user.TokensRevokedBefore, authTime) {
		return errTokenRevoked
	}
	revoked, err := s.RefreshTokenRevoked(ctx, originJTI)
	if err != nil {
		return err
	}
	if revoked {
		return errTokenRevoked
	}
	return nil
}

// newJTI returns a fresh ULID for use as a token's `jti` claim. ULIDs are
// already in use for `sub` (users.go:newULIDSub) so reusing the
// same dependency is consistent.
func newJTI() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// Astronomically unlikely on a healthy host; fall back to a constant
		// so we never panic on a token mint. Tests never see this path.
		return "00000000000000000000000000"
	}
	// 16 random bytes hex-encoded → 32 chars. Compact and parseable by every
	// downstream JWT consumer we care about.
	return hex.EncodeToString(b[:])
}
