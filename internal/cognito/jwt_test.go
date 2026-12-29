package cognito

import (
	"context"
	"crypto/rsa"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"math"
	"math/big"
	"net/http"
	"testing"
	"time"

	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestEnsureSigningKey_PersistsAcrossRestart pins the design's stable-`kid`
// guarantee (§5c). If a fresh process opens the same DB and asks for the same
// pool, it must get the same kid back — otherwise downstream JWKS caches in
// cognito.py and cognito.go thrash on every eventbus restart.
func TestEnsureSigningKey_PersistsAcrossRestart(t *testing.T) {
	dbPath := t.TempDir() + "/restart.db"

	// First open: generate fresh key.
	store1, err := OpenCognitoStore(dbPath)
	require.NoError(t, err)
	require.NoError(t, store1.UpsertPool(t.Context(), "pool-A", "us-east-1"))
	key1, err := store1.EnsureSigningKey(context.Background(), "pool-A")
	require.NoError(t, err)
	require.NoError(t, store1.Close())

	require.Len(t, key1.Kid, 16, "kid must be 16 hex chars")

	// Second open of the same DB: must return the same kid + key material.
	store2, err := OpenCognitoStore(dbPath)
	require.NoError(t, err)
	defer func() { _ = store2.Close() }()

	key2, err := store2.EnsureSigningKey(context.Background(), "pool-A")
	require.NoError(t, err)
	assert.Equal(t, key1.Kid, key2.Kid, "kid must be stable across restarts")
	assert.Equal(t, key1.Public.N.Cmp(key2.Public.N), 0, "modulus must match across restarts")
	assert.Equal(t, key1.Public.E, key2.Public.E)
}

// TestEnsureSigningKey_PerPoolUnique verifies pools get distinct keys, so a
// token signed for pool A doesn't validate against pool B's JWKS.
func TestEnsureSigningKey_PerPoolUnique(t *testing.T) {
	store := newCognitoTestStore(t)
	ctx := context.Background()

	require.NoError(t, store.UpsertPool(t.Context(), "pool-A", "us-east-1"))
	require.NoError(t, store.UpsertPool(t.Context(), "pool-B", "us-east-1"))
	a, err := store.EnsureSigningKey(ctx, "pool-A")
	require.NoError(t, err)
	b, err := store.EnsureSigningKey(ctx, "pool-B")
	require.NoError(t, err)

	assert.NotEqual(t, a.Kid, b.Kid)
	assert.NotEqual(t, 0, a.Public.N.Cmp(b.Public.N))
}

// TestBuildJWKS_ShapeMatchesMockProvider asserts byte-level conformance to
// the mock.py:44-79 published shape so anything that already speaks
// MockProvider keeps working.
func TestBuildJWKS_ShapeMatchesMockProvider(t *testing.T) {
	store := newCognitoTestStore(t)
	require.NoError(t, store.UpsertPool(t.Context(), "local-pool-1", "us-east-1"))
	body, err := store.BuildJWKS(context.Background(), "local-pool-1")
	require.NoError(t, err)

	var doc JWKS
	require.NoError(t, json.Unmarshal(body, &doc))
	require.Len(t, doc.Keys, 1)

	jwk := doc.Keys[0]
	assert.Equal(t, "RSA", jwk.Kty)
	assert.Equal(t, "RS256", jwk.Alg)
	assert.Equal(t, "sig", jwk.Use)
	assert.Len(t, jwk.Kid, 16)
	assert.NotEmpty(t, jwk.N)
	assert.NotEmpty(t, jwk.E)

	// `n` must be base64url-no-pad and decode to a big-endian integer.
	nBytes, err := base64.RawURLEncoding.DecodeString(jwk.N)
	require.NoError(t, err, "n must be base64url-no-pad")
	require.NotEmpty(t, nBytes)
	require.NotEqual(t, byte(0x00), nBytes[0], "RFC 7518 §6.3 forbids leading zero")

	eBytes, err := base64.RawURLEncoding.DecodeString(jwk.E)
	require.NoError(t, err, "e must be base64url-no-pad")
	// Standard exponent 65537 is [0x01, 0x00, 0x01].
	assert.Equal(t, []byte{0x01, 0x00, 0x01}, eBytes)

	// Reconstruct the public key from the JWK and compare to the persisted one.
	loaded, err := store.LoadSigningKey(context.Background(), "local-pool-1")
	require.NoError(t, err)
	gotN := new(big.Int).SetBytes(nBytes)
	assert.Equal(t, 0, loaded.Public.N.Cmp(gotN), "modulus must match between JWKS and stored key")
}

// TestSignAndValidateAgainstJWKS is the end-to-end correctness check: sign a
// token with the persisted private key, then validate it via the published
// JWKS using the same library cognito.go would use in production
// (golang-jwt/jwt + keyfunc). If this passes, the Lambda authorizer's
// validation path will accept tokens minted by the dev service.
func TestSignAndValidateAgainstJWKS(t *testing.T) {
	_, ts, store := newCognitoTestServer(t)
	ctx := context.Background()

	const poolID = "local-pool-1"
	require.NoError(t, store.UpsertPool(t.Context(), poolID, "us-east-1"))
	signing, err := store.EnsureSigningKey(ctx, poolID)
	require.NoError(t, err)

	now := time.Now()
	claims := jwt.MapClaims{
		"sub":       "user-123",
		"email":     "alice@example.com",
		"iss":       ts.URL + "/" + poolID,
		"aud":       "client-xyz",
		"iat":       now.Unix(),
		"exp":       now.Add(time.Hour).Unix(),
		"token_use": "access",
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = signing.Kid
	signed, err := tok.SignedString(signing.Private)
	require.NoError(t, err)

	// Build a keyfunc backed by the live JWKS endpoint.
	jwksURL := ts.URL + "/" + poolID + "/.well-known/jwks.json"
	kf, err := keyfunc.NewDefault([]string{jwksURL})
	require.NoError(t, err)

	// Validate using the JWKS — required claims sub, email, exp, iat are
	// already present; standard validators handle exp/iat.
	parsed, err := jwt.Parse(signed, kf.Keyfunc, jwt.WithIssuer(ts.URL+"/"+poolID), jwt.WithAudience("client-xyz"), jwt.WithValidMethods([]string{"RS256"}))
	require.NoError(t, err)
	require.True(t, parsed.Valid)

	// Tamper-proof: a bogus signature must NOT validate.
	bad := signed[:len(signed)-4] + "AAAA"
	_, err = jwt.Parse(bad, kf.Keyfunc, jwt.WithIssuer(ts.URL+"/"+poolID), jwt.WithAudience("client-xyz"))
	assert.Error(t, err)

	// And a token signed by a *different* key for a different pool must
	// fail validation against the original pool's JWKS — guards against
	// cross-pool key bleed.
	require.NoError(t, store.UpsertPool(t.Context(), "other-pool", "us-east-1"))
	otherKey, err := store.EnsureSigningKey(ctx, "other-pool")
	require.NoError(t, err)
	other := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	other.Header["kid"] = otherKey.Kid
	otherSigned, err := other.SignedString(otherKey.Private)
	require.NoError(t, err)
	_, err = jwt.Parse(otherSigned, kf.Keyfunc, jwt.WithIssuer(ts.URL+"/"+poolID), jwt.WithAudience("client-xyz"))
	assert.Error(t, err)
}

// TestComputeKid_StableAcrossRuns is a tiny pin against the documented
// `sha256(DER-SPKI)[:16]` rule; if the constant ever changes, the JWKS
// shape contract with mock.py:66 silently breaks.
func TestComputeKid_StableAcrossRuns(t *testing.T) {
	// Use a fixed RSA modulus / exponent to keep the assertion deterministic.
	pub := &rsa.PublicKey{N: big.NewInt(0xDEADBEEF), E: 65537}
	kid1, err := computeKid(pub)
	require.NoError(t, err)
	kid2, err := computeKid(pub)
	require.NoError(t, err)
	assert.Equal(t, kid1, kid2)
	assert.Len(t, kid1, 16)
}

func TestAuthVersionClaim_LegacyAndStrictIntegerValidation(t *testing.T) {
	for _, test := range []struct {
		name   string
		claims jwt.MapClaims
		want   int64
		valid  bool
	}{
		{name: "legacy", claims: jwt.MapClaims{}, valid: true},
		{name: "zero", claims: jwt.MapClaims{authVersionClaim: float64(0)}, valid: true},
		{name: "current", claims: jwt.MapClaims{authVersionClaim: float64(4)}, want: 4, valid: true},
		{name: "json-number", claims: jwt.MapClaims{authVersionClaim: json.Number("9")}, want: 9, valid: true},
		{name: "negative", claims: jwt.MapClaims{authVersionClaim: float64(-1)}},
		{name: "fraction", claims: jwt.MapClaims{authVersionClaim: float64(1.5)}},
		{name: "string", claims: jwt.MapClaims{authVersionClaim: "0"}},
		{name: "null", claims: jwt.MapClaims{authVersionClaim: nil}},
		{name: "overflow", claims: jwt.MapClaims{authVersionClaim: math.Exp2(63)}},
		{name: "nan", claims: jwt.MapClaims{authVersionClaim: math.NaN()}},
	} {
		t.Run(test.name, func(t *testing.T) {
			version, err := authVersionOf(test.claims)
			if test.valid {
				require.NoError(t, err)
				assert.Equal(t, test.want, version)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestTokenSetUsesOneProfileAndIssueTime(t *testing.T) {
	ctx := t.Context()
	store := newCognitoTestStore(t)
	const pool, client = "us-east-1_issue", "issue-client"
	sub := seedClientPoolUser(t, store, pool, client, "previous@example.test", "Pass1!Word")
	proof, err := store.LookupUserBySub(ctx, sub)
	require.NoError(t, err)
	// Profile edits can land after password verification without changing
	// the authentication revision. A single issue must see one email.
	const current = "current@example.test"
	require.NoError(t, store.SetUserAttribute(ctx, sub, "email", current))
	_, err = store.EnsureSigningKey(ctx, pool)
	require.NoError(t, err)
	start := time.Unix(1800000000, 0)
	now := start
	handler := NewHandler(store, Options{IssuerBase: "http://localhost:4100", Clock: func() time.Time {
		now = now.Add(time.Second)
		return now
	}})
	grant := tokenGrant{AuthTime: start, AuthVersion: proof.AuthVersion, OriginJTI: newJTI()}
	admitted, err := store.LookupClient(ctx, client)
	require.NoError(t, err)
	tokens, err := handler.mintTokens(ctx, admitted, proof, grant, true)
	require.NoError(t, err)
	access := parseClaimsUnverified(t, tokens.Access)
	id := parseClaimsUnverified(t, tokens.ID)
	refresh := parseClaimsUnverified(t, tokens.Refresh)
	assert.Equal(t, current, access["email"])
	assert.Equal(t, current, id["email"])
	assert.Equal(t, access["iat"], id["iat"])
	assert.Equal(t, access["iat"], refresh["iat"])
	assert.Equal(t, access["origin_jti"], refresh["jti"])
	assert.Equal(t, access["origin_jti"], id["origin_jti"])
	assert.NotEqual(t, access["jti"], id["jti"])
}

func TestTokenSetRechecksRevocationAfterSnapshot(t *testing.T) {
	for _, target := range []string{"account", "grant", "deleted-client", "changed-client"} {
		t.Run(target, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			store := newCognitoTestStore(t)
			const pool, client = "us-east-1_recheck", "recheck-client"
			sub := seedClientPoolUser(t, store, pool, client, "recheck@example.test", "Pass1!Word")
			user, err := store.LookupUserBySub(ctx, sub)
			require.NoError(t, err)
			_, err = store.EnsureSigningKey(ctx, pool)
			require.NoError(t, err)
			grant := tokenGrant{AuthTime: store.now(), AuthVersion: user.AuthVersion, OriginJTI: newJTI()}
			// The clock is read after the snapshot, immediately before signing.
			// A writer must be able to commit here, and no token can escape.
			revoked := false
			handler := NewHandler(store, Options{IssuerBase: "http://localhost:4100", Clock: func() time.Time {
				if !revoked {
					revoked = true
					switch target {
					case "account":
						require.NoError(t, store.RevokeUserTokens(ctx, sub, grant.AuthTime.Unix()))
					case "grant":
						require.NoError(t, store.RevokeRefreshToken(ctx, grant.OriginJTI))
					case "deleted-client":
						deleted, err := store.DeleteClient(ctx, pool, client)
						require.NoError(t, err)
						require.True(t, deleted)
					case "changed-client":
						require.NoError(t, store.UpsertClient(ctx, client, pool, "replacement"))
					}
				}
				return grant.AuthTime
			}})
			admitted, err := store.LookupClient(ctx, client)
			require.NoError(t, err)
			set, err := handler.mintTokens(ctx, admitted, user, grant, true)
			require.True(t, revoked)
			require.ErrorIs(t, err, errAuthenticationInvalid)
			require.Empty(t, set)
		})
	}
}

func TestSignIDToken_ReservedClaimsCannotBeOverwrittenByAttributes(t *testing.T) {
	handler, ts, store := newCognitoTestServer(t)
	user := createAdminAuthUser(t, ts.URL, store, PoolSignInConfig{CaseSensitive: true}, "", true)
	for name, value := range map[string]string{
		"iss": "https://foreign.example", "aud": "foreign-client", "token_use": "access",
		"cognito:username": "someone-else", authVersionClaim: "0",
		"scope": "other", "nbf": "1", "nonce": "profile", "amr": "profile", "custom:role": "editor",
	} {
		require.NoError(t, store.SetUserAttribute(t.Context(), user.Sub, name, value))
	}
	grant := newTokenGrant()
	grant.AuthVersion = user.AuthVersion
	client, err := store.LookupClient(t.Context(), adminAuthClient)
	require.NoError(t, err)
	set, err := handler.mintTokens(t.Context(), client, user, grant, true)
	require.NoError(t, err)
	id := set.ID
	claims := parseClaimsUnverified(t, id)
	assert.Equal(t, "http://localhost:4100/"+adminAuthPool, claims["iss"])
	assert.Equal(t, adminAuthClient, claims["aud"])
	assert.Equal(t, "id", claims["token_use"])
	assert.Equal(t, user.Username, claims["cognito:username"])
	assert.Equal(t, float64(user.AuthVersion), claims[authVersionClaim])
	assert.Equal(t, "editor", claims["custom:role"])
	for _, name := range []string{"nonce", "nbf", "scope", "amr"} {
		assert.NotContains(t, claims, name)
	}
	_, err = VerifyAccessToken(t.Context(), store, "http://localhost:4100", id)
	require.Error(t, err)
}

func TestSigningKeysRequireExistingPoolAndDisappearWithParent(t *testing.T) {
	store := newCognitoTestStore(t)
	const poolID = "eu-west-1_signing-parent"
	key, err := store.EnsureSigningKey(t.Context(), poolID)
	require.ErrorIs(t, err, sql.ErrNoRows)
	assert.Nil(t, key)
	body, err := store.BuildJWKS(t.Context(), poolID)
	require.ErrorIs(t, err, sql.ErrNoRows)
	assert.Empty(t, body)
	for _, table := range []string{"pools", "clients", "signing_keys"} {
		var count int
		require.NoError(t, store.DB().QueryRow(`SELECT COUNT(*) FROM `+table).Scan(&count))
		assert.Zero(t, count, "unknown key requests must not provision %s", table)
	}

	require.NoError(t, store.UpsertPool(t.Context(), poolID, "eu-west-1"))
	key, err = store.EnsureSigningKey(t.Context(), poolID)
	require.NoError(t, err)
	require.NotNil(t, key)
	body, err = store.BuildJWKS(t.Context(), poolID)
	require.NoError(t, err)
	var document JWKS
	require.NoError(t, json.Unmarshal(body, &document))
	require.Len(t, document.Keys, 1)
	assert.Equal(t, key.Kid, document.Keys[0].Kid)
	pool, err := store.LookupPool(t.Context(), poolID)
	require.NoError(t, err)
	assert.Equal(t, "eu-west-1", pool.Region, "key creation preserves the parent's region")

	deleted, err := store.DeletePool(t.Context(), poolID)
	require.NoError(t, err)
	require.True(t, deleted)
	_, err = store.LoadSigningKey(t.Context(), poolID)
	require.ErrorIs(t, err, sql.ErrNoRows)
	_, err = store.EnsureSigningKey(t.Context(), poolID)
	require.ErrorIs(t, err, sql.ErrNoRows)
	body, err = store.BuildJWKS(t.Context(), poolID)
	require.ErrorIs(t, err, sql.ErrNoRows)
	assert.Empty(t, body)
	for _, table := range []string{"pools", "signing_keys"} {
		var count int
		require.NoError(t, store.DB().QueryRow(`SELECT COUNT(*) FROM `+table).Scan(&count))
		assert.Zero(t, count, "a deleted parent must not be recreated by its signing-key endpoint")
	}
}

func TestServeJWKSUnknownPoolDoesNotProvisionResources(t *testing.T) {
	_, server, store := newCognitoTestServer(t)
	response, err := http.Get(server.URL + "/eu-west-1_unknown/.well-known/jwks.json")
	require.NoError(t, err)
	defer response.Body.Close()
	assert.Equal(t, http.StatusNotFound, response.StatusCode)
	for _, table := range []string{"pools", "clients", "signing_keys"} {
		var count int
		require.NoError(t, store.DB().QueryRow(`SELECT COUNT(*) FROM `+table).Scan(&count))
		assert.Zero(t, count, "unknown JWKS requests must not provision %s", table)
	}
}
