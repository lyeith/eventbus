// Managed-login OAuth 2.0 and OpenID Connect endpoints: discovery, authorize,
// token, userInfo, revoke and logout. EventBus serves them for every pool at
// its issuer base rather than at a per-pool user pool domain; the local
// sign-in page itself lives in dev_managed_login.go.
package cognito

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/rs/zerolog/log"
)

const (
	oauthFormBodyLimit = 64 << 10
	openIDSuffix       = "/.well-known/openid-configuration"
)

// ServeOpenIDConfiguration serves /<pool-id>/.well-known/openid-configuration
// beside the JWKS, so relying parties discover the issuer they verify.
func (s *Handler) ServeOpenIDConfiguration(w http.ResponseWriter, r *http.Request) {
	if s.cognito == nil {
		http.Error(w, "cognito store not configured", http.StatusServiceUnavailable)
		return
	}
	poolID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/"), openIDSuffix)
	if poolID == "" || strings.Contains(poolID, "/") || !strings.HasSuffix(r.URL.Path, openIDSuffix) {
		http.NotFound(w, r)
		return
	}
	if _, err := s.cognito.LookupPool(r.Context(), poolID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		log.Error().Err(err).Str("pool", poolID).Msg("Failed to load OpenID configuration")
		http.Error(w, "failed to load OpenID configuration", http.StatusInternalServerError)
		return
	}
	base := strings.TrimRight(s.issuerBase, "/")
	issuer := s.poolIssuer(poolID)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"authorization_endpoint":                base + "/oauth2/authorize",
		"end_session_endpoint":                  base + "/logout",
		"id_token_signing_alg_values_supported": []string{"RS256"},
		"issuer":                                issuer,
		"jwks_uri":                              issuer + "/.well-known/jwks.json",
		"response_types_supported":              []string{"code"},
		"revocation_endpoint":                   base + "/oauth2/revoke",
		"scopes_supported":                      []string{"openid", "email", "phone", "profile"},
		"subject_types_supported":               []string{"public"},
		"token_endpoint":                        base + "/oauth2/token",
		"token_endpoint_auth_methods_supported": []string{"client_secret_basic", "client_secret_post"},
		"userinfo_endpoint":                     base + "/oauth2/userInfo",
	})
}

// ServeManagedLogin dispatches the managed-login endpoints.
func (s *Handler) ServeManagedLogin(w http.ResponseWriter, r *http.Request) {
	if s.cognito == nil {
		http.Error(w, "cognito store not configured", http.StatusServiceUnavailable)
		return
	}
	type route struct {
		methods []string
		serve   http.HandlerFunc
	}
	routes := map[string]route{
		"/oauth2/authorize": {[]string{http.MethodGet}, s.serveAuthorize},
		"/oauth2/token":     {[]string{http.MethodPost}, s.serveToken},
		"/oauth2/userInfo":  {[]string{http.MethodGet, http.MethodPost}, s.serveUserInfo},
		"/oauth2/revoke":    {[]string{http.MethodPost}, s.serveRevoke},
		"/login":            {[]string{http.MethodGet, http.MethodPost}, s.serveLoginPage},
		"/logout":           {[]string{http.MethodGet}, s.serveLogout},
	}
	selected, ok := routes[r.URL.Path]
	if !ok {
		http.NotFound(w, r)
		return
	}
	if !containsString(selected.methods, r.Method) {
		w.Header().Set("Allow", strings.Join(selected.methods, ", "))
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	selected.serve(w, r)
}

// authorizationRequest is a validated /oauth2/authorize or /login request.
type authorizationRequest struct {
	client        *CognitoClient
	redirectURI   string
	state         string
	nonce         string
	scope         string
	codeChallenge string
	loginHint     string
}

// authorizationFailure is an authorization error. Without a trusted
// redirectURI (unknown client or unregistered redirect) it is shown as an
// error page; otherwise it is returned to the client's redirect URI.
type authorizationFailure struct {
	redirectURI, state, code, description string
}

// parseAuthorizationRequest validates the parameters /oauth2/authorize and
// /login share. Federation parameters are explicit errors, not ignored.
func (s *Handler) parseAuthorizationRequest(ctx context.Context, values url.Values) (*authorizationRequest, *authorizationFailure, error) {
	clientID, redirectURI := values.Get("client_id"), values.Get("redirect_uri")
	if clientID == "" {
		return nil, &authorizationFailure{code: "invalid_request", description: "client_id is required"}, nil
	}
	client, err := s.cognito.LookupClient(ctx, clientID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &authorizationFailure{code: "invalid_request", description: "client_id is not an app client of this user pool"}, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if redirectURI == "" {
		return nil, &authorizationFailure{code: "invalid_request", description: "redirect_uri is required"}, nil
	}
	registered := false
	if client.OAuth != nil {
		for _, callback := range client.OAuth.CallbackURLs {
			registered = registered || callbackMatches(callback, redirectURI)
		}
	}
	if !registered {
		return nil, &authorizationFailure{code: "redirect_mismatch", description: "redirect_uri is not a registered callback URL for this client"}, nil
	}
	state := values.Get("state")
	refuse := func(code, description string) (*authorizationRequest, *authorizationFailure, error) {
		return nil, &authorizationFailure{redirectURI: redirectURI, state: state, code: code, description: description}, nil
	}
	if !client.oauthEnabled() {
		return refuse("unauthorized_client", "")
	}
	switch values.Get("response_type") {
	case "code":
		if !client.allowsOAuthFlow(oauthFlowCode) {
			return refuse("unauthorized_client", "")
		}
	case "token":
		return refuse("unauthorized_client", "")
	default:
		return refuse("invalid_request", "")
	}
	challenge, method := values.Get("code_challenge"), values.Get("code_challenge_method")
	if (challenge != "" || method != "") && (challenge == "" || method != "S256") {
		return refuse("invalid_request", "")
	}
	if provider := values.Get("identity_provider"); provider != "" && provider != identityProviderLocal || values.Get("idp_identifier") != "" {
		return refuse("invalid_request", "Federation to external identity providers is not supported by EventBus")
	}
	if !containsString(client.OAuth.SupportedIdentityProviders, identityProviderLocal) {
		return refuse("invalid_request", "COGNITO is not a supported identity provider for this app client")
	}
	if values.Get("resource") != "" {
		return refuse("invalid_request", "Resource binding is not supported by EventBus")
	}
	requested := strings.Fields(values.Get("scope"))
	if len(requested) == 0 {
		requested = client.OAuth.AllowedOAuthScopes
	}
	var granted []string
	for _, scope := range requested {
		if !reservedOAuthScopes[scope] {
			return refuse("invalid_scope", "")
		}
		// Reserved scopes the client is not allowed are ignored, as Cognito does.
		if containsString(client.OAuth.AllowedOAuthScopes, scope) && !containsString(granted, scope) {
			granted = append(granted, scope)
		}
	}
	if len(granted) == 0 {
		return refuse("invalid_scope", "")
	}
	for _, prompt := range strings.Fields(values.Get("prompt")) {
		if prompt == "none" {
			// Managed login keeps no session cookie here, so no silent sign-in.
			return refuse("login_required", "")
		}
	}
	return &authorizationRequest{
		client: client, redirectURI: redirectURI, state: state, nonce: values.Get("nonce"),
		scope: strings.Join(granted, " "), codeChallenge: challenge, loginHint: values.Get("login_hint"),
	}, nil, nil
}

// writeAuthorizationFailure redirects a trusted failure to the client or shows
// an untrusted one as an error page.
func writeAuthorizationFailure(w http.ResponseWriter, r *http.Request, failure *authorizationFailure) {
	if failure.redirectURI == "" {
		writeOAuthErrorPage(w, http.StatusBadRequest, failure.code, failure.description)
		return
	}
	parameters := url.Values{"error": {failure.code}}
	if failure.description != "" {
		parameters.Set("error_description", failure.description)
	}
	if failure.state != "" {
		parameters.Set("state", failure.state)
	}
	http.Redirect(w, r, withQuery(failure.redirectURI, parameters), http.StatusFound)
}

func writeOAuthErrorPage(w http.ResponseWriter, status int, code, description string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "error: %s\n", code)
	if description != "" {
		_, _ = fmt.Fprintf(w, "%s\n", description)
	}
}

// withQuery appends parameters to a URL while keeping its own query.
func withQuery(target string, parameters url.Values) string {
	parsed, err := url.Parse(target)
	if err != nil {
		return target
	}
	query := parsed.Query()
	for name, values := range parameters {
		query[name] = values
	}
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

// serveAuthorize validates the request and continues at the sign-in page with
// the same parameters, as Cognito's authorize endpoint redirects to /login.
func (s *Handler) serveAuthorize(w http.ResponseWriter, r *http.Request) {
	_, failure, err := s.parseAuthorizationRequest(r.Context(), r.URL.Query())
	if err != nil {
		log.Error().Err(err).Msg("authorize request failed")
		writeOAuthErrorPage(w, http.StatusInternalServerError, "server_error", "")
		return
	}
	if failure != nil {
		writeAuthorizationFailure(w, r, failure)
		return
	}
	http.Redirect(w, r, "/login?"+r.URL.RawQuery, http.StatusFound)
}

// completeManagedSignIn checks credentials with the shared password sign-in
// owner and issues an authorization code. It returns the client redirect, or
// a refusal to show on the sign-in page.
func (s *Handler) completeManagedSignIn(ctx context.Context, request *authorizationRequest, login, password string) (string, *authFlowError, error) {
	user, next, failure, err := s.verifyPasswordSignIn(ctx, request.client, login, password)
	if err != nil || failure != nil {
		return "", failure, err
	}
	switch next {
	case passwordSignInNewPassword:
		return "", &authFlowError{"ChallengeNotSupported", "This account must set a new password (NEW_PASSWORD_REQUIRED). EventBus managed login does not present challenges; complete it through RespondToAuthChallenge or AdminSetUserPassword first."}, nil
	case passwordSignInMFA:
		return "", &authFlowError{"ChallengeNotSupported", "This account requires SOFTWARE_TOKEN_MFA. EventBus managed login does not present MFA challenges."}, nil
	}
	code, err := s.cognito.createAuthorizationCode(ctx, authorizationCode{
		PoolID: user.PoolID, ClientID: request.client.ID, Sub: user.Sub, AuthVersion: user.AuthVersion,
		AuthTime: s.cognito.now(), RedirectURI: request.redirectURI, Scope: request.scope,
		Nonce: request.nonce, CodeChallenge: request.codeChallenge,
		AMR: completedFactors(factorPassword),
	})
	if errors.Is(err, errAuthenticationInvalid) {
		return "", &authFlowError{"NotAuthorizedException", "Authentication is no longer valid"}, nil
	}
	if err != nil {
		return "", nil, err
	}
	parameters := url.Values{"code": {code}}
	if request.state != "" {
		parameters.Set("state", request.state)
	}
	return withQuery(request.redirectURI, parameters), nil, nil
}

func writeOAuthJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json;charset=UTF-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeOAuthError(w http.ResponseWriter, status int, code, description string) {
	body := map[string]string{"error": code}
	if description != "" {
		body["error_description"] = description
	}
	writeOAuthJSON(w, status, body)
}

func readOAuthForm(w http.ResponseWriter, r *http.Request) bool {
	r.Body = http.MaxBytesReader(w, r.Body, oauthFormBodyLimit)
	if err := r.ParseForm(); err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "malformed form body")
		return false
	}
	return true
}

// authenticateOAuthClient accepts client_secret_basic, client_secret_post and
// a public client's client_id. A secret must match the client's exactly.
func (s *Handler) authenticateOAuthClient(r *http.Request) (*CognitoClient, error) {
	id, secret, basic := r.BasicAuth()
	if basic {
		var err error
		if id, err = url.QueryUnescape(id); err != nil {
			return nil, errOAuthClientInvalid
		}
		if secret, err = url.QueryUnescape(secret); err != nil {
			return nil, errOAuthClientInvalid
		}
		if body := r.PostForm.Get("client_id"); body != "" && body != id {
			return nil, errOAuthClientInvalid
		}
	} else {
		id, secret = r.PostForm.Get("client_id"), r.PostForm.Get("client_secret")
	}
	if id == "" {
		return nil, errOAuthClientInvalid
	}
	client, err := s.cognito.LookupClient(r.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errOAuthClientInvalid
	}
	if err != nil {
		return nil, err
	}
	if !hmac.Equal([]byte(client.Secret), []byte(secret)) {
		return nil, errOAuthClientInvalid
	}
	return client, nil
}

var errOAuthClientInvalid = errors.New("client authentication failed")

// serveToken redeems authorization codes and refresh tokens.
func (s *Handler) serveToken(w http.ResponseWriter, r *http.Request) {
	if !readOAuthForm(w, r) {
		return
	}
	client, err := s.authenticateOAuthClient(r)
	if errors.Is(err, errOAuthClientInvalid) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_client", "")
		return
	}
	if err != nil {
		s.oauthServerError(w, err, "token client")
		return
	}
	switch grantType := r.PostForm.Get("grant_type"); grantType {
	case "authorization_code":
		s.redeemAuthorizationCode(w, r, client)
	case "refresh_token":
		s.redeemRefreshToken(w, r, client)
	case "client_credentials":
		writeOAuthError(w, http.StatusBadRequest, "unauthorized_client", "")
	case "":
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "grant_type is required")
	default:
		writeOAuthError(w, http.StatusBadRequest, "unsupported_grant_type", "")
	}
}

func (s *Handler) oauthServerError(w http.ResponseWriter, err error, action string) {
	log.Error().Err(err).Str("action", action).Msg("Cognito OAuth endpoint failed")
	writeOAuthError(w, http.StatusInternalServerError, "server_error", "")
}

func (s *Handler) redeemAuthorizationCode(w http.ResponseWriter, r *http.Request, client *CognitoClient) {
	if !client.allowsOAuthFlow(oauthFlowCode) {
		writeOAuthError(w, http.StatusBadRequest, "unauthorized_client", "")
		return
	}
	code, redirectURI := r.PostForm.Get("code"), r.PostForm.Get("redirect_uri")
	if code == "" || redirectURI == "" {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "code and redirect_uri are required")
		return
	}
	ctx := r.Context()
	grant, err := s.cognito.consumeAuthorizationCode(ctx, code, client.ID)
	if errors.Is(err, errAuthorizationCodeInvalid) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "")
		return
	}
	if err != nil {
		s.oauthServerError(w, err, "token code")
		return
	}
	if redirectURI != grant.RedirectURI {
		writeOAuthError(w, http.StatusBadRequest, "unauthorized_client", "invalid_redirect")
		return
	}
	if grant.CodeChallenge != "" {
		verifier := r.PostForm.Get("code_verifier")
		if verifier == "" {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "code_verifier is required")
			return
		}
		sum := sha256.Sum256([]byte(verifier))
		if !hmac.Equal([]byte(base64.RawURLEncoding.EncodeToString(sum[:])), []byte(grant.CodeChallenge)) {
			writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "")
			return
		}
	}
	user, err := s.cognito.LookupUserBySub(ctx, grant.Sub)
	if errors.Is(err, sql.ErrNoRows) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "")
		return
	}
	if err != nil {
		s.oauthServerError(w, err, "token code")
		return
	}
	if !user.Enabled || user.PoolID != client.PoolID || user.AuthVersion != grant.AuthVersion {
		writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "")
		return
	}
	s.writeOAuthTokens(w, r, client, user, tokenGrant{
		AuthTime: grant.AuthTime, OriginJTI: newJTI(), AuthVersion: grant.AuthVersion, Scope: grant.Scope, Nonce: grant.Nonce, AMR: grant.AMR,
	}, true)
}

func (s *Handler) redeemRefreshToken(w http.ResponseWriter, r *http.Request, client *CognitoClient) {
	if !clientAllowsAuthFlow(client, authFlowRefreshToken) {
		writeOAuthError(w, http.StatusBadRequest, "unauthorized_client", "")
		return
	}
	refreshToken := r.PostForm.Get("refresh_token")
	if refreshToken == "" {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "refresh_token is required")
		return
	}
	user, grant, err := s.verifyRefreshGrant(r.Context(), client, refreshToken)
	if errors.Is(err, errRefreshTokenRefused) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "")
		return
	}
	if err != nil {
		s.oauthServerError(w, err, "token refresh")
		return
	}
	s.writeOAuthTokens(w, r, client, user, grant, false)
}

func (s *Handler) writeOAuthTokens(w http.ResponseWriter, r *http.Request, client *CognitoClient, user *CognitoUser, grant tokenGrant, includeRefresh bool) {
	tokens, err := s.mintTokens(r.Context(), client.ID, user, grant, includeRefresh)
	if errors.Is(err, errAuthenticationInvalid) {
		writeOAuthError(w, http.StatusBadRequest, "invalid_grant", "")
		return
	}
	if err != nil {
		s.oauthServerError(w, err, "token issue")
		return
	}
	body := map[string]any{"access_token": tokens.Access, "token_type": "Bearer", "expires_in": tokens.ExpiresIn}
	if tokens.ID != "" {
		body["id_token"] = tokens.ID
	}
	if tokens.Refresh != "" {
		body["refresh_token"] = tokens.Refresh
	}
	writeOAuthJSON(w, http.StatusOK, body)
}

// userInfo attribute groups selected by the standard OIDC scopes.
var (
	profileScopeAttributes = []string{"name", "family_name", "given_name", "middle_name", "nickname", "preferred_username", "profile", "picture", "website", "gender", "birthdate", "zoneinfo", "locale", "updated_at"}
	emailScopeAttributes   = []string{"email", "email_verified"}
	phoneScopeAttributes   = []string{"phone_number", "phone_number_verified"}
)

// serveUserInfo returns the attributes the access token's scopes and the
// client's read permissions allow. Verification flags stay strings, as
// Cognito returns them.
func (s *Handler) serveUserInfo(w http.ResponseWriter, r *http.Request) {
	refuse := func(status int, code, description string) {
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`error=%q, error_description=%q`, code, description))
		writeOAuthError(w, status, code, description)
	}
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") || strings.TrimSpace(token) == "" {
		refuse(http.StatusBadRequest, "invalid_request", "Bad OAuth2 request at UserInfo Endpoint")
		return
	}
	invalid := func() {
		refuse(http.StatusUnauthorized, "invalid_token", "Access token is expired, disabled, or deleted, or the user has globally signed out.")
	}
	ctx := r.Context()
	user, claims, err := s.verifyAccessGrant(ctx, strings.TrimSpace(token))
	if errors.Is(err, errAccessTokenRefused) || errors.Is(err, sql.ErrNoRows) {
		invalid()
		return
	}
	if err != nil {
		s.oauthServerError(w, err, "userInfo")
		return
	}
	scope, _ := claims["scope"].(string)
	clientID, _ := claims["client_id"].(string)
	client, err := s.cognito.LookupClient(ctx, clientID)
	if err != nil || client.PoolID != user.PoolID || !scopeIncludes(scope, "openid") {
		invalid()
		return
	}
	attributes, err := s.cognito.LoadUserAttributes(ctx, user.Sub)
	if err != nil {
		s.oauthServerError(w, err, "userInfo")
		return
	}
	projected := client.Native || client.ReadAttributes != nil
	if projected {
		pool, err := s.cognito.LookupPool(ctx, user.PoolID)
		if err != nil {
			s.oauthServerError(w, err, "userInfo")
			return
		}
		attributes = FilterClientReadAttributes(pool.SchemaAttributes, client.ReadAttributes, attributes)
	} else if user.Email != "" {
		attributes["email"] = user.Email
	}
	body := map[string]any{}
	selective := scopeIncludes(scope, "profile") || scopeIncludes(scope, "email") || scopeIncludes(scope, "phone")
	for name, value := range attributes {
		include := !selective
		include = include || scopeIncludes(scope, "profile") && (containsString(profileScopeAttributes, name) || strings.HasPrefix(name, "custom:"))
		include = include || scopeIncludes(scope, "email") && containsString(emailScopeAttributes, name)
		include = include || scopeIncludes(scope, "phone") && containsString(phoneScopeAttributes, name)
		if include {
			body[name] = value
		}
	}
	body["sub"] = user.Sub
	body["username"] = user.Username
	writeOAuthJSON(w, http.StatusOK, body)
}

// serveRevoke revokes a refresh token and the access tokens minted from it.
// Invalid or already revoked tokens succeed, as the endpoint documents.
func (s *Handler) serveRevoke(w http.ResponseWriter, r *http.Request) {
	if !readOAuthForm(w, r) {
		return
	}
	client, err := s.authenticateOAuthClient(r)
	if errors.Is(err, errOAuthClientInvalid) {
		writeOAuthError(w, http.StatusUnauthorized, "invalid_client", "")
		return
	}
	if err != nil {
		s.oauthServerError(w, err, "revoke client")
		return
	}
	token := r.PostForm.Get("token")
	if token == "" {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "token is required")
		return
	}
	err = s.revokeRefreshGrant(r.Context(), client, token)
	switch {
	case err == nil, errors.Is(err, errRefreshTokenRefused):
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
	case errors.Is(err, errUnsupportedTokenType):
		writeOAuthError(w, http.StatusBadRequest, "unsupported_token_type", "")
	default:
		s.oauthServerError(w, err, "revoke")
	}
}

// serveLogout redirects to a registered sign-out URL, or back to sign-in with
// authorization parameters. EventBus keeps no managed-login session cookie,
// so there is no session to end; tokens stay valid, as in Cognito.
func (s *Handler) serveLogout(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	clientID := query.Get("client_id")
	if clientID == "" {
		writeOAuthErrorPage(w, http.StatusBadRequest, "invalid_request", "client_id is required")
		return
	}
	client, err := s.cognito.LookupClient(r.Context(), clientID)
	if errors.Is(err, sql.ErrNoRows) {
		writeOAuthErrorPage(w, http.StatusBadRequest, "invalid_request", "client_id is not an app client of this user pool")
		return
	}
	if err != nil {
		log.Error().Err(err).Msg("logout client lookup failed")
		writeOAuthErrorPage(w, http.StatusInternalServerError, "server_error", "")
		return
	}
	if logoutURI := query.Get("logout_uri"); logoutURI != "" {
		if !client.oauthEnabled() || !containsString(client.OAuth.LogoutURLs, logoutURI) {
			writeOAuthErrorPage(w, http.StatusBadRequest, "invalid_request", "logout_uri is not a registered sign-out URL for this client")
			return
		}
		http.Redirect(w, r, logoutURI, http.StatusFound)
		return
	}
	if query.Get("redirect_uri") == "" {
		writeOAuthErrorPage(w, http.StatusBadRequest, "invalid_request", "logout_uri or redirect_uri is required")
		return
	}
	_, failure, err := s.parseAuthorizationRequest(r.Context(), query)
	if err != nil {
		log.Error().Err(err).Msg("logout sign-in request failed")
		writeOAuthErrorPage(w, http.StatusInternalServerError, "server_error", "")
		return
	}
	if failure != nil {
		writeAuthorizationFailure(w, r, failure)
		return
	}
	signIn := url.Values{}
	for _, name := range []string{"client_id", "redirect_uri", "response_type", "scope", "state", "nonce"} {
		if value := query.Get(name); value != "" {
			signIn.Set(name, value)
		}
	}
	http.Redirect(w, r, "/login?"+signIn.Encode(), http.StatusFound)
}
