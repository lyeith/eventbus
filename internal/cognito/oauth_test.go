package cognito

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

const (
	oauthCallback = "https://app.example.test/callback"
	oauthLogout   = "https://app.example.test/signed-out"
	oauthPassword = "Permanent1!"
)

type managedLoginFixture struct {
	store          *CognitoStore
	server         *httptest.Server
	browser        *http.Client
	clock          atomic.Int64
	pool, client   string
	secret, issuer string
}

// newManagedLoginFixture serves every Cognito route the dispatcher selects
// and provisions a native pool plus a confidential code-grant client.
func newManagedLoginFixture(t *testing.T, clientSettings map[string]any) *managedLoginFixture {
	t.Helper()
	store, _ := newCognitoTestStore(t)
	f := &managedLoginFixture{store: store}
	f.clock.Store(time.Now().Unix())
	f.server = httptest.NewUnstartedServer(nil)
	base := "http://" + f.server.Listener.Addr().String()
	handler := NewHandler(store, Options{IssuerBase: base, Clock: func() time.Time { return time.Unix(f.clock.Load(), 0) }})
	f.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/.well-known/jwks.json"):
			handler.ServeJWKS(w, r)
		case strings.HasSuffix(r.URL.Path, openIDSuffix):
			handler.ServeOpenIDConfiguration(w, r)
		case r.URL.Path == "/login" || r.URL.Path == "/logout" || strings.HasPrefix(r.URL.Path, "/oauth2/"):
			handler.ServeManagedLogin(w, r)
		default:
			handler.ServeAction(w, r, Action(r.Header.Get("X-Amz-Target")))
		}
	})
	f.server.Start()
	t.Cleanup(f.server.Close)
	f.browser = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	status, body := postCognito(t, f.server.URL, "CreateUserPool", map[string]any{"PoolName": "managed-login",
		"Schema": []map[string]any{{"Name": "email", "Required": true, "Mutable": true}, {"Name": "tenant", "AttributeDataType": "String", "Mutable": true}}})
	require.Equal(t, http.StatusOK, status, "%v", body)
	f.pool = body["UserPool"].(map[string]any)["Id"].(string)
	f.issuer = base + "/" + f.pool
	request := map[string]any{
		"UserPoolId": f.pool, "ClientName": "bff", "GenerateSecret": true,
		"ExplicitAuthFlows":               []string{"ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"},
		"AllowedOAuthFlowsUserPoolClient": true, "AllowedOAuthFlows": []string{"code"},
		"AllowedOAuthScopes": []string{"openid", "email", "profile"}, "CallbackURLs": []string{oauthCallback, "http://localhost:3000/cb"},
		"LogoutURLs": []string{oauthLogout}, "SupportedIdentityProviders": []string{"COGNITO"},
		"ReadAttributes": []string{"email", "email_verified", "custom:tenant"},
	}
	for name, value := range clientSettings {
		request[name] = value
	}
	status, body = postCognito(t, f.server.URL, "CreateUserPoolClient", request)
	require.Equal(t, http.StatusOK, status, "%v", body)
	client := body["UserPoolClient"].(map[string]any)
	f.client = client["ClientId"].(string)
	f.secret, _ = client["ClientSecret"].(string)
	return f
}

func (f *managedLoginFixture) createUser(t *testing.T, username string) {
	t.Helper()
	status, body := postCognito(t, f.server.URL, "AdminCreateUser", map[string]any{"UserPoolId": f.pool, "Username": username, "MessageAction": "SUPPRESS",
		"TemporaryPassword": "Temporary1!", "UserAttributes": []map[string]string{{"Name": "email", "Value": username + "@example.test"}, {"Name": "email_verified", "Value": "true"}, {"Name": "custom:tenant", "Value": "acme"}}})
	require.Equal(t, http.StatusOK, status, "%v", body)
	status, body = postCognito(t, f.server.URL, "AdminSetUserPassword", map[string]any{"UserPoolId": f.pool, "Username": username, "Password": oauthPassword, "Permanent": true})
	require.Equal(t, http.StatusOK, status, "%v", body)
}

func (f *managedLoginFixture) authorizeQuery(overrides map[string]string) url.Values {
	query := url.Values{"response_type": {"code"}, "client_id": {f.client}, "redirect_uri": {oauthCallback},
		"scope": {"openid email profile"}, "state": {"state-1"}, "nonce": {"nonce-1"}}
	for name, value := range overrides {
		if value == "" {
			query.Del(name)
		} else {
			query.Set(name, value)
		}
	}
	return query
}

func (f *managedLoginFixture) get(t *testing.T, path string, query url.Values) (*http.Response, string) {
	t.Helper()
	response, err := f.browser.Get(f.server.URL + path + "?" + query.Encode())
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response, string(body)
}

// signIn posts the local sign-in form and returns the response.
func (f *managedLoginFixture) signIn(t *testing.T, query url.Values, username, password string) (*http.Response, string) {
	t.Helper()
	response, err := f.browser.PostForm(f.server.URL+"/login?"+query.Encode(), url.Values{"username": {username}, "password": {password}})
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response, string(body)
}

// code completes sign-in and returns the issued authorization code.
func (f *managedLoginFixture) code(t *testing.T, query url.Values, username string) string {
	t.Helper()
	response, body := f.signIn(t, query, username, oauthPassword)
	require.Equal(t, http.StatusFound, response.StatusCode, body)
	location, err := url.Parse(response.Header.Get("Location"))
	require.NoError(t, err)
	require.Equal(t, query.Get("redirect_uri"), (&url.URL{Scheme: location.Scheme, Host: location.Host, Path: location.Path}).String())
	require.Equal(t, query.Get("state"), location.Query().Get("state"))
	require.NotEmpty(t, location.Query().Get("code"))
	return location.Query().Get("code")
}

func (f *managedLoginFixture) token(t *testing.T, form url.Values, basicSecret string) (int, map[string]any) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, f.server.URL+"/oauth2/token", strings.NewReader(form.Encode()))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if basicSecret != "" {
		request.SetBasicAuth(f.client, basicSecret)
	}
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	var body map[string]any
	require.NoError(t, json.NewDecoder(response.Body).Decode(&body))
	return response.StatusCode, body
}

func (f *managedLoginFixture) exchange(t *testing.T, code string, extra map[string]string) (int, map[string]any) {
	form := url.Values{"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {oauthCallback}}
	for name, value := range extra {
		form.Set(name, value)
	}
	return f.token(t, form, f.secret)
}

func unverifiedClaims(t *testing.T, token string) jwt.MapClaims {
	t.Helper()
	claims := jwt.MapClaims{}
	_, _, err := jwt.NewParser().ParseUnverified(token, claims)
	require.NoError(t, err)
	return claims
}

func pkce(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func TestOAuthClientSettingsValidateAndDescribe(t *testing.T) {
	f := newManagedLoginFixture(t, map[string]any{"DefaultRedirectURI": oauthCallback})
	status, body := postCognito(t, f.server.URL, "DescribeUserPoolClient", map[string]any{"UserPoolId": f.pool, "ClientId": f.client})
	require.Equal(t, http.StatusOK, status, "%v", body)
	client := body["UserPoolClient"].(map[string]any)
	require.Equal(t, true, client["AllowedOAuthFlowsUserPoolClient"])
	require.Equal(t, []any{"code"}, client["AllowedOAuthFlows"])
	require.Equal(t, []any{"openid", "email", "profile"}, client["AllowedOAuthScopes"])
	require.Equal(t, []any{oauthCallback, "http://localhost:3000/cb"}, client["CallbackURLs"])
	require.Equal(t, []any{oauthLogout}, client["LogoutURLs"])
	require.Equal(t, []any{"COGNITO"}, client["SupportedIdentityProviders"])
	require.Equal(t, oauthCallback, client["DefaultRedirectURI"])

	status, body = postCognito(t, f.server.URL, "CreateUserPoolClient", map[string]any{"UserPoolId": f.pool, "ClientName": "api-only"})
	require.Equal(t, http.StatusOK, status, "%v", body)
	require.Equal(t, false, body["UserPoolClient"].(map[string]any)["AllowedOAuthFlowsUserPoolClient"])

	for _, tc := range []struct {
		settings map[string]any
		code     string
	}{
		{map[string]any{"AllowedOAuthFlowsUserPoolClient": true}, "InvalidOAuthFlowException"},
		{map[string]any{"AllowedOAuthFlowsUserPoolClient": true, "AllowedOAuthFlows": []string{"code"}}, "InvalidOAuthFlowException"},
		{map[string]any{"AllowedOAuthFlows": []string{"password"}}, "InvalidOAuthFlowException"},
		{map[string]any{"AllowedOAuthFlows": []string{"client_credentials"}}, "InvalidParameterException"},
		{map[string]any{"AllowedOAuthScopes": []string{"api.example.test/read"}}, "ScopeDoesNotExistException"},
		{map[string]any{"CallbackURLs": []string{"http://app.example.test/cb"}}, "InvalidParameterException"},
		{map[string]any{"CallbackURLs": []string{"https://app.example.test/cb#fragment"}}, "InvalidParameterException"},
		{map[string]any{"CallbackURLs": []string{"/relative"}}, "InvalidParameterException"},
		{map[string]any{"LogoutURLs": []string{"http://app.example.test/out"}}, "InvalidParameterException"},
		{map[string]any{"CallbackURLs": []string{oauthCallback}, "DefaultRedirectURI": "https://other.example.test"}, "InvalidParameterException"},
		{map[string]any{"AllowedOAuthFlowsUserPoolClient": true, "AllowedOAuthFlows": []string{"code"}, "AllowedOAuthScopes": []string{"openid"}}, "InvalidParameterException"},
		{map[string]any{"SupportedIdentityProviders": []string{"MyOIDC"}}, "InvalidParameterException"},
	} {
		request := map[string]any{"UserPoolId": f.pool, "ClientName": "invalid"}
		for name, value := range tc.settings {
			request[name] = value
		}
		status, body := postCognito(t, f.server.URL, "CreateUserPoolClient", request)
		require.Equal(t, http.StatusBadRequest, status, "%v: %v", tc.settings, body)
		require.Equal(t, tc.code, body["__type"], "%v", tc.settings)
	}
	status, body = postCognito(t, f.server.URL, "CreateUserPoolClient", map[string]any{"UserPoolId": f.pool, "ClientName": "app-scheme",
		"AllowedOAuthFlowsUserPoolClient": true, "AllowedOAuthFlows": []string{"code"}, "AllowedOAuthScopes": []string{"openid"},
		"CallbackURLs": []string{"myapp://callback", "http://127.0.0.1:8080/cb", "http://[::1]/cb"}})
	require.Equal(t, http.StatusOK, status, "%v", body)
}

func TestManagedLoginCodeFlowIssuesCognitoTokens(t *testing.T) {
	f := newManagedLoginFixture(t, nil)
	f.createUser(t, "alice")

	response, body := f.get(t, "/"+f.pool+openIDSuffix, nil)
	require.Equal(t, http.StatusOK, response.StatusCode, body)
	var discovery map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &discovery))
	require.Equal(t, f.issuer, discovery["issuer"])
	require.Equal(t, f.server.URL+"/oauth2/authorize", discovery["authorization_endpoint"])
	require.Equal(t, f.server.URL+"/oauth2/token", discovery["token_endpoint"])
	require.Equal(t, f.server.URL+"/oauth2/userInfo", discovery["userinfo_endpoint"])
	require.Equal(t, f.server.URL+"/logout", discovery["end_session_endpoint"])
	require.Equal(t, f.issuer+"/.well-known/jwks.json", discovery["jwks_uri"])
	response, _ = f.get(t, "/us-east-1_missing"+openIDSuffix, nil)
	require.Equal(t, http.StatusNotFound, response.StatusCode)

	verifier := strings.Repeat("v", 64)
	query := f.authorizeQuery(map[string]string{"code_challenge": pkce(verifier), "code_challenge_method": "S256", "login_hint": "alice"})
	response, _ = f.get(t, "/oauth2/authorize", query)
	require.Equal(t, http.StatusFound, response.StatusCode)
	require.Equal(t, "/login?"+query.Encode(), response.Header.Get("Location"))
	response, body = f.get(t, "/login", query)
	require.Equal(t, http.StatusOK, response.StatusCode, body)
	require.Contains(t, body, `name="username" autocomplete="username" value="alice"`)

	response, body = f.signIn(t, query, "alice", "Wrong1!")
	require.Equal(t, http.StatusBadRequest, response.StatusCode)
	require.Contains(t, body, "Incorrect username or password.")
	require.Empty(t, response.Header.Get("Location"))

	code := f.code(t, query, "alice")
	status, tokens := f.exchange(t, code, map[string]string{"code_verifier": verifier})
	require.Equal(t, http.StatusOK, status, "%v", tokens)
	require.Equal(t, "Bearer", tokens["token_type"])
	require.EqualValues(t, 3600, tokens["expires_in"])
	for _, name := range []string{"access_token", "id_token", "refresh_token"} {
		require.NotEmpty(t, tokens[name], name)
	}
	id := unverifiedClaims(t, tokens["id_token"].(string))
	require.Equal(t, "nonce-1", id["nonce"])
	require.Equal(t, []any{"pwd"}, id["amr"])
	require.Equal(t, f.client, id["aud"])
	require.Equal(t, f.issuer, id["iss"])
	require.Equal(t, "id", id["token_use"])
	require.Equal(t, "alice", id["cognito:username"])
	require.Equal(t, "alice@example.test", id["email"])
	require.Equal(t, true, id["email_verified"], "email_verified is a JSON boolean in ID tokens")
	access, err := VerifyAccessToken(t.Context(), f.store, strings.TrimSuffix(f.issuer, "/"+f.pool), tokens["access_token"].(string))
	require.NoError(t, err)
	require.Equal(t, "openid email profile", access["scope"])
	require.Equal(t, f.client, access["client_id"])
	require.Equal(t, id["origin_jti"], access["origin_jti"])

	status, reused := f.exchange(t, code, map[string]string{"code_verifier": verifier})
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "invalid_grant", reused["error"])

	userInfo := func(token string) (int, map[string]any, string) {
		request, err := http.NewRequest(http.MethodGet, f.server.URL+"/oauth2/userInfo", nil)
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer "+token)
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		defer response.Body.Close()
		var body map[string]any
		require.NoError(t, json.NewDecoder(response.Body).Decode(&body))
		return response.StatusCode, body, response.Header.Get("WWW-Authenticate")
	}
	status, info, _ := userInfo(tokens["access_token"].(string))
	require.Equal(t, http.StatusOK, status, "%v", info)
	require.Equal(t, map[string]any{"sub": id["sub"], "username": "alice", "email": "alice@example.test", "email_verified": "true", "custom:tenant": "acme"}, info)

	status, apiAuth := postCognito(t, f.server.URL, "InitiateAuth", map[string]any{"ClientId": f.client, "AuthFlow": "USER_PASSWORD_AUTH",
		"AuthParameters": map[string]string{"USERNAME": "alice", "PASSWORD": oauthPassword, "SECRET_HASH": computeSecretHash(f.secret, "alice", f.client)}})
	require.Equal(t, http.StatusOK, status, "%v", apiAuth)
	status, _, challenge := userInfo(apiAuth["AuthenticationResult"].(map[string]any)["AccessToken"].(string))
	require.Equal(t, http.StatusUnauthorized, status, "API access tokens carry no openid scope")
	require.Contains(t, challenge, `error="invalid_token"`)

	status, refreshed := f.token(t, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {tokens["refresh_token"].(string)}}, f.secret)
	require.Equal(t, http.StatusOK, status, "%v", refreshed)
	require.Nil(t, refreshed["refresh_token"], "refresh does not rotate")
	renewed := unverifiedClaims(t, refreshed["id_token"].(string))
	require.Equal(t, []any{"pwd"}, renewed["amr"])
	require.Nil(t, renewed["nonce"], "nonce belongs to the authorization request only")
	require.Equal(t, id["auth_time"], renewed["auth_time"])
	require.Equal(t, "openid email profile", unverifiedClaims(t, refreshed["access_token"].(string))["scope"])

	revoke := func(form url.Values) int {
		request, err := http.NewRequest(http.MethodPost, f.server.URL+"/oauth2/revoke", strings.NewReader(form.Encode()))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.SetBasicAuth(f.client, f.secret)
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		return response.StatusCode
	}
	require.Equal(t, http.StatusBadRequest, revoke(url.Values{"token": {tokens["access_token"].(string)}}))
	require.Equal(t, http.StatusOK, revoke(url.Values{"token": {tokens["refresh_token"].(string)}}))
	require.Equal(t, http.StatusOK, revoke(url.Values{"token": {"not-a-token"}}))
	status, refused := f.token(t, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {tokens["refresh_token"].(string)}}, f.secret)
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "invalid_grant", refused["error"])
	status, _, _ = userInfo(tokens["access_token"].(string))
	require.Equal(t, http.StatusUnauthorized, status, "revoking the refresh token revokes its access tokens")
}

func TestManagedLoginAuthorizationRefusals(t *testing.T) {
	f := newManagedLoginFixture(t, nil)
	status, body := postCognito(t, f.server.URL, "CreateUserPoolClient", map[string]any{"UserPoolId": f.pool, "ClientName": "oauth-off", "CallbackURLs": []string{oauthCallback}})
	require.Equal(t, http.StatusOK, status, "%v", body)
	disabledClient := body["UserPoolClient"].(map[string]any)["ClientId"].(string)

	for _, tc := range []struct {
		name      string
		overrides map[string]string
		error     string
	}{
		{"unregistered redirect", map[string]string{"redirect_uri": "https://evil.example.test/cb"}, ""},
		{"unknown client", map[string]string{"client_id": "missing"}, ""},
		{"missing redirect", map[string]string{"redirect_uri": ""}, ""},
		{"oauth disabled", map[string]string{"client_id": disabledClient}, "unauthorized_client"},
		{"missing response type", map[string]string{"response_type": ""}, "invalid_request"},
		{"implicit", map[string]string{"response_type": "token"}, "unauthorized_client"},
		{"challenge without method", map[string]string{"code_challenge": pkce("x")}, "invalid_request"},
		{"plain challenge", map[string]string{"code_challenge": "x", "code_challenge_method": "plain"}, "invalid_request"},
		{"federation", map[string]string{"identity_provider": "Google"}, "invalid_request"},
		{"federation identifier", map[string]string{"idp_identifier": "example.test"}, "invalid_request"},
		{"unknown scope", map[string]string{"scope": "openid api/read"}, "invalid_scope"},
		{"no allowed scope", map[string]string{"scope": "phone"}, "invalid_scope"},
		{"silent sign-in", map[string]string{"prompt": "none"}, "login_required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response, body := f.get(t, "/oauth2/authorize", f.authorizeQuery(tc.overrides))
			if tc.error == "" {
				require.Equal(t, http.StatusBadRequest, response.StatusCode, body)
				require.Empty(t, response.Header.Get("Location"), "an untrusted redirect URI never receives a redirect")
				return
			}
			require.Equal(t, http.StatusFound, response.StatusCode, body)
			location, err := url.Parse(response.Header.Get("Location"))
			require.NoError(t, err)
			require.True(t, strings.HasPrefix(location.String(), oauthCallback+"?"), location.String())
			require.Equal(t, tc.error, location.Query().Get("error"))
			require.Equal(t, "state-1", location.Query().Get("state"))
		})
	}
	response, _ := f.get(t, "/oauth2/authorize", f.authorizeQuery(map[string]string{"redirect_uri": "http://localhost:4444/cb"}))
	require.Equal(t, http.StatusFound, response.StatusCode, "registered loopback callbacks accept any port")
	require.True(t, strings.HasPrefix(response.Header.Get("Location"), "/login?"))
	response, _ = f.get(t, "/oauth2/authorize", f.authorizeQuery(map[string]string{"scope": "openid phone"}))
	require.Equal(t, http.StatusFound, response.StatusCode, "a reserved scope the client lacks is ignored")
	require.True(t, strings.HasPrefix(response.Header.Get("Location"), "/login?"))
}

func TestManagedLoginTokenRefusals(t *testing.T) {
	f := newManagedLoginFixture(t, nil)
	f.createUser(t, "bob")
	verifier := strings.Repeat("w", 50)
	withPKCE := f.authorizeQuery(map[string]string{"code_challenge": pkce(verifier), "code_challenge_method": "S256"})

	status, body := f.exchange(t, f.code(t, withPKCE, "bob"), map[string]string{"code_verifier": strings.Repeat("x", 50)})
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "invalid_grant", body["error"], "wrong verifier")
	status, body = f.exchange(t, f.code(t, withPKCE, "bob"), nil)
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "invalid_request", body["error"], "missing verifier for a PKCE code")

	code := f.code(t, f.authorizeQuery(nil), "bob")
	status, body = f.token(t, url.Values{"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {oauthCallback}}, "wrong-secret")
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "invalid_client", body["error"])
	status, body = f.token(t, url.Values{"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {oauthCallback}, "client_id": {f.client}}, "")
	require.Equal(t, "invalid_client", body["error"], "a confidential client must send its secret")
	status, body = f.exchange(t, code, map[string]string{"redirect_uri": "http://localhost:3000/cb"})
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "unauthorized_client", body["error"])
	require.Equal(t, "invalid_redirect", body["error_description"])
	status, body = f.exchange(t, code, nil)
	require.Equal(t, "invalid_grant", body["error"], "a code presented by its client is spent even when refused")

	status, body = f.token(t, url.Values{"grant_type": {"authorization_code"}, "client_id": {f.client}, "client_secret": {f.secret},
		"code": {f.code(t, f.authorizeQuery(nil), "bob")}, "redirect_uri": {oauthCallback}}, "")
	require.Equal(t, http.StatusOK, status, "client_secret_post: %v", body)
	require.Nil(t, body["error"])

	expiring := f.code(t, f.authorizeQuery(nil), "bob")
	f.clock.Add(int64(authorizationCodeTTL.Seconds()))
	status, body = f.exchange(t, expiring, nil)
	require.Equal(t, "invalid_grant", body["error"], "codes last five minutes")

	stale := f.code(t, f.authorizeQuery(nil), "bob")
	status, body = postCognito(t, f.server.URL, "AdminDisableUser", map[string]any{"UserPoolId": f.pool, "Username": "bob"})
	require.Equal(t, http.StatusOK, status, "%v", body)
	status, body = f.exchange(t, stale, nil)
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "invalid_grant", body["error"], "disabling the user voids issued codes")
	response, page := f.signIn(t, f.authorizeQuery(nil), "bob", oauthPassword)
	require.Equal(t, http.StatusBadRequest, response.StatusCode)
	require.Contains(t, page, "User is disabled.")
	require.Empty(t, response.Header.Get("Location"))

	status, body = f.token(t, url.Values{"grant_type": {"password"}}, f.secret)
	require.Equal(t, "unsupported_grant_type", body["error"])
	status, body = f.token(t, url.Values{"grant_type": {"client_credentials"}}, f.secret)
	require.Equal(t, "unauthorized_client", body["error"])
}

func TestManagedLoginReportsUnsupportedChallenges(t *testing.T) {
	f := newManagedLoginFixture(t, nil)
	status, body := postCognito(t, f.server.URL, "AdminCreateUser", map[string]any{"UserPoolId": f.pool, "Username": "invited", "MessageAction": "SUPPRESS",
		"TemporaryPassword": oauthPassword, "UserAttributes": []map[string]string{{"Name": "email", "Value": "invited@example.test"}}})
	require.Equal(t, http.StatusOK, status, "%v", body)
	response, page := f.signIn(t, f.authorizeQuery(nil), "invited", oauthPassword)
	require.Equal(t, http.StatusBadRequest, response.StatusCode)
	require.Contains(t, page, "NEW_PASSWORD_REQUIRED")
	require.Empty(t, response.Header.Get("Location"))
	var codes int
	require.NoError(t, f.store.db.QueryRow(`SELECT COUNT(*) FROM authorization_codes`).Scan(&codes))
	require.Zero(t, codes)
}

func TestManagedLoginLogout(t *testing.T) {
	f := newManagedLoginFixture(t, nil)
	response, _ := f.get(t, "/logout", url.Values{"client_id": {f.client}, "logout_uri": {oauthLogout}})
	require.Equal(t, http.StatusFound, response.StatusCode)
	require.Equal(t, oauthLogout, response.Header.Get("Location"))

	response, body := f.get(t, "/logout", url.Values{"client_id": {f.client}, "logout_uri": {"https://evil.example.test/out"}})
	require.Equal(t, http.StatusBadRequest, response.StatusCode, body)
	require.Empty(t, response.Header.Get("Location"))
	response, _ = f.get(t, "/logout", url.Values{"logout_uri": {oauthLogout}})
	require.Equal(t, http.StatusBadRequest, response.StatusCode)

	query := url.Values{"client_id": {f.client}, "redirect_uri": {oauthCallback}, "response_type": {"code"}, "state": {"again"}}
	response, _ = f.get(t, "/logout", query)
	require.Equal(t, http.StatusFound, response.StatusCode)
	location, err := url.Parse(response.Header.Get("Location"))
	require.NoError(t, err)
	require.Equal(t, "/login", location.Path)
	require.Equal(t, "again", location.Query().Get("state"))
}

func TestManagedLoginSeedConfiguresOAuthClient(t *testing.T) {
	store, _ := newCognitoTestStore(t)
	seed := &CognitoSeedFile{Pools: []CognitoSeedPool{{ID: "local-pool", Region: "us-east-1", Clients: []CognitoSeedClient{{
		ID: "local-bff", Secret: "local-secret-0123456789abcdef",
		OAuth: &CognitoSeedOAuth{AllowedOAuthFlows: []string{"code"}, AllowedOAuthScopes: []string{"openid", "email"}, CallbackURLs: []string{"http://localhost:5173/auth/callback"}},
	}}}}}
	require.NoError(t, ApplyCognitoSeed(t.Context(), store, seed))
	client, err := store.LookupClient(t.Context(), "local-bff")
	require.NoError(t, err)
	require.True(t, client.allowsOAuthFlow("code"))
	require.Equal(t, []string{"COGNITO"}, client.OAuth.SupportedIdentityProviders)

	seed.Pools[0].Clients[0].OAuth = nil
	require.NoError(t, ApplyCognitoSeed(t.Context(), store, seed))
	client, err = store.LookupClient(t.Context(), "local-bff")
	require.NoError(t, err)
	require.True(t, client.oauthEnabled(), "omitting the block keeps stored settings")

	seed.Pools[0].Clients[0].OAuth = &CognitoSeedOAuth{AllowedOAuthFlows: []string{"code"}, AllowedOAuthScopes: []string{"openid"}, CallbackURLs: []string{"http://app.example.test/cb"}}
	require.ErrorContains(t, ApplyCognitoSeed(t.Context(), store, seed), "HTTP is accepted only for localhost")
}

func TestManagedLoginScopesSelectTokensAndUserInfo(t *testing.T) {
	f := newManagedLoginFixture(t, nil)
	f.createUser(t, "carol")
	status, tokens := f.exchange(t, f.code(t, f.authorizeQuery(map[string]string{"scope": "openid email"}), "carol"), nil)
	require.Equal(t, http.StatusOK, status, "%v", tokens)
	request, err := http.NewRequest(http.MethodGet, f.server.URL+"/oauth2/userInfo", nil)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+tokens["access_token"].(string))
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	var info map[string]any
	require.NoError(t, json.NewDecoder(response.Body).Decode(&info))
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode, "%v", info)
	require.NotContains(t, info, "custom:tenant", "the email scope does not select profile attributes")
	require.Equal(t, "true", info["email_verified"])

	status, tokens = f.exchange(t, f.code(t, f.authorizeQuery(map[string]string{"scope": "email"}), "carol"), nil)
	require.Equal(t, http.StatusOK, status, "%v", tokens)
	require.Nil(t, tokens["id_token"], "an ID token requires the openid scope")
	require.NotEmpty(t, tokens["refresh_token"])
}
