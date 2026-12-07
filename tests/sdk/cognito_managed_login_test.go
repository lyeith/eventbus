//go:build sdksmoke

package sdk

import (
	"errors"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/lyeith/eventbus/internal/cognito"
	"github.com/lyeith/eventbus/internal/server"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

const (
	managedLoginPool     = "us-east-1_ManagedLogin"
	managedLoginClient   = "managed-login-bff"
	managedLoginSecret   = "managed-login-secret-0123456789"
	managedLoginCallback = "http://localhost:5173/auth/callback"
	managedLoginSignOut  = "http://localhost:5173/signed-out"
	managedLoginPassword = "Correct1!Horse"
)

// A confidential backend-for-frontend client runs the authorization code
// flow with PKCE against the complete dispatcher, using go-oidc and
// x/oauth2 exactly as a relying party does against Cognito.
func TestCognitoManagedLoginRelyingParty(t *testing.T) {
	store, err := cognito.OpenCognitoStore(filepath.Join(t.TempDir(), "cognito.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	serving := httptest.NewUnstartedServer(nil)
	endpoint := "http://" + serving.Listener.Addr().String()
	serving.Config.Handler = server.New(server.Services{
		Cognito:     cognito.NewHandler(store, cognito.Options{IssuerBase: endpoint}),
		CognitoURLs: &server.CognitoURLs{Issuer: endpoint, JWKS: endpoint},
	})
	serving.Start()
	t.Cleanup(serving.Close)
	disabled := false
	require.NoError(t, cognito.ApplyCognitoSeed(t.Context(), store, &cognito.CognitoSeedFile{Pools: []cognito.CognitoSeedPool{{
		ID: managedLoginPool, Region: "us-east-1",
		Clients: []cognito.CognitoSeedClient{{ID: managedLoginClient, Secret: managedLoginSecret, OAuth: &cognito.CognitoSeedOAuth{
			AllowedOAuthFlows: []string{"code"}, AllowedOAuthScopes: []string{"openid", "email", "profile"},
			CallbackURLs: []string{managedLoginCallback}, LogoutURLs: []string{managedLoginSignOut},
		}}},
		Users: []cognito.CognitoSeedUser{
			{Username: "alice", Email: "alice@example.test", Password: managedLoginPassword},
			{Username: "dormant", Email: "dormant@example.test", Password: managedLoginPassword, Enabled: &disabled},
		},
	}}}))

	ctx := t.Context()
	issuer := endpoint + "/" + managedLoginPool
	provider, err := oidc.NewProvider(ctx, issuer)
	require.NoError(t, err)
	var discovered struct {
		EndSession string `json:"end_session_endpoint"`
	}
	require.NoError(t, provider.Claims(&discovered))
	endpointConfig := provider.Endpoint()
	endpointConfig.AuthStyle = oauth2.AuthStyleInHeader
	config := oauth2.Config{
		ClientID: managedLoginClient, ClientSecret: managedLoginSecret, Endpoint: endpointConfig,
		RedirectURL: managedLoginCallback, Scopes: []string{oidc.ScopeOpenID, "email", "profile"},
	}
	verifier := provider.Verifier(&oidc.Config{ClientID: managedLoginClient})

	// Discovery, authorize, sign-in form, code exchange and ID token checks.
	pkce := oauth2.GenerateVerifier()
	code := signInForCode(t, config.AuthCodeURL("state-1", oidc.Nonce("nonce-1"), oauth2.S256ChallengeOption(pkce)), "alice", "state-1")
	token, err := config.Exchange(ctx, code, oauth2.VerifierOption(pkce))
	require.NoError(t, err)
	rawID, _ := token.Extra("id_token").(string)
	require.NotEmpty(t, rawID)
	require.NotEmpty(t, token.RefreshToken)
	idToken, err := verifier.Verify(ctx, rawID)
	require.NoError(t, err)
	require.Equal(t, "nonce-1", idToken.Nonce)
	require.Equal(t, issuer, idToken.Issuer)
	require.Equal(t, []string{managedLoginClient}, idToken.Audience)
	var claims struct {
		Email         string `json:"email"`
		EmailVerified bool   `json:"email_verified"`
		TokenUse      string `json:"token_use"`
		Username      string `json:"cognito:username"`
	}
	require.NoError(t, idToken.Claims(&claims))
	require.Equal(t, "alice@example.test", claims.Email)
	require.True(t, claims.EmailVerified, "email_verified is a JSON boolean")
	require.Equal(t, "id", claims.TokenUse)
	require.Equal(t, "alice", claims.Username)

	info, err := provider.UserInfo(ctx, oauth2.StaticTokenSource(token))
	require.NoError(t, err)
	require.Equal(t, idToken.Subject, info.Subject)
	require.Equal(t, "alice@example.test", info.Email)
	require.True(t, info.EmailVerified)

	renewed, err := config.TokenSource(ctx, &oauth2.Token{RefreshToken: token.RefreshToken}).Token()
	require.NoError(t, err)
	require.NotEqual(t, token.AccessToken, renewed.AccessToken)
	renewedID, err := verifier.Verify(ctx, renewed.Extra("id_token").(string))
	require.NoError(t, err)
	require.Empty(t, renewedID.Nonce)

	requireOAuthError(t, "invalid_grant", func() error {
		_, err := config.Exchange(ctx, code, oauth2.VerifierOption(pkce))
		return err
	}, "a code is single-use")

	code = signInForCode(t, config.AuthCodeURL("state-2", oauth2.S256ChallengeOption(pkce)), "alice", "state-2")
	requireOAuthError(t, "invalid_grant", func() error {
		_, err := config.Exchange(ctx, code, oauth2.VerifierOption(oauth2.GenerateVerifier()))
		return err
	}, "wrong PKCE verifier")

	code = signInForCode(t, config.AuthCodeURL("state-3", oauth2.S256ChallengeOption(pkce)), "alice", "state-3")
	requireOAuthError(t, "invalid_request", func() error {
		_, err := config.Exchange(ctx, code)
		return err
	}, "a PKCE authorization needs its verifier")

	wrongSecret := config
	wrongSecret.ClientSecret = "not-the-client-secret-0000"
	code = signInForCode(t, config.AuthCodeURL("state-4"), "alice", "state-4")
	requireOAuthError(t, "invalid_client", func() error {
		_, err := wrongSecret.Exchange(ctx, code)
		return err
	}, "wrong client secret")

	foreignRedirect := config
	foreignRedirect.RedirectURL = "https://attacker.example.test/callback"
	response, body := browse(t, foreignRedirect.AuthCodeURL("state-5"), true)
	require.Equal(t, http.StatusBadRequest, response.StatusCode, body)
	require.Contains(t, body, "redirect_mismatch")

	response, body = submitSignIn(t, config.AuthCodeURL("state-6"), "dormant")
	require.Equal(t, http.StatusBadRequest, response.StatusCode)
	require.Contains(t, body, "User is disabled.")
	require.Empty(t, response.Header.Get("Location"))

	response, _ = browse(t, discovered.EndSession+"?"+url.Values{"client_id": {managedLoginClient}, "logout_uri": {managedLoginSignOut}}.Encode(), false)
	require.Equal(t, http.StatusFound, response.StatusCode)
	require.Equal(t, managedLoginSignOut, response.Header.Get("Location"))
}

var formAction = regexp.MustCompile(`<form method="post" action="([^"]+)"`)

// browse issues a browser GET, optionally following same-host redirects.
func browse(t *testing.T, target string, follow bool) (*http.Response, string) {
	t.Helper()
	client := &http.Client{CheckRedirect: func(request *http.Request, _ []*http.Request) error {
		if follow && !strings.HasPrefix(request.URL.String(), managedLoginCallback) {
			return nil
		}
		return http.ErrUseLastResponse
	}}
	response, err := client.Get(target)
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response, string(body)
}

// submitSignIn follows authorize to the sign-in page and posts the form.
func submitSignIn(t *testing.T, authURL, username string) (*http.Response, string) {
	t.Helper()
	page, body := browse(t, authURL, true)
	require.Equal(t, http.StatusOK, page.StatusCode, body)
	match := formAction.FindStringSubmatch(body)
	require.Len(t, match, 2, body)
	action, err := page.Request.URL.Parse(html.UnescapeString(match[1]))
	require.NoError(t, err)
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.PostForm(action.String(), url.Values{"username": {username}, "password": {managedLoginPassword}})
	require.NoError(t, err)
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response, string(content)
}

func signInForCode(t *testing.T, authURL, username, state string) string {
	t.Helper()
	response, body := submitSignIn(t, authURL, username)
	require.Equal(t, http.StatusFound, response.StatusCode, body)
	location, err := url.Parse(response.Header.Get("Location"))
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(location.String(), managedLoginCallback+"?"), location.String())
	require.Equal(t, state, location.Query().Get("state"))
	return location.Query().Get("code")
}

func requireOAuthError(t *testing.T, code string, call func() error, message string) {
	t.Helper()
	var retrieve *oauth2.RetrieveError
	err := call()
	require.True(t, errors.As(err, &retrieve), "%s: %v", message, err)
	require.Equal(t, code, retrieve.ErrorCode, message)
}
