package server_test

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/lyeith/eventbus/internal/server"
	"github.com/stretchr/testify/require"
)

// Managed login is browser and form traffic without X-Amz-Target; the router
// must reach Cognito before AWS protocol selection, and only on its paths.
func TestManagedLoginRoutesReachCognito(t *testing.T) {
	router := server.New(composedServices(t))

	result := request(router, "POST", "/oauth2/token", "", "grant_type=authorization_code&client_id=missing")
	require.Equal(t, http.StatusBadRequest, result.Code, result.Body.String())
	var body map[string]string
	require.NoError(t, json.Unmarshal(result.Body.Bytes(), &body))
	require.Equal(t, "invalid_client", body["error"])

	result = request(router, "GET", "/oauth2/authorize?client_id=missing&redirect_uri=https://app.example.test/cb", "", "")
	require.Equal(t, http.StatusBadRequest, result.Code)
	require.Contains(t, result.Body.String(), "invalid_request")

	for _, path := range []string{"/login?client_id=missing", "/logout"} {
		result = request(router, "GET", path, "", "")
		require.Equal(t, http.StatusBadRequest, result.Code, path)
	}
	result = request(router, "GET", "/oauth2/userInfo", "", "")
	require.Equal(t, http.StatusBadRequest, result.Code)
	require.Contains(t, result.Header().Get("WWW-Authenticate"), "invalid_request")

	result = request(router, "GET", "/us-east-1_missing/.well-known/openid-configuration", "", "")
	require.Equal(t, http.StatusNotFound, result.Code)

	result = request(router, "POST", "/", "AWSCognitoIdentityProviderService.ListUserPools", `{"MaxResults":1}`)
	require.Equal(t, http.StatusOK, result.Code, "AWS JSON routing is unchanged")
	result = request(router, "POST", "/loginx", "", "Action=ListQueues&Version=2012-11-05")
	require.Equal(t, http.StatusOK, result.Code, "lookalike paths keep Query routing: %s", result.Body.String())
}

func TestManagedLoginRoutesWithoutCognito(t *testing.T) {
	router := server.New(server.Services{})
	for _, path := range []string{"/oauth2/token", "/login", "/logout", "/pool/.well-known/openid-configuration"} {
		method := "GET"
		if path == "/oauth2/token" {
			method = "POST"
		}
		result := request(router, method, path, "", "")
		require.Equal(t, http.StatusServiceUnavailable, result.Code, path)
	}
}
