//go:build sdksmoke

package sdk

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lyeith/eventbus/internal/cognito"
	"github.com/lyeith/eventbus/internal/server"
	"github.com/stretchr/testify/require"
)

// One server owns each disposable identity set. Tests that need to
// reopen the same accounts or signing key use a database file instead.
func newDisposableCognitoStore(t *testing.T) *cognito.CognitoStore {
	t.Helper()
	store, err := cognito.OpenCognitoStore(cognito.InMemoryDB)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func TestCognitoSDKSmoke(t *testing.T) {
	python := sdkPython(t)
	for _, script := range []string{"smoke_admin_ops.py", "smoke_initiate_auth.py", "smoke_tier_c.py"} {
		t.Run(script, func(t *testing.T) {
			store := newDisposableCognitoStore(t)
			serving := httptest.NewUnstartedServer(nil)
			endpoint := "http://" + serving.Listener.Addr().String()
			serving.Config.Handler = server.New(server.Services{
				Cognito:     cognito.NewHandler(store, cognito.Options{IssuerBase: endpoint}),
				CognitoURLs: &server.CognitoURLs{Issuer: endpoint, JWKS: endpoint},
			})
			t.Cleanup(serving.Close)
			pool := "sdk-pool-" + uuid.NewString()
			client := "sdk-client-" + uuid.NewString()
			require.NoError(t, store.UpsertPool(t.Context(), pool, "us-east-1"))
			require.NoError(t, store.UpsertClient(t.Context(), client, pool, ""))
			serving.Start()

			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			scriptPath := fixturePath("python", script)
			output, err := runSDKProcess(ctx, python, scriptPath, sdkEnvironment(t.TempDir(), endpoint, pool, client))
			t.Logf("real SDK %s:\n%s", script, output)
			require.NoError(t, err)
		})
	}
}
