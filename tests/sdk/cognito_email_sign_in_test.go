//go:build sdksmoke

package sdk

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/lyeith/eventbus/internal/app"
	"github.com/lyeith/eventbus/internal/cognito"
	"github.com/lyeith/eventbus/internal/cognitotrigger"
	"github.com/lyeith/eventbus/internal/kms"
	"github.com/lyeith/eventbus/internal/server"
	"github.com/stretchr/testify/require"
)

// The AWS SDK signs a person up and in by emailed codes that only the
// application's own sender, a real Node handler, can read.
func TestCognitoEmailSignInJavascriptSDKSmoke(t *testing.T) {
	const poolID, keyARN = "us-east-1_mail", "arn:aws:kms:us-east-1:000000000000:key/11111111-2222-3333-4444-555555555555"
	node, directory := sdkNode(t), t.TempDir()
	letters := make(chan []byte, 16)
	mailbox := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			letter, _ := io.ReadAll(r.Body)
			letters <- letter
			return
		}
		select {
		case letter := <-letters:
			_, _ = w.Write(letter)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(mailbox.Close)
	serving := httptest.NewUnstartedServer(nil)
	endpoint := "http://" + serving.Listener.Addr().String()

	store, err := cognito.OpenCognitoStore(filepath.Join(directory, "cognito.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	require.NoError(t, cognito.ApplyCognitoSeed(t.Context(), store, &cognito.CognitoSeedFile{Pools: []cognito.CognitoSeedPool{{
		ID: poolID, Region: "us-east-1", AllowedFirstAuthFactors: []string{"PASSWORD", "EMAIL_OTP"}, AutoVerifiedAttributes: []string{"email"},
	}}}))
	triggers, err := app.NewCognitoTriggers(&cognitotrigger.Config{Node: node, Pools: map[string]cognitotrigger.Pool{poolID: {
		KMSKeyID: keyARN,
		CustomEmailSender: &cognitotrigger.Entry{Handler: fixturePath("javascript", "triggers", "email_sender.mjs"), TimeoutSeconds: 15,
			Env: map[string]string{"AWS_ENDPOINT_URL_KMS": endpoint, "KEY_ARN": keyARN, "MAILBOX_URL": mailbox.URL}},
	}}}, directory)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		require.NoError(t, triggers.Close(ctx))
	})
	keys := kms.New()
	serving.Config.Handler = server.New(server.Services{
		Cognito:     cognito.NewHandler(store, cognito.Options{IssuerBase: endpoint, Triggers: triggers, EmailSender: app.NewCognitoEmailSender(triggers, keys)}),
		CognitoURLs: &server.CognitoURLs{Issuer: endpoint, JWKS: endpoint},
		KMS:         keys,
	})
	serving.Start()
	t.Cleanup(serving.Close)

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	output, err := runJavascriptSDKProcess(ctx, node, fixturePath("javascript", "email_sign_in.mjs"), nil, append(sdkEnvironment(directory, endpoint, poolID, ""),
		"SMOKE_STATE_PATH="+filepath.Join(directory, "state.json"), "MAILBOX_URL="+mailbox.URL))
	t.Logf("sign-in by emailed code through the application's sender:\n%s", output)
	require.NoError(t, err)
}
