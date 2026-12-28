package cognitotrigger

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

const senderKeyARN = "arn:aws:kms:us-east-1:000000000000:key/one"

func TestEmailSenderConfiguration(t *testing.T) {
	handler := func() *Entry { return &Entry{Handler: "mail.mjs"} }
	for name, test := range map[string]struct {
		pool  Pool
		valid bool
	}{
		"sender alone":        {Pool{CustomEmailSender: &Entry{Handler: "mail.mjs", TimeoutSeconds: 900}, KMSKeyID: senderKeyARN}, true},
		"sender without key":  {Pool{CustomEmailSender: handler()}, false},
		"key without sender":  {Pool{DefineAuthChallenge: handler(), CreateAuthChallenge: handler(), VerifyAuthChallengeResponse: handler(), KMSKeyID: senderKeyARN}, false},
		"partial custom auth": {Pool{CustomEmailSender: handler(), KMSKeyID: senderKeyARN, DefineAuthChallenge: handler()}, false},
		"nothing":             {Pool{}, false},
		"over Lambda's limit": {Pool{CustomEmailSender: &Entry{Handler: "mail.mjs", TimeoutSeconds: 901}, KMSKeyID: senderKeyARN}, false},
	} {
		err := (&Config{Pools: map[string]Pool{"p": test.pool}}).Validate()
		require.Equal(t, test.valid, err == nil, "%s: %v", name, err)
	}
}

func TestEmailSenderIsNotAwaitedButIsJoined(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	runner, err := New(&Config{Pools: map[string]Pool{"p": {CustomEmailSender: &Entry{Handler: "mail.mjs"}, KMSKeyID: senderKeyARN}}},
		fixtureExecution{execute: func(_ context.Context, _, name string, _ []byte) (ExecutionResult, error) {
			require.Equal(t, CustomEmailSender, name)
			close(entered)
			<-release
			return ExecutionResult{}, errors.New("handler failed")
		}})
	require.NoError(t, err)
	require.False(t, runner.Supports("p"), "a sender is not custom authentication")
	key, ok := runner.EmailSenderKey("p")
	require.True(t, ok)
	require.Equal(t, senderKeyARN, key)

	reported := make(chan struct{})
	failed := make(chan error, 1)
	require.NoError(t, runner.InvokeAsync("p", CustomEmailSender, map[string]any{}, func(err error) { failed <- err; <-reported }))
	<-entered
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	require.Error(t, runner.Close(expired), "an accepted event is still running")
	require.Error(t, runner.InvokeAsync("p", CustomEmailSender, map[string]any{}, func(error) {}), "closed")
	close(release)
	require.Error(t, <-failed)
	runner.mu.Lock()
	active := len(runner.active)
	runner.mu.Unlock()
	close(reported)
	require.NoError(t, runner.Close(t.Context()))
	require.Equal(t, 1, active, "shutdown must join failure reporting")
}
