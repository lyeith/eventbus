package messaging

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type inspectingHTTPTransport struct {
	t     *testing.T
	b     *Broker
	topic string
	calls int
}

func (f *inspectingHTTPTransport) Allows(endpoint string) bool {
	f.calls++
	checkSNSCallback(f.t, func() {
		_, err := f.b.ListSubscriptionsByTopic(f.topic)
		assert.NoError(f.t, err)
	})
	return true
}

func (*inspectingHTTPTransport) Post(context.Context, string, http.Header, string) (int, error) {
	return http.StatusNoContent, nil
}

func TestSNSHTTPSelectionCanReadTopic(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("http-selection")
	transport := &inspectingHTTPTransport{t: t, b: b, topic: topic.ARN()}
	b.SetSNSHTTPTransport(transport)
	b.SetSNSHTTPCallbackOrigin("http://localhost:4400")
	defer func() { require.NoError(t, b.CloseSNSDeliveries(t.Context())) }()

	control := func(action string, values url.Values) {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		r.Form = values
		w := httptest.NewRecorder()
		NewHandler(b).ServeQuery(w, r, action)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	}

	sub, err := b.Subscribe(topic.ARN(), "https", "https://localhost/hook", nil)
	require.NoError(t, err)
	assert.Equal(t, 1, transport.calls, "subscribe")
	control("ConfirmSubscription", url.Values{"TopicArn": {topic.ARN()}, "Token": {sub.Token}})
	_, err = b.Publish(topic.ARN(), "payload", nil)
	require.NoError(t, err)
	assert.Equal(t, 2, transport.calls, "publish")
	control("Unsubscribe", url.Values{"SubscriptionArn": {sub.ARN}})
	assert.Equal(t, 3, transport.calls, "unsubscribe")
}

func TestSNSHTTPSelectionKeepsEmailConfirmationOnListener(t *testing.T) {
	b := newTestBroker()
	b.SetOrigin("http://localhost:4455")
	b.SetSNSHTTPCallbackOrigin("http://localhost:4400")
	topic := b.CreateTopic("email-confirmation")
	transport := &inspectingHTTPTransport{t: t, b: b, topic: topic.ARN()}
	b.SetSNSHTTPTransport(transport)
	var capture bytes.Buffer
	b.SetSNSCapture(NewSNSCapture(&capture))
	_, err := b.Subscribe(topic.ARN(), "email", "fixture@example.test", nil)
	require.NoError(t, err)
	require.NoError(t, b.CloseSNSDeliveries(t.Context()))
	require.Zero(t, transport.calls)
	var record SNSCaptureRecord
	require.NoError(t, json.Unmarshal(capture.Bytes(), &record))
	var envelope struct{ SubscribeURL string }
	require.NoError(t, json.Unmarshal([]byte(record.Message), &envelope))
	link, err := url.Parse(envelope.SubscribeURL)
	require.NoError(t, err)
	require.Equal(t, "localhost:4455", link.Host)
	require.Equal(t, "ConfirmSubscription", link.Query().Get("Action"))
}
