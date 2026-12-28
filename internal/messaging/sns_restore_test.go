package messaging

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSNSRestoreChecksCurrentSubscriptionRules(t *testing.T) {
	for _, change := range []string{"resubscribed_endpoint", "increased_message_limit"} {
		t.Run(change, func(t *testing.T) {
			b := newTestBroker()
			h := NewHandler(b)
			topic := b.CreateTopic("restore")
			var capture bytes.Buffer
			b.SetSNSCapture(NewSNSCapture(&capture))
			query := func(action string, form url.Values, status int) string {
				t.Helper()
				r := httptest.NewRequest(http.MethodPost, "/", nil)
				r.Form = form
				w := httptest.NewRecorder()
				h.ServeQuery(w, r, action)
				assert.Equal(t, status, w.Code, "%s: %s", action, w.Body.String())
				return w.Body.String()
			}
			token := func(operation string) string {
				t.Helper()
				records := snsLambdaCaptureRecords(t, &capture)
				capture.Reset()
				require.Len(t, records, 1)
				require.Equal(t, operation, records[0].Operation)
				value, _ := records[0].Details["token"].(string)
				require.NotEmpty(t, value)
				return value
			}

			subscribe := url.Values{"TopicArn": {topic.arn}, "Protocol": {"email"}, "Endpoint": {"subscriber@example.test"}}
			query("Subscribe", subscribe, http.StatusOK)
			confirmed := query("ConfirmSubscription", url.Values{"TopicArn": {topic.arn}, "Token": {token("Subscribe")}}, http.StatusOK)
			original := mobileTestElement(t, confirmed, "SubscriptionArn")
			require.NotEmpty(t, original)
			query("Unsubscribe", url.Values{"SubscriptionArn": {original}}, http.StatusOK)
			restore := token("Unsubscribe")

			if change == "resubscribed_endpoint" {
				query("Subscribe", subscribe, http.StatusOK)
			} else {
				query("SetTopicAttributes", url.Values{
					"TopicArn": {topic.arn}, "AttributeName": {"MaximumMessageSize"}, "AttributeValue": {"1048576"},
				}, http.StatusOK)
			}
			before, err := b.ListSubscriptionsByTopic(topic.arn)
			require.NoError(t, err)
			if change == "resubscribed_endpoint" {
				require.Len(t, before, 1)
				require.NotEqual(t, original, before[0].ARN)
				require.True(t, before[0].Pending)
			} else {
				require.Empty(t, before)
			}

			body := query("ConfirmSubscription", url.Values{"TopicArn": {topic.arn}, "Token": {restore}}, http.StatusBadRequest)
			assert.Equal(t, "InvalidParameter", mobileTestElement(t, body, "Code"))
			after, err := b.ListSubscriptionsByTopic(topic.arn)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}
