package messaging

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/lyeith/eventbus/internal/awsprotocol"
	"github.com/stretchr/testify/require"
)

func TestUnknownQueryActionUsesIdentifiedNamespace(t *testing.T) {
	handler := NewHandler(NewBroker("us-east-1", "000000000000", 4100))
	for _, test := range []struct{ version, namespace string }{
		{"", ""}, {"unknown", ""}, {"2010-03-31", awsprotocol.SNSNamespace}, {"2012-11-05", awsprotocol.SQSNamespace},
	} {
		t.Run(test.version, func(t *testing.T) {
			form := url.Values{"Action": {"UnknownAction"}, "Version": {test.version}}
			r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
			r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			w := httptest.NewRecorder()
			handler.ServeQuery(w, r, "UnknownAction")
			var body struct {
				XMLName   xml.Name
				RequestID string `xml:"RequestId"`
			}
			require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &body))
			require.Equal(t, test.namespace, body.XMLName.Space)
			require.NotEmpty(t, body.RequestID)
			require.Equal(t, w.Header().Get("X-Amzn-RequestId"), body.RequestID)
			require.Equal(t, http.StatusBadRequest, w.Code)
		})
	}
}

func TestSQSQuerySuccessSharesResponseRequestID(t *testing.T) {
	handler := NewHandler(NewBroker("us-east-1", "000000000000", 4100))
	form := url.Values{"Action": {"CreateQueue"}, "Version": {"2012-11-05"}, "QueueName": {"owned-wire"}}
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	handler.ServeQuery(w, r, "CreateQueue")
	var body struct {
		RequestID string `xml:"ResponseMetadata>RequestId"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &body))
	require.Equal(t, http.StatusOK, w.Code)
	require.NotEmpty(t, body.RequestID)
	require.Equal(t, w.Header().Get("X-Amzn-RequestId"), body.RequestID)
}

// AddPermission and RemovePermission are the two Query operations shared by
// SQS and SNS. Successful responses identify the selected service by namespace.
func TestSharedQueryActionsUseTheAddressedService(t *testing.T) {
	broker, api, _, _ := setupTestServer(t)
	queue := broker.CreateQueue("shared", 0, 0)
	topic := broker.CreateTopic("shared")
	for _, tc := range []struct {
		name, path, version, queueURL, namespace string
	}{
		{"queue path", "/queue/shared", "", "", awsprotocol.SQSNamespace},
		{"account path", "/000000000000/shared/", "", "", awsprotocol.SQSNamespace},
		{"queue URL overrides path", "/000000000000/missing", "", queue.url, awsprotocol.SQSNamespace},
		{"root queue URL", "/", "", queue.url, awsprotocol.SQSNamespace},
		{"versionless root", "/", "", "", awsprotocol.SNSNamespace},
		{"explicit SNS version", "/queue/shared", "2010-03-31", queue.url, awsprotocol.SNSNamespace},
		{"SNS account path", "/000000000000/shared/", "2010-03-31", "", awsprotocol.SNSNamespace},
		{"unknown version", "/000000000000/shared/", "unknown", "", awsprotocol.SNSNamespace},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, action := range []string{"AddPermission", "RemovePermission"} {
				t.Run(action, func(t *testing.T) {
					form := url.Values{"Action": {action}, "Label": {strings.ReplaceAll(tc.name, " ", "_")}, "AWSAccountId.1": {"123456789012"}}
					if tc.version != "" {
						form.Set("Version", tc.version)
					}
					if tc.queueURL != "" {
						form.Set("QueueUrl", tc.queueURL)
					}
					if tc.namespace == awsprotocol.SQSNamespace {
						form.Set("Action.1", "SendMessage")
					} else {
						form.Set("TopicArn", topic.arn)
						form.Set("ActionName.1", "Publish")
					}
					response, err := api.Client().PostForm(api.URL+tc.path, form)
					require.NoError(t, err)
					defer response.Body.Close()
					var body struct{ XMLName xml.Name }
					require.NoError(t, xml.NewDecoder(response.Body).Decode(&body))
					require.Equal(t, xml.Name{Space: tc.namespace, Local: action + "Response"}, body.XMLName)
					require.Equal(t, http.StatusOK, response.StatusCode)
				})
			}
		})
	}
}
