package ses

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type sesShortWriter struct{ calls int }

func (writer *sesShortWriter) Write(data []byte) (int, error) {
	writer.calls++
	return len(data) / 2, nil
}
func TestSESCaptureHTTPFailureCannotReturnMessageID(t *testing.T) {
	writer := &sesShortWriter{}
	server := NewHandler(NewSESManager(SESFixtures{}, NewSESCapture(writer)))
	request := httptest.NewRequest(http.MethodPost, "/v2/email/outbound-emails", strings.NewReader(`{"FromEmailAddress":"from@example.test","Destination":{"ToAddresses":["to@example.test"]},"Content":{"Simple":{"Subject":{"Data":"subject"},"Body":{"Text":{"Data":"body"}}}}}`))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	require.Equal(t, http.StatusInternalServerError, response.Code, response.Body.String())
	require.NotContains(t, response.Body.String(), "MessageId")
	require.Contains(t, response.Body.String(), "capture")
}

func TestSESHTTPErrorIsCapturedWithCorrelation(t *testing.T) {
	var buffer bytes.Buffer
	server := NewHandler(NewSESManager(SESFixtures{}, NewSESCapture(&buffer)))
	request := httptest.NewRequest(http.MethodPost, "/v2/email/outbound-emails", strings.NewReader(`{}`))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	require.Equal(t, http.StatusBadRequest, response.Code)
	var record map[string]any
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(buffer.Bytes()), &record))
	require.EqualValues(t, 1, record["schema_version"])
	require.Equal(t, "sesv2", record["api"])
	require.Equal(t, "SendEmail", record["operation"])
	require.NotEmpty(t, record["request_id"])
	require.Equal(t, record["request_id"], response.Header().Get("x-amzn-requestid"))
	outcome := sesObject(record["outcome"])
	require.EqualValues(t, http.StatusBadRequest, outcome["http_status"])
	require.NotEmpty(t, sesObject(outcome["error"])["code"])
}

func TestSESFixturesAndRenderCaptureView(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ses.yaml")
	require.NoError(t, os.WriteFile(path, []byte("templates:\n  welcome:\n    SubjectPart: 'Hello {{user.name}}'\n    HtmlPart: '<p>{{user.name}}</p>'\nrequire_verified_identities: true\nverified_identities: [example.test]\n"), 0600))
	fixtures, err := LoadSESFixtures(path)
	require.NoError(t, err)
	manager := NewSESManager(fixtures, NewSESCapture(io.Discard))
	fixtures.Templates["welcome"] = SESTemplate{SubjectPart: "changed by caller"}
	template, found := manager.template("arn:aws:ses:us-east-1:000000000000:template/welcome")
	require.True(t, found)
	rendered, err := sesRenderTemplate(template, map[string]any{"user": map[string]any{"name": "A & B"}})
	require.NoError(t, err)
	require.Equal(t, "Hello A & B", rendered["subject"])
	require.Equal(t, "<p>A & B</p>", rendered["html"])
	require.Nil(t, manager.checkSender("v2", "Sender <sender@example.test>"))
	require.Equal(t, "MessageRejected", manager.checkSender("v2", "other@unverified.test").Code)
	_, err = sesRenderTemplate(template, nil)
	require.Error(t, err)
	require.NoError(t, os.WriteFile(path, []byte("unknown_fixture: true\n"), 0600))
	_, err = LoadSESFixtures(path)
	require.Error(t, err)
}

func TestSESValidationRecipientBounds(t *testing.T) {
	recipients := make([]any, 50)
	for i := range recipients {
		recipients[i] = fmt.Sprintf("%d@example.test", i)
	}
	require.Nil(t, sesValidateRecipients("v2", map[string]any{"ToAddresses": recipients}))
	require.NotNil(t, sesValidateRecipients("v2", map[string]any{"ToAddresses": append(recipients, "extra@example.test")}))
	require.NotNil(t, sesValidateRecipients("v1", map[string]any{"ToAddresses": []any{12}}))
}

func TestSESTemplateDataContract(t *testing.T) {
	// The limit counts characters, including the JSON envelope, not UTF-8 bytes.
	full := `{"unused":"` + strings.Repeat("é", 262144-len(`{"unused":""}`)) + `"}`
	for _, tc := range []struct {
		name, data, subject string
		valid               bool
	}{
		{"large integer", `{"name":9007199254740993}`, "Hello 9007199254740993", true},
		{"numeric spelling", " {\"name\":9.00e+18} \n", "Hello 9.00e+18", true},
		{"limit", full, "", true},
		{"above limit", full + " ", "", false},
		{"trailing object", "{} {}", "", false},
		{"null", "null", "", false},
		{"overwritten overflow", `{"name":1e999,"name":"Ada"}`, "", false},
		{"nested overflow", `{"items":[{"n":1e999}]}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destination := sesV1TestDestination("to@example.test")
			v1, err1 := sesV1TestManager().sendV1("SendTemplatedEmail", map[string]any{
				"Source": "sender@example.test", "Destination": destination, "Template": "welcome", "TemplateData": tc.data,
			})
			v2, err2 := sesV2TestManager().sendV2("SendEmail", map[string]any{
				"FromEmailAddress": "sender@example.com", "Destination": destination,
				"Content": map[string]any{"Template": map[string]any{"TemplateName": "welcome", "TemplateData": tc.data}},
			})
			if !tc.valid {
				require.NotNil(t, err1)
				require.NotNil(t, err2)
				require.Equal(t, "InvalidParameterValue", err1.Code)
				require.Equal(t, "BadRequestException", err2.Code)
				return
			}
			require.Nil(t, err1)
			require.Nil(t, err2)
			for _, email := range []map[string]any{v1.Emails[0], v2.Emails[0]} {
				require.Equal(t, tc.data, email["template_data"])
				if tc.subject != "" {
					require.Equal(t, tc.subject, sesObject(email["rendered"])["subject"])
				} else {
					require.NotNil(t, email["capture_rendering_error"])
				}
			}
		})
	}
}
