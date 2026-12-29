package ses

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const textSend = `{"Content":{"Simple":{"Body":{"Text":{"Charset":"UTF-8","Data":"A message for André.\n\nhttps://example.test/invitations/123?topic=work&view=first\n"}},"Subject":{"Charset":"UTF-8","Data":"An invitation to join"}}},"Destination":{"ToAddresses":["recipient@example.test"]},"FromEmailAddress":"sender@example.test","ReplyToAddresses":["reply@example.test"]}`

func sendText(h *Handler) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v2/email/outbound-emails", strings.NewReader(textSend))
	r.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(w, r)
	return w
}

func TestSimpleTextCaptureAtResponse(t *testing.T) {
	var buf strings.Builder
	manager := NewSESManager(SESFixtures{}, NewSESCapture(&buf))
	t.Cleanup(func() { require.NoError(t, manager.Close()) })
	w := sendText(NewHandler(manager))
	require.Equal(t, http.StatusOK, w.Code)
	var record map[string]any
	require.NoError(t, json.Unmarshal([]byte(buf.String()), &record))
	require.Len(t, record, 9)
	require.Equal(t, "sesv2", record["api"])
	require.Equal(t, "2019-09-27", record["api_version"])
	require.Equal(t, "SendEmail", record["operation"])
	require.Equal(t, w.Header().Get("x-amzn-requestid"), record["request_id"])
	require.EqualValues(t, 1, record["schema_version"])
	_, err := time.Parse(time.RFC3339Nano, sesString(record["timestamp"]))
	require.NoError(t, err)
	captured, err := json.Marshal(record["request"])
	require.NoError(t, err)
	require.JSONEq(t, textSend, string(captured))
	outcome := sesObject(record["outcome"])
	require.Len(t, outcome, 2)
	require.EqualValues(t, http.StatusOK, outcome["http_status"])
	response, err := json.Marshal(outcome["response"])
	require.NoError(t, err)
	require.JSONEq(t, w.Body.String(), string(response))
	emails := sesAnyList(record["emails"])
	require.Len(t, emails, 1)
	email := sesObject(emails[0])
	require.Equal(t, sesObject(outcome["response"])["MessageId"], email["message_id"])
	require.Equal(t, "A message for André.\n\nhttps://example.test/invitations/123?topic=work&view=first\n", email["text"])
	require.Equal(t, []any{"reply@example.test"}, email["reply_to"])
	require.Empty(t, manager.accepted)
}

func BenchmarkSimpleTextSend(b *testing.B) {
	for _, name := range []string{"discard", "synced_file"} {
		b.Run(name, func(b *testing.B) {
			capture := NewSESCapture(io.Discard)
			if name == "synced_file" {
				var err error
				capture, err = OpenSESCapture(filepath.Join(b.TempDir(), "ses.jsonl"))
				require.NoError(b, err)
			}
			manager := NewSESManager(SESFixtures{}, capture)
			b.Cleanup(func() { require.NoError(b, manager.Close()) })
			h := NewHandler(manager)
			b.ReportAllocs()
			for b.Loop() {
				if w := sendText(h); w.Code != http.StatusOK {
					b.Fatal(w.Body.String())
				}
			}
		})
	}
}
