package ses

import (
	"encoding/base64"
	"fmt"
	"maps"
	"mime/quotedprintable"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// docs/SES.md sets a per-message 40 MiB MIME limit. Thirty identical parts
// leave 10 KiB before part headers and body (76 base64 columns per line).
// Share the input string so the test needs only one attachment in memory.
func TestSESV2BulkAttachmentLimitPerRecipient(t *testing.T) {
	const partBytes = 1021440
	raw := base64.StdEncoding.EncodeToString(make([]byte, partBytes))
	attachments := make([]any, 30)
	for i := range attachments {
		attachments[i] = map[string]any{"FileName": "data.bin", "RawContent": raw, "ContentTransferEncoding": "BASE64"}
	}
	headers := make([]any, 12)
	for i := range headers {
		headers[i] = map[string]any{"Name": fmt.Sprintf("X-Extra-%d", i), "Value": strings.Repeat("x", 950)}
	}
	manager := sesV2TestManager()
	const sender = "sender@example.com"
	template := map[string]any{"TemplateName": "welcome", "TemplateData": `{"name":"Ada"}`, "Attachments": attachments}
	var entries []any
	for i := range 4 {
		destination := map[string]any{"ToAddresses": []any{fmt.Sprintf("to%d@example.com", i)}}
		entry := map[string]any{"Destination": destination}
		single := maps.Clone(template)
		switch i {
		case 1:
			entry["ReplacementHeaders"], single["Headers"] = headers, headers
		case 2, 3:
			data := `{"name":"Bea"}`
			if i == 3 {
				data = `{"name":"` + strings.Repeat("x", 12<<10) + `"}`
			}
			entry["ReplacementEmailContent"] = map[string]any{"ReplacementTemplate": map[string]any{"ReplacementTemplateData": data}}
			single["TemplateData"] = data
		}
		entries = append(entries, entry)
		_, err := manager.sendV2("SendEmail", map[string]any{
			"FromEmailAddress": sender, "Destination": destination, "Content": map[string]any{"Template": single},
		})
		if i == 1 || i == 3 {
			sesV2RequireError(t, err, "MessageRejected", 400)
		} else {
			require.Nil(t, err)
		}
	}

	bulk, err := manager.sendV2("SendBulkEmail", map[string]any{
		"FromEmailAddress": sender, "DefaultContent": map[string]any{"Template": template}, "BulkEmailEntries": entries,
	})
	require.Nil(t, err)
	results := bulk.Output["BulkEmailEntryResults"].([]any)
	require.Len(t, results, 4)
	for _, entry := range []int{1, 3} {
		require.Equal(t, "MESSAGE_REJECTED", sesObject(results[entry])["Status"])
		require.NotContains(t, sesObject(results[entry]), "MessageId")
	}
	require.Len(t, bulk.Emails, 2)
	for index, entry := range []int{0, 2} {
		email := bulk.Emails[index]
		require.Equal(t, "SUCCESS", sesObject(results[entry])["Status"])
		require.Equal(t, entry, email["entry_index"])
		require.Equal(t, []string{"Hello Ada", "Hello Bea"}[index], email["subject"])
		parts := email["attachments"].([]any)
		require.Len(t, parts, len(attachments))
		last := sesObject(parts[len(parts)-1])
		require.Equal(t, int64(partBytes), last["content_bytes"])
		require.Equal(t, "BASE64", last["ContentTransferEncoding"])
		require.Equal(t, "DefaultContent.Template.Attachments[29].RawContent", last["raw_content_path"])
		require.NotContains(t, last, "RawContent")
	}
	require.NotContains(t, template, "Headers")
	require.Equal(t, `{"name":"Ada"}`, template["TemplateData"])
	for _, item := range attachments {
		require.True(t, sesObject(item)["RawContent"] == raw, "original capture must retain the submitted bytes")
	}
}

// Count two parts after the body. The quota includes the leading CRLF on
// each boundary and the encoded payload. Capture reports decoded bytes.
func TestSESV2QuotedPrintableAttachmentSize(t *testing.T) {
	payload := strings.Repeat("a", 767) + "\r\n\x00=\t\r\nlast "
	var encoded strings.Builder
	writer := quotedprintable.NewWriter(&encoded)
	_, err := writer.Write([]byte(payload))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	const prefix = "\r\n--eventbus-ses-mixed-boundary\r\n" +
		"Content-Disposition: inline; filename=data.txt\r\n" +
		"Content-Transfer-Encoding: quoted-printable\r\n" +
		"Content-Type: text/plain\r\n\r\n"
	attachment := map[string]any{
		"FileName": "data.txt", "ContentType": "text/plain", "ContentDisposition": "INLINE",
		"ContentTransferEncoding": "QUOTED_PRINTABLE", "RawContent": base64.StdEncoding.EncodeToString([]byte(payload)),
	}
	email := map[string]any{}
	size, invalid := sesV2ContentExtras(map[string]any{"Attachments": []any{attachment, attachment}}, email, "Content.Simple")
	require.Nil(t, invalid)
	require.EqualValues(t, 2*(len(prefix)+encoded.Len()), size)
	for _, part := range email["attachments"].([]any) {
		require.Equal(t, int64(len(payload)), sesObject(part)["content_bytes"])
	}
}

func BenchmarkSESV2BulkSharedAttachment(b *testing.B) {
	manager := sesV2TestManager()
	raw := base64.StdEncoding.EncodeToString(make([]byte, 256<<10))
	template := map[string]any{"TemplateName": "welcome", "TemplateData": `{"name":"Ada"}`, "Attachments": []any{
		map[string]any{"FileName": "data.bin", "RawContent": raw, "ContentTransferEncoding": "BASE64"},
	}}
	entries := make([]any, 10)
	for i := range entries {
		entries[i] = map[string]any{"Destination": map[string]any{"ToAddresses": []any{fmt.Sprintf("to%d@example.com", i)}}}
	}
	input := map[string]any{"FromEmailAddress": "sender@example.com", "DefaultContent": map[string]any{"Template": template}, "BulkEmailEntries": entries}
	b.ReportAllocs()
	for b.Loop() {
		result, err := manager.sendV2("SendBulkEmail", input)
		if err != nil || len(result.Emails) != len(entries) {
			b.Fatalf("accepted %d of %d, error %v", len(result.Emails), len(entries), err)
		}
	}
}
