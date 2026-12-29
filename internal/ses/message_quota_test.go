package ses

import (
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net/textproto"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Use real multipart boundaries and encoders as an independent quota oracle.
func encodedMIMEBytes(email map[string]any) int64 {
	var counter strings.Builder
	_, _ = fmt.Fprintf(&counter, "From: %s\r\nSubject: %s\r\nMIME-Version: 1.0\r\n", sesString(email["from"]), mime.QEncoding.Encode("UTF-8", sesString(email["subject"])))
	for _, key := range []string{"ToAddresses", "CcAddresses", "BccAddresses"} {
		_, _ = fmt.Fprintf(&counter, "%s: %s\r\n", key, strings.Join(sesStrings(sesObject(email["destination"])[key]), ", "))
	}
	for _, value := range sesAnyList(email["headers"]) {
		header := sesObject(value)
		_, _ = fmt.Fprintf(&counter, "%s: %s\r\n", sesString(header["Name"]), sesString(header["Value"]))
	}
	mixed := multipart.NewWriter(&counter)
	_ = mixed.SetBoundary("eventbus-ses-mixed-boundary")
	_, _ = fmt.Fprintf(&counter, "Content-Type: multipart/mixed; boundary=%q\r\n\r\n", mixed.Boundary())
	bodyHeader := textproto.MIMEHeader{"Content-Type": {"multipart/alternative; boundary=eventbus-ses-body-boundary"}}
	bodyWriter, _ := mixed.CreatePart(bodyHeader)
	alternative := multipart.NewWriter(bodyWriter)
	_ = alternative.SetBoundary("eventbus-ses-body-boundary")
	for _, part := range []struct{ key, mediaType string }{{"text", "text/plain"}, {"html", "text/html"}, {"delivery_status", "message/delivery-status"}} {
		if data, present := email[part.key]; present && data != nil {
			header := textproto.MIMEHeader{"Content-Type": {part.mediaType + "; charset=UTF-8"}, "Content-Transfer-Encoding": {"quoted-printable"}}
			writer, _ := alternative.CreatePart(header)
			encoded := quotedprintable.NewWriter(writer)
			_, _ = io.WriteString(encoded, sesString(data))
			_ = encoded.Close()
		}
	}
	_ = alternative.Close()
	_ = mixed.Close()
	return int64(counter.Len())
}

func TestMIMEQuotaAtEncodedSize(t *testing.T) {
	for mask := 0; mask < 8; mask++ {
		for _, body := range []string{"", "plain text\n", strings.Repeat("=é\r\n\t \r", 87), strings.Repeat("a", 74) + " \n\x00"} {
			email := map[string]any{
				"from":        "Sender <a@example.test>",
				"destination": map[string]any{"ToAddresses": []any{"b@example.test", "c@example.test"}, "CcAddresses": []string{"d@example.test"}},
				"subject":     strings.Repeat("É雪", 18),
				"headers":     []any{map[string]any{"Name": "X-Extra", "Value": "with data"}},
			}
			for i, key := range []string{"text", "html", "delivery_status"} {
				if mask&(1<<i) != 0 {
					email[key] = body
				}
			}
			const attachments = 617
			size := encodedMIMEBytes(email) + attachments
			require.Nil(t, sesCheckMessageSize(email, attachments, size), "mask %d", mask)
			require.NotNil(t, sesCheckMessageSize(email, attachments, size-1), "mask %d", mask)
		}
	}
}

// Only quota accounting. The handler and file sync are in BenchmarkSimpleTextSend.
func BenchmarkMIMEBodyCost(b *testing.B) {
	for _, n := range []int{128, 4096, 65536, 1048576} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			email := map[string]any{"from": "sender@example.test", "destination": map[string]any{"ToAddresses": []any{"to@example.test"}}, "subject": "Hello", "text": strings.Repeat("x", n)}
			b.ReportAllocs()
			for b.Loop() {
				if sesCheckMessageSize(email, 0, sesV2MaxMessageBytes) != nil {
					b.Fatal("rejected")
				}
			}
		})
	}
}
