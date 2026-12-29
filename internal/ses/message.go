package ses

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net/http"
	"net/mail"
	"net/textproto"
	"path/filepath"
	"strings"
)

// sesValidateRaw validates MIME without changing or copying the base64 payload
// into the normalized view. Both sending APIs retain it in the original request.
func sesValidateRaw(api, encoded string, limit int64) (map[string]any, *sesAPIError) {
	if encoded == "" {
		return nil, sesInvalid(api, "RawMessage.Data is required")
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, sesInvalid(api, "RawMessage.Data must be valid base64")
	}
	if int64(len(data)) > limit {
		return nil, sesInvalid(api, fmt.Sprintf("Raw message exceeds the %d MB size limit", limit/(1024*1024)))
	}
	if !bytes.Contains(data, []byte("\r\n\r\n")) && !bytes.Contains(data, []byte("\n\n")) {
		return nil, sesInvalid(api, "Raw message must contain headers and body separated by a blank line")
	}
	for remaining := data; ; {
		line, rest, found := bytes.Cut(remaining, []byte("\n"))
		line = bytes.TrimSuffix(line, []byte("\r"))
		if len(line)+2 > 1000 {
			return nil, sesInvalid(api, "Raw message lines must not exceed 1000 characters including CRLF")
		}
		if !found {
			break
		}
		remaining = rest
	}
	message, err := mail.ReadMessage(bytes.NewReader(data))
	if err != nil {
		return nil, sesInvalid(api, "Invalid raw message headers: "+err.Error())
	}
	from, err := mail.ParseAddress(message.Header.Get("From"))
	if err != nil {
		return nil, sesInvalid(api, "Raw message requires a valid From header")
	}
	if apiErr := sesValidateAddress(api, "From", from.Address); apiErr != nil {
		return nil, apiErr
	}
	destination := map[string]any{}
	for _, header := range []struct{ name, field string }{{"To", "ToAddresses"}, {"Cc", "CcAddresses"}, {"Bcc", "BccAddresses"}} {
		var addresses []any
		for _, value := range message.Header[header.name] {
			parsed, err := mail.ParseAddressList(value)
			if err != nil {
				return nil, sesInvalid(api, "Invalid raw "+header.name+" address header")
			}
			for _, address := range parsed {
				if apiErr := sesValidateAddress(api, header.name, address.Address); apiErr != nil {
					return nil, apiErr
				}
				addresses = append(addresses, address.Address)
			}
		}
		if len(addresses) != 0 {
			destination[header.field] = addresses
		}
	}
	parts := 0
	if err := sesValidateMIMEBody(message.Header.Get("Content-Type"), message.Header.Get("Content-Transfer-Encoding"), message.Header.Get("Content-Disposition"), message.Body, &parts); err != nil {
		if rejected, ok := err.(sesUnsupportedAttachmentError); ok {
			return nil, &sesAPIError{Code: "MessageRejected", Message: rejected.Error(), Status: http.StatusBadRequest}
		}
		return nil, sesInvalid(api, "Invalid raw MIME message: "+err.Error())
	}
	headers := map[string]any{}
	for name, values := range message.Header {
		headers[name] = values
	}
	subject := message.Header.Get("Subject")
	if decoded, err := (&mime.WordDecoder{}).DecodeHeader(subject); err == nil {
		subject = decoded
	}
	return map[string]any{"from": from.Address, "destination": destination, "subject": subject, "headers": headers, "configuration_set": message.Header.Get("X-SES-CONFIGURATION-SET")}, nil
}

type sesUnsupportedAttachmentError string

func (err sesUnsupportedAttachmentError) Error() string { return string(err) }

func sesValidateMIMEBody(contentType, encoding, disposition string, body io.Reader, count *int) error {
	*count++
	if *count > 500 {
		return fmt.Errorf("message exceeds 500 MIME parts")
	}
	mediaType := "text/plain"
	params := map[string]string{}
	if contentType != "" {
		var err error
		mediaType, params, err = mime.ParseMediaType(contentType)
		if err != nil {
			return err
		}
	}
	if filename := params["name"]; sesUnsupportedAttachment(filename) {
		return sesUnsupportedAttachmentError("Unsupported attachment file type: " + filename)
	}
	if disposition != "" {
		_, dispositionParams, err := mime.ParseMediaType(disposition)
		if err != nil {
			return err
		}
		if filename := dispositionParams["filename"]; sesUnsupportedAttachment(filename) {
			return sesUnsupportedAttachmentError("Unsupported attachment file type: " + filename)
		}
	}
	if !strings.HasPrefix(strings.ToLower(mediaType), "multipart/") {
		switch strings.ToLower(strings.TrimSpace(encoding)) {
		case "base64":
			body = base64.NewDecoder(base64.StdEncoding, body)
		case "quoted-printable":
			body = quotedprintable.NewReader(body)
		case "", "7bit", "8bit", "binary":
		default:
			return fmt.Errorf("unsupported MIME content-transfer-encoding: %s", encoding)
		}
		_, err := io.Copy(io.Discard, body)
		return err
	}
	if params["boundary"] == "" {
		return fmt.Errorf("multipart MIME content requires a boundary")
	}
	reader := multipart.NewReader(body, params["boundary"])
	found := false
	for {
		part, err := reader.NextRawPart()
		if err == io.EOF {
			if !found {
				return fmt.Errorf("multipart MIME body has no parts")
			}
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		err = sesValidateMIMEBody(part.Header.Get("Content-Type"), part.Header.Get("Content-Transfer-Encoding"), part.Header.Get("Content-Disposition"), part, count)
		_ = part.Close()
		if err != nil {
			return err
		}
	}
}

func sesUnsupportedAttachment(filename string) bool {
	extension := strings.ToLower(filepath.Ext(filename))
	const extensions = ".ade .adp .app .asp .bas .bat .cer .chm .cmd .com .cpl .crt .csh .der .exe .fxp .gadget .hlp .hta .inf .ins .isp .its .js .jse .ksh .lib .lnk .mad .maf .mag .mam .maq .mar .mas .mat .mau .mav .maw .mda .mdb .mde .mdt .mdw .mdz .msc .msh .msh1 .msh2 .mshxml .msh1xml .msh2xml .msi .msp .mst .ops .pcd .pif .plg .prf .prg .reg .scf .scr .sct .shb .shs .sys .ps1 .ps1xml .ps2 .ps2xml .psc1 .psc2 .tmp .url .vb .vbe .vbs .vps .vsmacros .vss .vst .vsw .vxd .ws .wsc .wsf .wsh .xnk"
	return extension != "" && strings.Contains(" "+extensions+" ", " "+extension+" ")
}

type sesSizeWriter int64

func (w *sesSizeWriter) Write(data []byte) (int, error) {
	*w += sesSizeWriter(len(data))
	return len(data), nil
}

const mixedBoundary = "eventbus-ses-mixed-boundary"
const bodyBoundary = "eventbus-ses-body-boundary"

func (w *sesSizeWriter) mixed() *multipart.Writer {
	mixed := multipart.NewWriter(w)
	_ = mixed.SetBoundary(mixedBoundary)
	return mixed
}

func sesCheckMessageSize(email map[string]any, attachmentBytes sesSizeWriter, limit int64) *sesAPIError {
	// Charge the fixed MIME frame without building and discarding multipart
	// writers for every recipient. Attachment parts include their separators.
	const frame = "From: \r\nSubject: \r\nMIME-Version: 1.0\r\n" +
		"Content-Type: multipart/mixed; boundary=\"" + mixedBoundary + "\"\r\n\r\n" +
		"--" + mixedBoundary + "\r\nContent-Type: multipart/alternative; boundary=" + bodyBoundary + "\r\n\r\n" +
		"\r\n--" + bodyBoundary + "--\r\n\r\n--" + mixedBoundary + "--\r\n"
	subject := mime.QEncoding.Encode("UTF-8", sesString(email["subject"]))
	size := int64(attachmentBytes) + int64(len(frame)+len(sesString(email["from"]))+len(subject))
	destination := sesObject(email["destination"])
	for _, key := range []string{"ToAddresses", "CcAddresses", "BccAddresses"} {
		size += int64(len(key) + len(": \r\n"))
		for i, address := range sesStrings(destination[key]) {
			if i > 0 {
				size += int64(len(", "))
			}
			size += int64(len(address))
		}
	}
	for _, value := range sesAnyList(email["headers"]) {
		header := sesObject(value)
		size += int64(len(sesString(header["Name"])) + len(": \r\n") + len(sesString(header["Value"])))
	}
	const partFrame = "--" + bodyBoundary + "\r\nContent-Transfer-Encoding: quoted-printable\r\nContent-Type: ; charset=UTF-8\r\n\r\n"
	parts := [...]struct{ key, mediaType string }{{"text", "text/plain"}, {"html", "text/html"}, {"delivery_status", "message/delivery-status"}}
	var bodies [len(parts)]string
	var raw int64
	n := 0
	for _, part := range parts {
		if data := email[part.key]; data != nil {
			if n > 0 {
				size += int64(len("\r\n"))
			}
			size += int64(len(partFrame) + len(part.mediaType))
			bodies[n] = sesString(data)
			raw += int64(len(bodies[n]))
			n++
		}
	}
	// Each byte costs at most an =XX escape and a soft line break (=CRLF).
	// Only encode when that upper bound cannot prove the message fits.
	if size+6*raw <= limit {
		return nil
	}
	if size > limit || encodedBodyBytes(bodies[:n]) > limit-size {
		return &sesAPIError{Code: "MessageRejected", Message: fmt.Sprintf("Email message exceeds the maximum size of %d MiB after MIME encoding", limit/(1<<20)), Status: http.StatusBadRequest}
	}
	return nil
}

func encodedBodyBytes(bodies []string) int64 {
	var size sesSizeWriter
	for _, body := range bodies {
		encoded := quotedprintable.NewWriter(&size)
		_, _ = encoded.Write([]byte(body))
		_ = encoded.Close()
	}
	return int64(size)
}

// Validate the transport blob and count the MIME payload in one pass.
// The returned decoded length belongs in the capture, not the MIME quota.
func (w *sesSizeWriter) attachmentBody(encoded, encoding string) (int64, error) {
	data := base64.NewDecoder(base64.StdEncoding, strings.NewReader(encoded))
	switch encoding {
	case "BASE64":
		decoded, err := io.Copy(io.Discard, data)
		// MIME base64 folds at 76 characters.
		length := int64(base64.StdEncoding.EncodedLen(int(decoded)))
		*w += sesSizeWriter(length + 2*((length+75)/76))
		return decoded, err
	case "QUOTED_PRINTABLE":
		writer := quotedprintable.NewWriter(w)
		decoded, err := io.Copy(writer, data)
		_ = writer.Close()
		return decoded, err
	default:
		return io.Copy(w, data)
	}
}

func sesAttachmentHeader(attachment map[string]any) textproto.MIMEHeader {
	encoding := sesString(attachment["ContentTransferEncoding"])
	if encoding == "" {
		encoding = "SEVEN_BIT"
	}
	mediaType := sesString(attachment["ContentType"])
	if mediaType == "" {
		mediaType = mime.TypeByExtension(filepath.Ext(sesString(attachment["FileName"])))
		if mediaType == "" {
			mediaType = "application/octet-stream"
		}
	}
	disposition := strings.ToLower(sesString(attachment["ContentDisposition"]))
	if disposition == "" {
		disposition = "attachment"
	}
	mimeEncoding := map[string]string{"SEVEN_BIT": "7bit", "BASE64": "base64", "QUOTED_PRINTABLE": "quoted-printable"}[encoding]
	header := textproto.MIMEHeader{
		"Content-Type":              {mediaType},
		"Content-Disposition":       {mime.FormatMediaType(disposition, map[string]string{"filename": sesString(attachment["FileName"])})},
		"Content-Transfer-Encoding": {mimeEncoding},
	}
	if id := sesString(attachment["ContentId"]); id != "" {
		header.Set("Content-ID", "<"+id+">")
	}
	if description := sesString(attachment["ContentDescription"]); description != "" {
		header.Set("Content-Description", description)
	}
	return header
}

func sesAnyList(value any) []any {
	list, _ := value.([]any)
	return list
}
