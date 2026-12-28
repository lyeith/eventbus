package gateway

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"
)

type proxyResponse struct {
	status  int
	headers http.Header
	body    []byte
}

func (gateway *Gateway) serveLambda(w http.ResponseWriter, request *http.Request, route RouteConfig, event requestEvent, authorization authorizerResponse) {
	body := event.verifiedBody
	var err error
	if event.iam == nil && request.Body != nil {
		body, err = io.ReadAll(io.LimitReader(request.Body, maxInvokePayload+1))
	}
	if err != nil {
		writeGatewayError(w, http.StatusBadRequest)
		return
	}
	if len(body) > maxInvokePayload {
		writeGatewayError(w, http.StatusRequestEntityTooLarge)
		return
	}
	text, encoded := requestBody(body, request.Header.Get("Content-Type"))
	event = integrationRequestEvent(event, route.Integration.RemoveHeaders)
	payload, err := json.Marshal(integrationEvent(event, route.Integration.PayloadFormatVersion, text, encoded, authorization, route.Authorizer != "" && !gateway.options.NoAuth))
	// The synchronous Lambda envelope has a smaller budget than the gateway's
	// HTTP body limit. Reject before Invoke rather than truncating the event.
	if err != nil {
		writeGatewayError(w, http.StatusInternalServerError)
		return
	}
	if len(payload) > maxInvokePayload {
		writeGatewayError(w, http.StatusRequestEntityTooLarge)
		return
	}
	invoked, failure := invokeLambda(request.Context(), gateway.invokeClient, route.Integration.InvokeURL, route.Integration.Timeout, payload)
	switch failure {
	case invokeTimedOut:
		writeLambdaError(w, http.StatusGatewayTimeout)
		return
	case invokeRejected:
		writeLambdaError(w, http.StatusInternalServerError)
		return
	case invokeResultTooLarge:
		writeLambdaError(w, http.StatusBadGateway)
		return
	}
	if invoked.functionError {
		writeLambdaError(w, http.StatusBadGateway)
		return
	}
	response, err := parseProxyResponse(invoked.payload, route.Integration.PayloadFormatVersion)
	if err != nil {
		writeLambdaError(w, http.StatusBadGateway)
		return
	}
	for name, values := range response.headers {
		// The gateway owns this ID; a function cannot replace it.
		if strings.EqualFold(name, "X-Request-Id") {
			continue
		}
		w.Header()[name] = values
	}
	w.WriteHeader(response.status)
	if request.Method != http.MethodHead && response.status != http.StatusNoContent && response.status != http.StatusNotModified {
		_, _ = w.Write(response.body)
	}
}

func requestBody(body []byte, contentType string) (string, bool) {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if contentType == "" {
		mediaType = ""
		err = nil
	}
	text := err == nil && (mediaType == "" || strings.HasPrefix(mediaType, "text/") || strings.HasSuffix(mediaType, "+json") || strings.HasSuffix(mediaType, "+xml") || mediaType == "application/json" || mediaType == "application/xml" || mediaType == "application/javascript" || mediaType == "application/x-www-form-urlencoded")
	if utf8.Valid(body) && text {
		return string(body), false
	}
	return base64.StdEncoding.EncodeToString(body), true
}

// Only an exact statusCode selects an explicit format 2.0 envelope. An
// inferred response may itself be an application object with a body or
// headers field, so interpret those fields only after selecting the format.
func parseProxyResponse(data []byte, version string) (proxyResponse, error) {
	trimmed := bytes.TrimSpace(data)
	var fields map[string]json.RawMessage
	if len(trimmed) != 0 && trimmed[0] == '{' {
		if err := json.Unmarshal(data, &fields); err != nil {
			return proxyResponse{}, err
		}
	}
	if _, explicit := fields["statusCode"]; !explicit {
		if version != "2.0" {
			return proxyResponse{}, fmt.Errorf("missing statusCode")
		}
		if len(trimmed) != 0 && trimmed[0] == '"' {
			var text string
			if err := json.Unmarshal(data, &text); err != nil {
				return proxyResponse{}, err
			}
			trimmed = []byte(text)
		} else if fields == nil && !json.Valid(data) {
			return proxyResponse{}, fmt.Errorf("invalid JSON response")
		}
		return proxyResponse{status: http.StatusOK, headers: http.Header{"Content-Type": {"application/json"}}, body: trimmed}, nil
	}

	// Bind each member once, by exact name. Decoding the object again as a
	// Go struct would also accept case variants of a validated field. Pointers
	// here distinguish null header/cookie values from legal empty strings.
	var status int
	var single map[string]*string
	var multi map[string][]*string
	var cookies []*string
	var body string
	var encoded bool
	members := map[string]any{
		"statusCode": &status, "headers": &single, "multiValueHeaders": &multi,
		"cookies": &cookies, "body": &body, "isBase64Encoded": &encoded,
	}
	for name, value := range fields {
		dst, known := members[name]
		if !known {
			for reserved := range members {
				if strings.EqualFold(name, reserved) {
					return proxyResponse{}, fmt.Errorf("invalid case for proxy field %s", reserved)
				}
			}
			continue
		}
		if err := json.Unmarshal(value, dst); err != nil {
			return proxyResponse{}, err
		}
	}
	if status < 200 || status > 599 {
		return proxyResponse{}, fmt.Errorf("invalid statusCode")
	}
	if version == "2.0" && multi != nil {
		return proxyResponse{}, fmt.Errorf("multiValueHeaders require format 1.0")
	}
	if version == "1.0" && cookies != nil {
		return proxyResponse{}, fmt.Errorf("cookies require format 2.0")
	}
	headers := make(http.Header)
	for name, values := range multi {
		if !validHeaderName(name) || values == nil {
			return proxyResponse{}, fmt.Errorf("invalid response header")
		}
		for _, value := range values {
			if !validHeaderValue(value) {
				return proxyResponse{}, fmt.Errorf("invalid response header")
			}
			headers.Add(name, *value)
		}
	}
	for name, value := range single {
		if !validHeaderName(name) || !validHeaderValue(value) {
			return proxyResponse{}, fmt.Errorf("invalid response header")
		}
		if !slices.Contains(headers.Values(name), *value) {
			headers.Add(name, *value)
		}
	}
	for _, cookie := range cookies {
		if !validHeaderValue(cookie) {
			return proxyResponse{}, fmt.Errorf("invalid response cookie")
		}
		headers.Add("Set-Cookie", *cookie)
	}
	removeHopHeaders(headers)
	headers.Del("Content-Length")
	result := proxyResponse{status: status, headers: headers}
	if encoded {
		decoded, err := base64.StdEncoding.Strict().DecodeString(body)
		if err != nil {
			return proxyResponse{}, fmt.Errorf("invalid base64 response")
		}
		result.body = decoded
	} else {
		result.body = []byte(body)
	}
	return result, nil
}

func validHeaderValue(value *string) bool {
	if value == nil {
		return false
	}
	for _, character := range *value {
		if character == 127 || character < 32 && character != '\t' {
			return false
		}
	}
	return true
}

func writeLambdaError(w http.ResponseWriter, status int) {
	// AWS distinguishes Invoke API failures, function/malformed response failures
	// and timeouts, while keeping function error details out of the HTTP response.
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"message": "Internal server error"})
}
