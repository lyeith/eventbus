package gateway

import (
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLambdaProxyExplicitFields(t *testing.T) {
	for _, tc := range []struct{ version, payload string }{
		{"1.0", `{"StatusCode":201}`},
		{"2.0", `{"statusCode":200,"StatusCode":201}`},
		{"2.0", `{"statusCode":200,"Headers":{"X-Test":null}}`},
		{"1.0", `{"statusCode":200,"Multivalueheaders":{"X-Test":[null]}}`},
		{"2.0", `{"statusCode":200,"Cookies":[null]}`},
		{"1.0", `{"statusCode":200,"multiValueHeaders":{"X-Test":null}}`},
		{"1.0", `{"statusCode":200,"Body":"x"}`},
		{"2.0", `{"statusCode":200,"body":"eA==","IsBase64Encoded":true}`},
	} {
		if _, err := parseProxyResponse([]byte(tc.payload), tc.version); err == nil {
			t.Errorf("format %s accepted malformed envelope %s", tc.version, tc.payload)
		}
	}
	for _, version := range []string{"1.0", "2.0"} {
		response, err := parseProxyResponse([]byte(`{"statusCode":202,"headers":null,"multiValueHeaders":null,"body":null,"cookies":null,"isBase64Encoded":null,"extension":true}`), version)
		if err != nil || response.status != 202 || len(response.body) != 0 || len(response.headers) != 0 {
			t.Errorf("format %s optional fields: %+v, %v", version, response, err)
		}
	}
	// Application data in format 2.0 is not an envelope without statusCode.
	const inferred = `{"StatusCode":201,"headers":{"title":null},"body":[1,2]}`
	response, err := parseProxyResponse([]byte(inferred), "2.0")
	if err != nil || response.status != 200 || string(response.body) != inferred {
		t.Errorf("inferred value changed: %+v, %v", response, err)
	}
}

func TestLambdaProxyMalformedHeadersFailBeforeHTTPCommit(t *testing.T) {
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"statusCode":202,"headers":{"X-App":"ignored"},"multiValueHeaders":{"X-Multi":null},"body":"accepted"}`)
	}))
	defer endpoint.Close()
	cfg := httpAPIConfig(endpoint.URL, "public", "1.0")
	gateway := newTestGateway(t, cfg, Options{})
	response := httptest.NewRecorder()
	gateway.ServeHTTP(response, httptest.NewRequest("POST", "/items/1", nil))
	if response.Code != http.StatusBadGateway || response.Header().Get("X-App") != "" || strings.Contains(response.Body.String(), "accepted") {
		t.Fatalf("malformed integration result: %d %v %s", response.Code, response.Header(), response.Body.String())
	}
}

func TestLambdaProxyTransportHeaders(t *testing.T) {
	response, err := parseProxyResponse([]byte(`{"statusCode":200,"headers":{"Connection":"X-Nominated","X-Nominated":"drop","Proxy-Connection":"keep-alive","Content-Length":"7","X-App":"keep"}}`), "2.0")
	if err != nil || len(response.headers) != 1 || response.headers.Get("X-App") != "keep" {
		t.Fatalf("projected headers %v, %v", response.headers, err)
	}
}

func BenchmarkLambdaProxyProjection(b *testing.B) {
	body := strings.Repeat("x", 64<<10)
	for _, tc := range []struct{ name, version, payload string }{
		{"headers", "1.0", `{"statusCode":200,"headers":{"X-Result":"ok"},"multiValueHeaders":{"X-Multi":["one","two"]},"body":"ok"}`},
		{"binary64KiB", "2.0", `{"statusCode":200,"isBase64Encoded":true,"body":"` + base64.StdEncoding.EncodeToString([]byte(body)) + `"}`},
		{"inferred64KiB", "2.0", `{"value":"` + body + `"}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			data := []byte(tc.payload)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := parseProxyResponse(data, tc.version); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
