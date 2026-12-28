package gateway

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRoutePrecedenceIndependentOfUnrelatedDeclarations(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.URL.Path)
	}))
	defer backend.Close()
	route := func(method, path, result string) RouteConfig {
		return RouteConfig{Method: method, Path: path, Integration: IntegrationConfig{Type: "HTTP_PROXY", URI: backend.URL + result}}
	}
	fallback := route("ANY", "/{proxy+}", "/default")
	fallback.RouteKey = "$default"
	for _, tc := range []struct{ any, other, exact, request string }{
		{"/books", "/other", "/books", "/books"},
		{"/books/{id}", "/other/{id}", "/books/{id}", "/books/7"},
		{"/books/{id}", "/other/{id}", "/books/{code}", "/books/7"},
		{"/books/{rest+}", "/other/{rest+}", "/books/{rest+}", "/books/7/8"},
	} {
		peers := []RouteConfig{route("ANY", tc.any, "/any"), route("GET", tc.other, "/other"), route("GET", tc.exact, "/exact")}
		for _, order := range [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
			cfg := Config{Routes: []RouteConfig{fallback, peers[order[0]], peers[order[1]], peers[order[2]], route("ANY", "/books/new", "/literal")}}
			gateway := newTestGateway(t, cfg, Options{})
			for _, check := range []struct{ method, path, want string }{
				{"GET", tc.request, "/exact"}, {"POST", tc.request, "/any"},
				{"GET", "/books/new", "/literal"}, {"GET", "/unknown", "/default"},
			} {
				w := httptest.NewRecorder()
				gateway.ServeHTTP(w, httptest.NewRequest(check.method, check.path, nil))
				require.Equal(t, http.StatusOK, w.Code)
				require.Equal(t, check.want, w.Body.String(), "%s %s with %s in order %v", check.method, check.path, tc.exact, order)
			}
		}
	}
}

func TestRouteCompilationRejectsUnboundIntegrationPaths(t *testing.T) {
	for _, tc := range []struct{ name, path, key, target, source string }{
		{"no binding", "/items/{id}", "", "{other}", ""},
		{"partially bound", "/items/{id}", "", "{id}/{other}", ""},
		{"default has no implicit capture", "/{proxy+}", "$default", "{proxy}", ""},
		{"default has no mapping source", "/{proxy+}", "$default", "{other}", "method.request.path.proxy"},
		{"path mapping has no destination", "/items/{id}", "", "{id}", "method.request.header.X-Key"},
		{"noncanonical static path", "/items/{id}", "", "items/../other", ""},
		{"dot before placeholder", "/items/{id}", "", "items/../{id}", ""},
		{"escaped dot before placeholder", "/items/{id}", "", "items/%2e/{id}", ""},
		{"empty segment beside placeholder", "/items/{id}", "", "items//{id}", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			integration := IntegrationConfig{Type: "HTTP_PROXY", URI: "http://backend/" + tc.target}
			if tc.source != "" {
				integration.RequestParameters = map[string]string{"integration.request.path.other": tc.source}
			}
			cfg := Config{Routes: []RouteConfig{{Method: "ANY", Path: tc.path, RouteKey: tc.key, Integration: integration}}}
			require.Error(t, cfg.Validate())
			gateway, err := New(cfg, Options{})
			if gateway != nil {
				t.Cleanup(func() { require.NoError(t, gateway.Close()) })
			}
			require.Error(t, err)
		})
	}
}

func TestRoutePlanKeepsLiteralBracesSeparateFromCaptures(t *testing.T) {
	plan := compileTestIntegration(t, "/items/{id}", IntegrationConfig{
		URI: "http://backend/{id}/{label}/{suffix}",
		RequestParameters: map[string]string{
			"integration.request.path.label":  "'{literal}-{suffix}'",
			"integration.request.path.suffix": "'done'",
		},
	})
	target, _, err := plan.mapRequest(mappingInput{
		request:           httptest.NewRequest("GET", "/items/a%2fb", nil),
		parameters:        map[string]string{"id": "a/b"},
		escapedParameters: map[string]string{"id": "a%2fb"},
	})
	require.NoError(t, err)
	require.Equal(t, "/a%2fb/%7Bliteral%7D-done/done", target.EscapedPath())
}

func TestRoutePlanPreservesEscapesAroundPathBindings(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.URL.EscapedPath())
	}))
	defer backend.Close()
	for _, path := range []string{"/one%2ftwo/%7B%69d%7D", "/one%2ftwo/{id}", "/one%2ftwo/%7bid%7d"} {
		cfg := Config{Routes: []RouteConfig{{Path: "/items/{id}", Integration: IntegrationConfig{Type: "HTTP_PROXY", URI: backend.URL + path}}}}
		gateway := newTestGateway(t, cfg, Options{})
		w := httptest.NewRecorder()
		gateway.ServeHTTP(w, httptest.NewRequest("GET", "/items/a%2Fb", nil))
		require.Equal(t, http.StatusOK, w.Code)
		if w.Body.String() != "/one%2ftwo/a%2Fb" {
			t.Errorf("template %s produced %q", path, w.Body.String())
		}
	}
}

func TestRoutePlanValidatesStaticSegmentsAndMappedValues(t *testing.T) {
	plan := compileTestIntegration(t, "/items/{id}", IntegrationConfig{
		URI:               "http://backend/prefix/.{id}",
		RequestParameters: map[string]string{"integration.request.path.id": "method.request.header.X-Name"},
	})
	input := mappingInput{request: httptest.NewRequest("GET", "/items/7", nil)}
	input.request.Header.Set("X-Name", "name")
	target, _, err := plan.mapRequest(input)
	require.NoError(t, err)
	require.Equal(t, "/prefix/.name", target.Path)
	input.request.Header.Set("X-Name", ".")
	_, _, err = plan.mapRequest(input)
	require.Error(t, err, "substitution must not create a dot segment")
}

func TestFrontendProxyKeepsOriginalComponentBoundaries(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.URL.EscapedPath())
	}))
	defer backend.Close()
	cfg := Config{Routes: []RouteConfig{{Path: "/api", Integration: IntegrationConfig{Type: "HTTP_PROXY", URI: backend.URL}}}}
	gateway := newTestGateway(t, cfg, Options{FrontendProxy: backend.URL + "/前%2F端"})
	request := httptest.NewRequest("GET", "/assets/雪%2f7", nil)
	before := *request.URL
	w := httptest.NewRecorder()
	gateway.ServeHTTP(w, request)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, before, *request.URL)
	require.Equal(t, "/%E5%89%8D%2F%E7%AB%AF/assets/%E9%9B%AA%2f7", w.Body.String())
}
