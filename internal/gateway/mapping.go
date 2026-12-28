package gateway

import (
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

type mappingInput struct {
	request           *http.Request
	parameters        map[string]string
	escapedParameters map[string]string

	authorizer authorizerResponse
	config     Config
	requestID  string
}

type mappingSourceKind uint8

const (
	mappingLiteral mappingSourceKind = iota
	mappingPath
	mappingHeader
	mappingQuery
	mappingAuthorizer
	mappingStage
	mappingRequestID
)

type mappingSource struct {
	kind mappingSourceKind
	name string
}

type requestMapping struct {
	kind, name string
	source     mappingSource
}

type pathBinding struct {
	name   string
	source mappingSource
}

// Static recipe state belongs to the compiled route. mapRequest never mutates
// these URL/query/slice values; each request owns its output URL and headers.
type compiledIntegration struct {
	target           url.URL
	rawPath          string
	query            url.Values
	bindings         []pathBinding
	parameters       []requestMapping
	removeHeaders    []string
	needsSourceQuery bool
	rewritesQuery    bool
}

func mappingDestination(expression string) (kind, name string, ok bool) {
	for _, kind = range []string{"path", "header", "querystring"} {
		prefix := "integration.request." + kind + "."
		if strings.HasPrefix(expression, prefix) {
			name = strings.TrimPrefix(expression, prefix)
			return kind, name, name != "" && !strings.ContainsAny(name, ".{}\r\n")
		}
	}
	return "", "", false
}
func compileMappingSource(source string) (mappingSource, error) {
	if source == "context.requestId" {
		return mappingSource{kind: mappingRequestID}, nil
	}
	if len(source) >= 2 && source[0] == '\'' && source[len(source)-1] == '\'' && !strings.Contains(source[1:len(source)-1], "'") {
		return mappingSource{kind: mappingLiteral, name: source[1 : len(source)-1]}, nil
	}
	for _, prefix := range []struct {
		text string
		kind mappingSourceKind
	}{
		{"method.request.path.", mappingPath},
		{"method.request.header.", mappingHeader},
		{"method.request.querystring.", mappingQuery},
		{"context.authorizer.", mappingAuthorizer},
		{"stageVariables.", mappingStage},
	} {
		if name, ok := strings.CutPrefix(source, prefix.text); ok && identifier.MatchString(name) {
			return mappingSource{kind: prefix.kind, name: name}, nil
		}
	}
	return mappingSource{}, fmt.Errorf("unsupported integration mapping source")
}

func (source mappingSource) resolve(input mappingInput, query url.Values) (string, bool) {
	switch source.kind {
	case mappingLiteral:
		return source.name, true
	case mappingPath:
		value, ok := input.parameters[source.name]
		return value, ok
	case mappingHeader:
		values := input.request.Header.Values(source.name)
		return strings.Join(values, ","), len(values) > 0
	case mappingQuery:
		values, ok := query[source.name]
		return strings.Join(values, ","), ok
	case mappingAuthorizer:
		if source.name == "principalId" {
			return input.authorizer.PrincipalID, input.authorizer.PrincipalID != ""
		}
		value, ok := input.authorizer.Context[source.name]
		return value, ok
	case mappingStage:
		value, ok := input.config.StageVariables[source.name]
		return value, ok
	case mappingRequestID:
		return input.requestID, true
	}
	return "", false
}

var escapeTemplateBraces = strings.NewReplacer("{", "%7B", "}", "%7D")
var unescapeTemplateBraces = strings.NewReplacer("%7B", "{", "%7b", "{", "%7D", "}", "%7d", "}")

func (plan *compiledIntegration) bindPath(template pathTemplate, sources map[string]mappingSource) error {
	path := unescapeTemplateBraces.Replace(escapedPath(&plan.target))
	var raw strings.Builder
	for {
		before, rest, found := strings.Cut(path, "{")
		if strings.Contains(before, "}") {
			return fmt.Errorf("invalid integration path placeholder")
		}
		raw.WriteString(before)
		if !found {
			break
		}
		token, after, closed := strings.Cut(rest, "}")
		name, err := url.PathUnescape(token)
		if !closed || err != nil || !identifier.MatchString(name) {
			return fmt.Errorf("invalid integration path placeholder")
		}
		source, explicit := sources[name]
		if !explicit {
			if !template.hasParameter(name) {
				return fmt.Errorf("unbound integration path parameter %q", name)
			}
			source = mappingSource{kind: mappingPath, name: name}
		}
		plan.bindings = append(plan.bindings, pathBinding{name: name, source: source})
		raw.WriteString("{" + name + "}")
		path = after
	}
	plan.rawPath = raw.String()
	for name := range sources {
		if !strings.Contains(plan.rawPath, "{"+name+"}") {
			return fmt.Errorf("integration path mapping %q has no destination", name)
		}
	}
	// Treat each placeholder as nonempty data for the static check. The
	// expanded path is checked again because a source can add separators.
	return setIntegrationPath(&plan.target, escapeTemplateBraces.Replace(plan.rawPath))
}

func compileIntegration(config IntegrationConfig, template pathTemplate) (*compiledIntegration, error) {
	target, err := validHTTPURL(config.URI)
	if err != nil {
		return nil, fmt.Errorf("invalid integration URI")
	}
	if strings.ContainsAny(target.Host, "{}") || strings.ContainsAny(target.RawQuery, "{}") {
		return nil, fmt.Errorf("URI placeholders are allowed only in the path")
	}
	plan := &compiledIntegration{target: *target, query: target.Query(), rewritesQuery: target.RawQuery != "", removeHeaders: slices.Clone(config.RemoveHeaders)}
	paths := make(map[string]mappingSource)
	for _, destination := range slices.Sorted(maps.Keys(config.RequestParameters)) {
		kind, name, ok := mappingDestination(destination)
		if !ok {
			return nil, fmt.Errorf("unsupported integration mapping destination")
		}
		if kind == "header" && (strings.EqualFold(name, "Host") || !validHeaderName(name)) {
			return nil, fmt.Errorf("invalid mapped header")
		}
		source, err := compileMappingSource(config.RequestParameters[destination])
		if err != nil {
			return nil, err
		}
		if source.kind == mappingPath && !template.hasParameter(source.name) {
			return nil, fmt.Errorf("unknown source path parameter %q", source.name)
		}
		plan.needsSourceQuery = plan.needsSourceQuery || source.kind == mappingQuery
		plan.rewritesQuery = plan.rewritesQuery || kind == "querystring"
		if kind == "path" {
			paths[name] = source
			continue
		}
		plan.parameters = append(plan.parameters, requestMapping{kind: kind, name: name, source: source})
	}
	if err := plan.bindPath(template, paths); err != nil {
		return nil, err
	}
	return plan, nil
}

func (plan *compiledIntegration) mapRequest(input mappingInput) (*url.URL, http.Header, error) {
	target := plan.target
	header := input.request.Header.Clone()
	sanitizeProxyHeaders(header)
	header.Set("X-Request-Id", input.requestID)
	if value := input.request.Header.Get("X-Correlation-Id"); value != "" {
		header.Set("X-Correlation-Id", value)
	}
	for _, name := range plan.removeHeaders {
		header.Del(name)
	}
	var sourceQuery, query url.Values
	if plan.needsSourceQuery || plan.rewritesQuery {
		sourceQuery = input.request.URL.Query()
	}
	if plan.rewritesQuery {
		query = sourceQuery
		if plan.needsSourceQuery {
			// Set and Copy replace whole slices, leaving source values untouched.
			query = maps.Clone(sourceQuery)
		}
		maps.Copy(query, plan.query)
	}
	for _, mapping := range plan.parameters {
		value, ok := mapping.source.resolve(input, sourceQuery)
		if !ok {
			return nil, nil, fmt.Errorf("integration mapping source is absent")
		}
		switch mapping.kind {
		case "header":
			if strings.ContainsAny(value, "\r\n\x00") {
				return nil, nil, fmt.Errorf("integration header mapping contains invalid characters")
			}
			header.Set(mapping.name, value)
		case "querystring":
			query.Set(mapping.name, value)
		}
	}
	if len(plan.bindings) > 0 {
		if err := plan.mapPath(&target, input, sourceQuery); err != nil {
			return nil, nil, err
		}
	}
	if plan.rewritesQuery {
		target.RawQuery = query.Encode()
	} else {
		target.RawQuery = input.request.URL.RawQuery
	}
	return &target, header, nil
}

// Requests and responses share the connection-specific fields. The caller
// separately handles fields owned by the direction of the exchange.
func removeHopHeaders(headers http.Header) {
	for _, value := range headers.Values("Connection") {
		for _, name := range strings.Split(value, ",") {
			headers.Del(strings.TrimSpace(name))
		}
	}
	for _, name := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		headers.Del(name)
	}
}

// Connection can nominate arbitrary headers. Sanitize caller headers before
// applying fixture-owned mappings so a caller cannot add forwarding authority
// or remove an authorizer-minted header by naming it in Connection.
func sanitizeProxyHeaders(header http.Header) {
	removeHopHeaders(header)
	for _, name := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
		header.Del(name)
	}
}

// Only complete recipe placeholders use literal braces during expansion.
// Captures retain their escaped spelling and cannot introduce a placeholder.
// A recipe-owned value can refer to a later binding, including a repeated one.
func (plan *compiledIntegration) mapPath(target *url.URL, input mappingInput, query url.Values) error {
	path := plan.rawPath
	for i, binding := range plan.bindings {
		value, ok := binding.source.resolve(input, query)
		if !ok || value == "" {
			return fmt.Errorf("integration path mapping is absent or invalid")
		}
		raw, captured := input.escapedParameters[binding.source.name]
		if binding.source.kind == mappingPath && captured {
			raw = escapeTemplateBraces.Replace(raw)
		} else {
			if strings.ContainsAny(value, "\\\x00\r\n") {
				return fmt.Errorf("integration path mapping is absent or invalid")
			}
			raw = (&url.URL{Path: value}).EscapedPath()
			if strings.Contains(value, "{") {
				for _, next := range plan.bindings[i+1:] {
					raw = strings.ReplaceAll(raw, "%7B"+next.name+"%7D", "{"+next.name+"}")
				}
			}
		}
		path = strings.ReplaceAll(path, "{"+binding.name+"}", raw)
	}
	return setIntegrationPath(target, path)
}

func setIntegrationPath(target *url.URL, raw string) error {
	if raw == "" {
		raw = "/"
	}
	decoded, err := url.PathUnescape(raw)
	if err != nil {
		return fmt.Errorf("integration mapping produced an invalid path")
	}
	target.Path, target.RawPath = decoded, ""
	if target.EscapedPath() != raw {
		target.RawPath = raw
	}
	if !canonicalRequestPath(target) {
		return fmt.Errorf("integration mapping produced an ambiguous path")
	}
	return nil
}
