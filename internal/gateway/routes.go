package gateway

import (
	"cmp"
	"fmt"
	"net/url"
	"path"
	"strings"
)

type segment struct {
	literal, name string
	greedy        bool
}
type pathTemplate struct {
	original string
	segments []segment
}

func parseTemplate(raw string) (pathTemplate, error) {
	result := pathTemplate{original: raw}
	if raw == "" || !strings.HasPrefix(raw, "/") || strings.ContainsAny(raw, "\\%?#") || !canonicalSegments(raw) {
		return result, fmt.Errorf("route path must be an absolute template with canonical segments")
	}
	if raw == "/" {
		return result, nil
	}
	names := make(map[string]bool)
	parts := splitRequestPath(raw)
	result.segments = make([]segment, 0, len(parts))
	for i, part := range parts {
		item := segment{literal: part}
		if strings.HasPrefix(part, "{") && strings.HasSuffix(part, "}") {
			item.name = part[1 : len(part)-1]
			item.literal = ""
			if strings.HasSuffix(item.name, "+") {
				item.greedy = true
				item.name = strings.TrimSuffix(item.name, "+")
			}
			if !identifier.MatchString(item.name) || names[item.name] || (item.greedy && i != len(parts)-1) {
				return result, fmt.Errorf("invalid route path parameter")
			}
			names[item.name] = true
		} else if strings.ContainsAny(part, "{}") {
			return result, fmt.Errorf("path parameters must occupy complete segments")
		}
		result.segments = append(result.segments, item)
	}
	return result, nil
}
func (template pathTemplate) hasParameter(name string) bool {
	for _, item := range template.segments {
		if item.name == name {
			return true
		}
	}
	return false
}

func splitRequestPath(path string) []string {
	if path == "" || path == "/" {
		return []string{}
	}
	return strings.Split(strings.TrimPrefix(path, "/"), "/")
}

func (template pathTemplate) matches(parts []string) bool {
	if len(parts) < len(template.segments) || !template.isGreedy() && len(parts) != len(template.segments) {
		return false
	}
	for index, item := range template.segments {
		if item.name == "" {
			if item.literal != parts[index] {
				return false
			}
		} else if parts[index] == "" {
			return false
		}
	}
	return true
}

// Only the selected route projects captures. Raw and decoded values use the
// same template positions, including the trailing slash on a greedy suffix.
func (template pathTemplate) captures(parts []string) map[string]string {
	parameters := make(map[string]string)
	for index, item := range template.segments {
		if item.greedy {
			parameters[item.name] = strings.Join(parts[index:], "/")
		} else if item.name != "" {
			parameters[item.name] = parts[index]
		}
	}
	return parameters
}

func (template pathTemplate) isGreedy() bool {
	return len(template.segments) > 0 && template.segments[len(template.segments)-1].greedy
}

func (plan *routePlan) matchRoute(method string, parts []string) *compiledRoute {
	for i := range plan.routes {
		route := &plan.routes[i]
		if route.config.Method != "ANY" && route.config.Method != method {
			continue
		}
		if route.config.RouteKey == "$default" || route.template.matches(parts) {
			return route
		}
	}
	return nil
}

// Method precedence must break every equal-specificity tie, even between
// unrelated paths. Tying only identical spellings makes the order intransitive.
func compareRoutes(left, right compiledRoute) int {
	if (left.config.RouteKey == "$default") != (right.config.RouteKey == "$default") {
		if left.config.RouteKey == "$default" {
			return 1
		}
		return -1
	}
	if order := compareSpecificity(left.template, right.template); order != 0 {
		return order
	}
	if (left.config.Method == "ANY") == (right.config.Method == "ANY") {
		return 0
	}
	if left.config.Method == "ANY" {
		return 1
	}
	return -1
}

func (item segment) rank() int {
	if item.greedy {
		return 2
	}
	if item.name != "" {
		return 1
	}
	return 0
}

func compareSpecificity(left, right pathTemplate) int {
	// Full matches precede every greedy match. Within a class, compare
	// literal, named and greedy segments from left to right.
	if left.isGreedy() != right.isGreedy() {
		if left.isGreedy() {
			return 1
		}
		return -1
	}
	for i := 0; i < min(len(left.segments), len(right.segments)); i++ {
		if order := cmp.Compare(left.segments[i].rank(), right.segments[i].rank()); order != 0 {
			return order
		}
	}
	return cmp.Compare(len(right.segments), len(left.segments))
}

// A single trailing slash is a literal empty terminal segment. Interior empty
// segments, dot segments and a second root slash remain ambiguous and invalid.
func canonicalSegments(raw string) bool {
	cleaned := path.Clean(raw)
	return raw == cleaned || (cleaned != "/" && raw == cleaned+"/")
}

// net/url discards the entire RawPath if even one character needs escaping.
// For a validated path containing both literal Unicode (or template braces)
// and escapes, escape only the literals. Retain all original %XX sequences.
func escapedPath(u *url.URL) string {
	escaped := u.EscapedPath()
	if u.RawPath == "" || u.RawPath == escaped || !strings.Contains(u.RawPath, "%") {
		return escaped
	}
	literals := strings.Split(u.RawPath, "%")
	for i, literal := range literals {
		literals[i] = (&url.URL{Path: literal}).EscapedPath()
	}
	return strings.Join(literals, "%")
}

// Only a literal slash on the wire can establish a component boundary.
// parts and escaped always index the same components.
type requestPath struct {
	raw            string
	parts, escaped []string
}

func parseRequestPath(u *url.URL) (requestPath, bool) {
	if u == nil || !strings.HasPrefix(u.Path, "/") {
		return requestPath{}, false
	}
	raw := u.RawPath
	if raw == "" {
		raw = u.EscapedPath()
	}
	if !strings.HasPrefix(raw, "/") || strings.ContainsAny(raw, "\\?#") || !canonicalSegments(raw) {
		return requestPath{}, false
	}
	for _, value := range []byte(raw) {
		if value <= 0x20 || value == 0x7f {
			return requestPath{}, false
		}
	}
	if u.RawPath != "" {
		decoded, err := url.PathUnescape(raw)
		if err != nil || decoded != u.Path {
			return requestPath{}, false
		}
		raw = escapedPath(u)
	}
	escaped := splitRequestPath(raw)
	parts := escaped
	if strings.Contains(raw, "%") {
		parts = make([]string, len(escaped))
		for index, part := range escaped {
			decoded, err := url.PathUnescape(part)
			if err != nil || decoded == "." || decoded == ".." {
				return requestPath{}, false
			}
			for _, value := range []byte(decoded) {
				if value < 0x20 || value == 0x7f {
					return requestPath{}, false
				}
			}
			parts[index] = decoded
		}
	}
	return requestPath{raw: raw, parts: parts, escaped: escaped}, true
}

func canonicalRequestPath(u *url.URL) bool {
	_, valid := parseRequestPath(u)
	return valid
}

// Strip only whole components. Use the wire length of each matched component
// so an escaped spelling of a base name does not shift the remaining path.
func (p requestPath) under(base []string) (requestPath, bool) {
	if len(base) == 0 {
		return p, true
	}
	if len(p.parts) < len(base) {
		return requestPath{}, false
	}
	offset := 0
	for i, part := range base {
		if p.parts[i] != part {
			return requestPath{}, false
		}
		offset += 1 + len(p.escaped[i])
	}
	p.parts, p.escaped = p.parts[len(base):], p.escaped[len(base):]
	p.raw = p.raw[offset:]
	if p.raw == "" || p.raw == "/" {
		p.raw, p.parts, p.escaped = "/", p.parts[:0], p.escaped[:0]
	}
	return p, true
}

func (p requestPath) decoded() string {
	if p.raw == "" {
		return ""
	}
	return "/" + strings.Join(p.parts, "/")
}

// Policy resources must not alias a component containing '/' with an actual
// child route, or interpret caller data as IAM wildcard syntax. Ordinary
// decoded spaces and Unicode retain the existing native event contract.
var routeIdentityEscapes = strings.NewReplacer("%", "%25", "/", "%2F", "\\", "%5C", "*", "%2A", "?", "%3F")

func routePathIdentity(parts []string) string {
	encoded := make([]string, len(parts))
	for index, part := range parts {
		encoded[index] = routeIdentityEscapes.Replace(part)
	}
	return "/" + strings.Join(encoded, "/")
}
