package gateway

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
)

// validateDevHealth owns the harness readiness reservation. Its path is on the
// listener, independent of the application's API mapping and native events.
func (cfg *Config) validateDevHealth(plan *routePlan) error {
	if cfg.DevHealthPath == "" {
		cfg.DevHealthPath = "/health"
	}
	listenerPath, valid := parseRequestPath(&url.URL{Path: cfg.DevHealthPath})
	if !valid || path.Clean(cfg.DevHealthPath) != cfg.DevHealthPath || listenerPath.raw != cfg.DevHealthPath {
		return fmt.Errorf("dev_health_path must be a canonical absolute literal path")
	}
	plan.health = listenerPath.parts
	routingPath, mapped := listenerPath.under(plan.base)
	if !mapped {
		return nil
	}
	for _, application := range plan.routes {
		route := application.config
		if (route.Method != http.MethodGet && route.Method != "ANY") || route.RouteKey == "$default" {
			continue
		}
		// Catch-all routes retain the intentional readiness exception, including
		// the historical /health default. Concrete route collisions fail startup.
		if !application.template.isGreedy() && application.template.matches(routingPath.parts) {
			return fmt.Errorf("dev_health_path %q conflicts with application route %q; select another readiness path", cfg.DevHealthPath, route.RouteKey)
		}
	}
	return nil
}

// Retained admission and dispatch use the same listener components.
func (gateway *Gateway) isDevHealthRequest(method string, listener requestPath) bool {
	return method == http.MethodGet && slices.Equal(listener.parts, gateway.health)
}

func serveDevHealth(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"status":"healthy","service":"eventbus-gateway"}`)
}
