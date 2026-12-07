// Native app-client OAuth 2.0 settings for managed login. They are persisted
// resource configuration, read by the authorize, token and logout endpoints.
package cognito

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"
)

// ClientOAuthConfig holds the CreateUserPoolClient OAuth members. A nil
// configuration (clients stored before managed login existed, or fixtures
// without one) behaves as AllowedOAuthFlowsUserPoolClient=false.
type ClientOAuthConfig struct {
	AllowedOAuthFlowsUserPoolClient bool     `json:"AllowedOAuthFlowsUserPoolClient"`
	AllowedOAuthFlows               []string `json:"AllowedOAuthFlows,omitempty"`
	AllowedOAuthScopes              []string `json:"AllowedOAuthScopes,omitempty"`
	CallbackURLs                    []string `json:"CallbackURLs,omitempty"`
	LogoutURLs                      []string `json:"LogoutURLs,omitempty"`
	DefaultRedirectURI              string   `json:"DefaultRedirectURI,omitempty"`
	SupportedIdentityProviders      []string `json:"SupportedIdentityProviders,omitempty"`
}

type clientOAuthRequest struct {
	AllowedOAuthFlowsUserPoolClient *bool    `json:"AllowedOAuthFlowsUserPoolClient"`
	AllowedOAuthFlows               []string `json:"AllowedOAuthFlows"`
	AllowedOAuthScopes              []string `json:"AllowedOAuthScopes"`
	CallbackURLs                    []string `json:"CallbackURLs"`
	LogoutURLs                      []string `json:"LogoutURLs"`
	DefaultRedirectURI              string   `json:"DefaultRedirectURI"`
	SupportedIdentityProviders      []string `json:"SupportedIdentityProviders"`
}

// oauthConfigError carries the AWS exception type for a rejected setting.
type oauthConfigError struct{ code, message string }

func (e *oauthConfigError) Error() string { return e.message }

const (
	oauthFlowCode         = "code"
	identityProviderLocal = "COGNITO"
)

// reservedOAuthScopes are the system scopes. Custom resource-server scopes
// need resource servers, which this emulator does not implement.
var reservedOAuthScopes = map[string]bool{
	"openid": true, "email": true, "phone": true, "profile": true, defaultAPIScope: true,
}

// normalizeClientOAuth validates the OAuth members of a client request. Only
// the authorization code grant and local Cognito users are supported; the
// implicit and client-credentials grants and federated providers are
// explicit capability gaps rather than silently stored settings.
func normalizeClientOAuth(req clientOAuthRequest) (*ClientOAuthConfig, error) {
	config := &ClientOAuthConfig{
		AllowedOAuthFlows: req.AllowedOAuthFlows, AllowedOAuthScopes: req.AllowedOAuthScopes,
		CallbackURLs: req.CallbackURLs, LogoutURLs: req.LogoutURLs,
		DefaultRedirectURI: req.DefaultRedirectURI, SupportedIdentityProviders: req.SupportedIdentityProviders,
	}
	if req.AllowedOAuthFlowsUserPoolClient != nil {
		config.AllowedOAuthFlowsUserPoolClient = *req.AllowedOAuthFlowsUserPoolClient
	}
	if len(config.AllowedOAuthFlows) > 3 {
		return nil, &oauthConfigError{"InvalidOAuthFlowException", "AllowedOAuthFlows accepts at most 3 values"}
	}
	for _, flow := range config.AllowedOAuthFlows {
		switch flow {
		case oauthFlowCode:
		case "implicit", "client_credentials":
			return nil, &CapabilityError{Field: "AllowedOAuthFlows " + flow}
		default:
			return nil, &oauthConfigError{"InvalidOAuthFlowException", fmt.Sprintf("invalid AllowedOAuthFlows value %q", flow)}
		}
	}
	if len(config.AllowedOAuthScopes) > 50 {
		return nil, &oauthConfigError{"InvalidParameterException", "AllowedOAuthScopes accepts at most 50 values"}
	}
	for _, scope := range config.AllowedOAuthScopes {
		if !reservedOAuthScopes[scope] {
			return nil, &oauthConfigError{"ScopeDoesNotExistException", fmt.Sprintf("Invalid scope requested: %s", scope)}
		}
	}
	for _, provider := range config.SupportedIdentityProviders {
		if provider != identityProviderLocal {
			return nil, &CapabilityError{Field: "SupportedIdentityProviders " + provider}
		}
	}
	for field, urls := range map[string][]string{"CallbackURLs": config.CallbackURLs, "LogoutURLs": config.LogoutURLs} {
		if len(urls) > 100 {
			return nil, &oauthConfigError{"InvalidParameterException", field + " accepts at most 100 values"}
		}
		for _, raw := range urls {
			if err := validateClientURL(raw); err != nil {
				return nil, &oauthConfigError{"InvalidParameterException", fmt.Sprintf("%s value %q: %v", field, raw, err)}
			}
		}
	}
	if config.DefaultRedirectURI != "" && !containsString(config.CallbackURLs, config.DefaultRedirectURI) {
		return nil, &oauthConfigError{"InvalidParameterException", "DefaultRedirectURI must be one of the CallbackURLs"}
	}
	if config.AllowedOAuthFlowsUserPoolClient {
		if len(config.AllowedOAuthFlows) == 0 || len(config.AllowedOAuthScopes) == 0 {
			return nil, &oauthConfigError{"InvalidOAuthFlowException", "AllowedOAuthFlows and AllowedOAuthScopes are required if user pool client is allowed to use OAuth flows."}
		}
		if len(config.CallbackURLs) == 0 {
			return nil, &oauthConfigError{"InvalidParameterException", "CallbackURLs are required for the code OAuth flow"}
		}
	}
	return config, nil
}

// validateClientURL applies the documented callback URL rules: absolute, no
// fragment, HTTPS except loopback HTTP, or an app scheme such as myapp://.
func writeOAuthConfigError(w http.ResponseWriter, err error) {
	var config *oauthConfigError
	if errors.As(err, &config) {
		cognitoJSONError(w, http.StatusBadRequest, config.code, config.message)
		return
	}
	cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", err.Error())
}

func validateClientURL(raw string) error {
	if raw == "" || utf8.RuneCountInString(raw) > 1024 {
		return fmt.Errorf("length must be 1 to 1024")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if !parsed.IsAbs() {
		return fmt.Errorf("must be an absolute URI")
	}
	if parsed.Fragment != "" || strings.Contains(raw, "#") {
		return fmt.Errorf("cannot include a fragment")
	}
	if strings.EqualFold(parsed.Scheme, "http") && !isLoopbackHost(parsed.Hostname()) {
		return fmt.Errorf("HTTP is accepted only for localhost, 127.0.0.1 and [::1]")
	}
	return nil
}

func isLoopbackHost(host string) bool {
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

// callbackMatches compares a runtime redirect_uri with a registered callback.
// Matches are exact, except that HTTP loopback callbacks accept any port.
func callbackMatches(registered, runtime string) bool {
	if registered == runtime {
		return true
	}
	want, err := url.Parse(registered)
	if err != nil || !strings.EqualFold(want.Scheme, "http") || !isLoopbackHost(want.Hostname()) {
		return false
	}
	got, err := url.Parse(runtime)
	if err != nil || got.Fragment != "" {
		return false
	}
	return strings.EqualFold(got.Scheme, want.Scheme) && got.Hostname() == want.Hostname() &&
		got.EscapedPath() == want.EscapedPath() && got.RawQuery == want.RawQuery && got.User.String() == want.User.String()
}

func containsString(values []string, value string) bool {
	for _, item := range values {
		if item == value {
			return true
		}
	}
	return false
}

// oauthEnabled reports whether the client may use the OAuth endpoints.
func (c *CognitoClient) oauthEnabled() bool {
	return c.OAuth != nil && c.OAuth.AllowedOAuthFlowsUserPoolClient
}

func (c *CognitoClient) allowsOAuthFlow(flow string) bool {
	return c.oauthEnabled() && containsString(c.OAuth.AllowedOAuthFlows, flow)
}

// response adds the persisted OAuth members to a client description.
func (config *ClientOAuthConfig) response(out map[string]any) {
	if config == nil {
		return
	}
	out["AllowedOAuthFlowsUserPoolClient"] = config.AllowedOAuthFlowsUserPoolClient
	for name, values := range map[string][]string{
		"AllowedOAuthFlows": config.AllowedOAuthFlows, "AllowedOAuthScopes": config.AllowedOAuthScopes,
		"CallbackURLs": config.CallbackURLs, "LogoutURLs": config.LogoutURLs,
		"SupportedIdentityProviders": config.SupportedIdentityProviders,
	} {
		if len(values) > 0 {
			out[name] = values
		}
	}
	if config.DefaultRedirectURI != "" {
		out["DefaultRedirectURI"] = config.DefaultRedirectURI
	}
}
