// Development harness YAML fixtures bootstrap deterministic pools, clients and users.
// This adapter uses the Cognito store; it is not an AWS provisioning operation.
// Seeding is idempotent; passwords become bcrypt hashes and SRP verifiers.
package cognito

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// CognitoSeedFile is the on-disk YAML schema. See examples/cognito_pools.yaml
// for a runnable example. Keep this file roughly in sync with consumers.yaml's
// approachable, comment-friendly style.
type CognitoSeedFile struct {
	Pools []CognitoSeedPool `yaml:"pools"`
}

// YAML normally writes a nil slice as [] and omitempty drops both.
// Preserve the difference between retaining and clearing a stored setting.
type seedList []string

func (list seedList) IsZero() bool { return list == nil }

type CognitoSeedPool struct {
	ID             string             `yaml:"id"`
	Region         string             `yaml:"region"`
	SignIn         *CognitoSeedSignIn `yaml:"sign_in"`
	PasswordPolicy *PasswordPolicy    `yaml:"password_policy"`
	// Native pool settings, validated as CreateUserPool validates them. An
	// omitted one keeps what is stored.
	AllowedFirstAuthFactors seedList            `yaml:"allowed_first_auth_factors,omitempty"`
	AutoVerifiedAttributes  seedList            `yaml:"auto_verified_attributes,omitempty"`
	Clients                 []CognitoSeedClient `yaml:"clients"`
	Users                   []CognitoSeedUser   `yaml:"users"`
}

// CognitoSeedSignIn makes fixture sign-in rules explicit; omitted case sensitivity
// defaults to true, matching pools created by the AWS API.
type CognitoSeedSignIn struct {
	EmailAsUsername bool  `yaml:"email_as_username"`
	EmailAlias      bool  `yaml:"email_alias"`
	CaseSensitive   *bool `yaml:"case_sensitive"`
}

type CognitoSeedClient struct {
	ID                   string              `yaml:"id"`
	Secret               string              `yaml:"secret"`
	AccessTokenValidity  *int                `yaml:"access_token_validity"`
	IdTokenValidity      *int                `yaml:"id_token_validity"`
	RefreshTokenValidity *int                `yaml:"refresh_token_validity"`
	TokenValidityUnits   *TokenValidityUnits `yaml:"token_validity_units"`
	OAuth                *CognitoSeedOAuth   `yaml:"oauth"`
	// Native client settings, validated as CreateUserPoolClient validates
	// them. An omitted one keeps what is stored.
	ExplicitAuthFlows          seedList `yaml:"explicit_auth_flows,omitempty"`
	AuthSessionValidity        *int     `yaml:"auth_session_validity"`
	PreventUserExistenceErrors string   `yaml:"prevent_user_existence_errors"`
}

// CognitoSeedOAuth supplies the native client OAuth settings for managed
// login. The same core validation applies as to CreateUserPoolClient. With
// the block present, allowed_oauth_flows_user_pool_client defaults to true
// and supported_identity_providers to [COGNITO]; omitting the block on
// reapplication keeps the stored settings.
type CognitoSeedOAuth struct {
	AllowedOAuthFlowsUserPoolClient *bool    `yaml:"allowed_oauth_flows_user_pool_client"`
	AllowedOAuthFlows               []string `yaml:"allowed_oauth_flows"`
	AllowedOAuthScopes              []string `yaml:"allowed_oauth_scopes"`
	CallbackURLs                    []string `yaml:"callback_urls"`
	LogoutURLs                      []string `yaml:"logout_urls"`
	DefaultRedirectURI              string   `yaml:"default_redirect_uri"`
	SupportedIdentityProviders      []string `yaml:"supported_identity_providers"`
}

func (seed *CognitoSeedOAuth) config() (*ClientOAuthConfig, error) {
	enabled := true
	if seed.AllowedOAuthFlowsUserPoolClient != nil {
		enabled = *seed.AllowedOAuthFlowsUserPoolClient
	}
	providers := seed.SupportedIdentityProviders
	if providers == nil {
		providers = []string{identityProviderLocal}
	}
	return normalizeClientOAuth(clientOAuthRequest{
		AllowedOAuthFlowsUserPoolClient: &enabled, AllowedOAuthFlows: seed.AllowedOAuthFlows,
		AllowedOAuthScopes: seed.AllowedOAuthScopes, CallbackURLs: seed.CallbackURLs, LogoutURLs: seed.LogoutURLs,
		DefaultRedirectURI: seed.DefaultRedirectURI, SupportedIdentityProviders: providers,
	})
}

// CognitoSeedUser can supply a deterministic base32 TOTP secret. With a
// secret, SOFTWARE_TOKEN_MFA validates real codes. Legacy fixtures without
// one accept six-digit fixture codes only under the explicit legacy-fixtures
// development profile; custom auth requires enrolled TOTP.
type CognitoSeedUser struct {
	Username   string            `yaml:"username"`
	Enabled    *bool             `yaml:"enabled"`
	Email      string            `yaml:"email"`
	Password   string            `yaml:"password"`
	MFAEnabled bool              `yaml:"mfa_enabled"`
	TOTPSecret string            `yaml:"totp_secret"`
	Attributes map[string]string `yaml:"attributes"`
}

// LoadCognitoSeed reads + parses the YAML seed file at path. It does NOT
// touch the database; call ApplyCognitoSeed for that.
func LoadCognitoSeed(path string) (*CognitoSeedFile, error) {
	if path == "" {
		return nil, errors.New("seed path required")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read cognito seed %q: %w", path, err)
	}
	var f CognitoSeedFile
	if err := yaml.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("parse cognito seed %q: %w", path, err)
	}
	for i, p := range f.Pools {
		if p.ID == "" {
			return nil, fmt.Errorf("pool %d: id is required", i)
		}
		if p.Region == "" {
			f.Pools[i].Region = "us-east-1"
		}
		for j, u := range p.Users {
			if u.Email == "" && u.Username == "" {
				return nil, fmt.Errorf("pool %q user %d: email is required when username is omitted", p.ID, j)
			}
			if u.Password == "" {
				return nil, fmt.Errorf("pool %q user %q: password is required", p.ID, u.Email)
			}
		}
	}
	return &f, nil
}

// ApplyCognitoSeed writes the loaded seed into the store. Safe to invoke on
// every process start. Existing identities and unchanged lifecycle state are
// preserved; changed fixture passwords replace both bcrypt and SRP credentials.
func ApplyCognitoSeed(ctx context.Context, store *CognitoStore, seed *CognitoSeedFile) error {
	if store == nil {
		return errors.New("nil cognito store")
	}
	if seed == nil {
		return nil
	}
	for _, pool := range seed.Pools {
		if err := store.UpsertPool(ctx, pool.ID, pool.Region); err != nil {
			return fmt.Errorf("upsert pool %q: %w", pool.ID, err)
		}
		if pool.SignIn != nil {
			configuration := PoolSignInConfig{EmailAsUsername: pool.SignIn.EmailAsUsername, EmailAlias: pool.SignIn.EmailAlias, CaseSensitive: true}
			if pool.SignIn.CaseSensitive != nil {
				configuration.CaseSensitive = *pool.SignIn.CaseSensitive
			}
			if err := store.SetPoolSignInConfig(ctx, pool.ID, configuration); err != nil {
				return fmt.Errorf("set sign_in for pool %q: %w", pool.ID, err)
			}
		}
		// Per-pool password policy . JSON-encode for
		// storage; the password_policy.go loader decodes on demand.
		if pool.PasswordPolicy != nil {
			raw, err := json.Marshal(pool.PasswordPolicy)
			if err != nil {
				return fmt.Errorf("marshal password_policy for pool %q: %w", pool.ID, err)
			}
			if err := store.SetPoolPasswordPolicy(ctx, pool.ID, string(raw)); err != nil {
				return fmt.Errorf("set password_policy for pool %q: %w", pool.ID, err)
			}
		}
		if err := applySeedPoolSettings(ctx, store, pool); err != nil {
			return fmt.Errorf("pool %q: %w", pool.ID, err)
		}
		// Eagerly create the signing key so the JWKS endpoint is ready
		// without waiting for the first sign call.
		if _, err := store.EnsureSigningKey(ctx, pool.ID); err != nil {
			return fmt.Errorf("ensure signing key for pool %q: %w", pool.ID, err)
		}
		for _, c := range pool.Clients {
			if c.ID == "" {
				return fmt.Errorf("pool %q: client id is required", pool.ID)
			}
			request := clientValidityRequest{AccessTokenValidity: c.AccessTokenValidity, IdTokenValidity: c.IdTokenValidity, RefreshTokenValidity: c.RefreshTokenValidity, TokenValidityUnits: c.TokenValidityUnits}
			var validity *ClientTokenValidity
			if c.AccessTokenValidity != nil || c.IdTokenValidity != nil || c.RefreshTokenValidity != nil || c.TokenValidityUnits != nil {
				var err error
				validity, err = normalizeClientValidity(request)
				if err != nil {
					return fmt.Errorf("client %q token validity: %w", c.ID, err)
				}
			}
			client, err := store.LookupClient(ctx, c.ID)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("lookup client %q: %w", c.ID, err)
			}
			if client == nil {
				client = &CognitoClient{ID: c.ID, PoolID: pool.ID, AuthSessionValidity: 3}
			}
			if client.PoolID != pool.ID {
				return fmt.Errorf("client %q: %w", c.ID, errClientPoolConflict)
			}
			client.Secret = c.Secret
			if validity != nil {
				client.TokenValidity = validity
			}
			if c.OAuth != nil {
				oauth, err := c.OAuth.config()
				if err != nil {
					return fmt.Errorf("client %q oauth: %w", c.ID, err)
				}
				client.OAuth = oauth
			}
			if c.ExplicitAuthFlows != nil || c.AuthSessionValidity != nil {
				flows, minutes, err := createClientAuthConfig(c.ExplicitAuthFlows, c.AuthSessionValidity)
				if err != nil {
					return fmt.Errorf("client %q: %w", c.ID, err)
				}
				if c.ExplicitAuthFlows != nil {
					client.ExplicitAuthFlows = flows
				}
				if c.AuthSessionValidity != nil {
					client.AuthSessionValidity = minutes
				}
			}
			if c.PreventUserExistenceErrors != "" {
				if err := validateUserExistence(c.PreventUserExistenceErrors); err != nil {
					return fmt.Errorf("client %q: %w", c.ID, err)
				}
				client.PreventUserExistenceErrors = c.PreventUserExistenceErrors
			}
			if err := store.SaveClient(ctx, client); err != nil {
				return fmt.Errorf("upsert client %q: %w", c.ID, err)
			}
		}
		for _, u := range pool.Users {
			sub, err := store.UpsertSeedUser(ctx, pool.ID, u.Username, u.Email, u.Password, u.MFAEnabled)
			if err != nil {
				return fmt.Errorf("upsert user %q: %w", u.Email, err)
			}
			if u.Enabled != nil {
				if err := store.SetUserEnabled(ctx, sub, *u.Enabled); err != nil {
					return fmt.Errorf("set enabled for %q: %w", u.Email, err)
				}
			}
			// Per-user TOTP secret . Empty secret is the
			// default; non-empty enables deterministic TOTP validation.
			if u.TOTPSecret != "" {
				if err := store.SetUserTOTPSecret(ctx, sub, u.TOTPSecret); err != nil {
					return fmt.Errorf("set totp_secret for %q: %w", u.Email, err)
				}
			}
			// Legacy email fixtures remain verified by default. Explicit fixture
			// attributes can override verification without changing the username.
			if u.Email != "" {
				if err := store.SetUserAttribute(ctx, sub, "email", u.Email); err != nil {
					return fmt.Errorf("set email attr for %q: %w", u.Email, err)
				}
				verified := "true"
				if value, exists := u.Attributes["email_verified"]; exists {
					verified = value
				}
				if err := store.SetUserAttribute(ctx, sub, "email_verified", verified); err != nil {
					return fmt.Errorf("set email_verified for %q: %w", u.Email, err)
				}
			}
			for k, v := range u.Attributes {
				if err := store.SetUserAttribute(ctx, sub, k, v); err != nil {
					return fmt.Errorf("set attr %q for %q: %w", k, u.Email, err)
				}
			}
		}
	}
	return nil
}

func applySeedPoolSettings(ctx context.Context, store *CognitoStore, seed CognitoSeedPool) error {
	if seed.AllowedFirstAuthFactors == nil && seed.AutoVerifiedAttributes == nil {
		return nil
	}
	pool, err := store.LookupPool(ctx, seed.ID)
	if err != nil {
		return err
	}
	if seed.AllowedFirstAuthFactors != nil {
		if err = validateFirstAuthFactors(seed.AllowedFirstAuthFactors); err != nil {
			return err
		}
		pool.FirstAuthFactors = seed.AllowedFirstAuthFactors
	}
	if seed.AutoVerifiedAttributes != nil {
		if err = NormalizePoolWorkflowConfig(seed.AutoVerifiedAttributes, nil, nil); err != nil {
			return err
		}
		pool.AutoVerifiedAttributes = seed.AutoVerifiedAttributes
	}
	return store.SavePool(ctx, pool)
}
