package app

import (
	"flag"
	"fmt"
	"math"
	"time"

	"github.com/lyeith/eventbus/internal/cognito"
	"github.com/lyeith/eventbus/internal/listen"
)

type config struct {
	host                      listen.Host
	port                      int
	shutdownPolicy            devShutdownPolicy
	shutdownTimeout           time.Duration
	retainedCallbackPort      int
	retainedCleanupFunctions  string
	region                    string
	accountID                 string
	s3Endpoint                string
	s3AccessKey               string
	s3SecretKey               string
	s3SessionToken            string
	consumersFile             string
	lambdaFunctions           string
	workDir                   string
	issuerBase                string
	issuerFromListener        bool // --port 0 or --host without --issuer-base: the bound listener's origin.
	jwksBase                  string
	cognitoPools              string
	cognitoTriggers           string
	cognitoDB                 string
	cognitoProfile            string
	cognitoLog                string
	schedulerGroups           string
	schedulerExactSeconds     bool
	accessTokenTTL            time.Duration
	refreshTokenTTL           time.Duration
	snsLog                    string
	snsHTTPEndpoints          string
	snsRetryDelayScale        float64
	fixtureTLSCA              string
	lambdaEventBridgeEndpoint string
	sqsDeliveryLog            string
	sesLog                    string
	sesConfig                 string
	sesTracking               bool
	debug                     bool
}

// readConfig accepts an owned FlagSet so CLI parsing does not mutate Go's
// process-global flags. The CLI uses ExitOnError to preserve exit behavior.
func readConfig(flags *flag.FlagSet, args []string) (config, error) {
	var host listen.Host
	flags.Var(&host, "host", listen.Usage)
	port := flags.Int("port", 4100, "Port to listen on (0 picks a free port; the 'EventBus ready' log line reports it)")
	shutdownPolicy := flags.String("shutdown-policy", string(devShutdownGraceful), "Final shutdown: graceful or discard-pending (cancel pending Lambda Events and target admissions; join active handlers)")
	shutdownTimeout := flags.Duration("shutdown-timeout", 30*time.Second, "Positive final shutdown budget, including accepted async retries and active handlers")
	retainedCallbackPort := flags.Int("retained-owner-callback-port", 0, "Opt-in exclusive retained-owner mode: trusted callback loopback port (0 disables)")
	retainedCleanupFunctions := flags.String("retained-owner-cleanup-functions", "", "Comma-separated exact registered Lambda cleanup targets (RequestResponse while retained sources remain fenced)")
	region := flags.String("region", "us-east-1", "AWS region")
	accountID := flags.String("account-id", "000000000000", "AWS account ID")
	s3Endpoint := flags.String("s3-endpoint", "http://localhost:9000", "S3 endpoint for Firehose flush (RustFS)")
	s3AccessKey := flags.String("s3-access-key", "test", "S3 access key for Firehose delivery")
	s3SecretKey := flags.String("s3-secret-key", "testtest123", "S3 secret key for Firehose delivery")
	s3SessionToken := flags.String("s3-session-token", "", "Optional S3 session token for Firehose delivery")
	lambdaFunctions := flags.String("lambda-functions", "", "Application-owned Lambda functions YAML (Go/provided, Python, Node or command handlers)")
	consumersFile := flags.String("consumers", "", "Path to consumers.yaml (enables Lambda pollers)")
	workDir := flags.String("work-dir", "", "Application root for consumer and trigger handlers (auto-detected if empty)")
	// Cognito dev service flags. The `iss` claim emitted in tokens is
	// `<issuer-base>/<pool-id>`; JWKS is served at
	// `<jwks-base>/<pool-id>/.well-known/jwks.json`. Both default to the
	// same value so plain local works without flags. With --port 0 nobody can
	// know the port in advance, and with --host localhost may be another address,
	// so an omitted issuer base then follows the bound listener.
	issuerBase := flags.String("issuer-base", "http://localhost:4100", "Base URL for Cognito 'iss' claim and JWKS path (with --port 0 or --host: the bound listener's own URL)")
	jwksBase := flags.String("jwks-base", "", "Base URL for JWKS endpoints (defaults to --issuer-base)")
	cognitoPools := flags.String("cognito-pools", "", "Path to cognito_pools.yaml (optional seed file)")
	cognitoTriggers := flags.String("cognito-triggers", "", "Application-owned Cognito custom trigger YAML (relative to --work-dir)")
	cognitoDB := flags.String("cognito-db", cognito.DefaultCognitoDBPath, "Cognito SQLite path or :memory: for disposable test accounts with a private, in-memory password verifier")
	cognitoProfile := flags.String("cognito-profile", "", "Cognito fixture profile (empty for native; legacy-fixtures for legacy seeded MFA)")
	cognitoLog := flags.String("cognito-log", "-", "Cognito notification JSON Lines capture path (no email/SMS delivery)")
	schedulerGroups := flags.String("scheduler-groups", "", "Comma-separated local Scheduler group fixtures (default group always exists)")
	schedulerExactSeconds := flags.Bool("scheduler-exact-seconds", false, "Development override: execute one-time schedules at exact seconds instead of native minute precision")
	// Token TTLs default to 1h access / 24h refresh; refresh authentication
	// preserves the original refresh token.
	accessTokenTTL := flags.Duration("access-token-ttl", time.Hour, "Legacy seeded-client access/ID token TTL (native app clients own token validity)")
	refreshTokenTTL := flags.Duration("refresh-token-ttl", 24*time.Hour, "Legacy seeded-client refresh TTL (native app clients own token validity)")
	snsLog := flags.String("sns-log", "-", "SNS JSON Lines capture path (external deliveries stay local)")
	snsHTTPEndpoints := flags.String("sns-http-endpoints", "", "Comma-separated exact loopback HTTP/S SNS fixture URLs")
	snsRetryDelayScale := flags.Float64("sns-retry-delay-scale", 1, "Development scale for SNS retry delays, greater than zero through one")
	fixtureTLSCA := flags.String("fixture-tls-ca", "", "Optional PEM CA for explicitly selected local HTTPS fixtures")
	lambdaEventBridgeEndpoint := flags.String("lambda-eventbridge-endpoint", "", "Optional loopback EventBridge-compatible endpoint for Lambda async destinations")

	sqsDeliveryLog := flags.String("sqs-delivery-log", "", "Optional private JSON Lines evidence path for native SQS delivery and joined completion (requires --lambda-functions)")
	sesLog := flags.String("ses-log", "-", "SES JSON Lines capture path ('-' for stdout; no email delivery)")
	sesConfig := flags.String("ses-config", "", "Optional SES sending fixtures (templates, identities, configuration sets, received messages)")
	sesTracking := flags.Bool("ses-tracking", false, "Enable local SES rendered-message views and HTTP Open tracking pixels")
	debug := flags.Bool("debug", false, "Enable debug logging")

	if err := flags.Parse(args); err != nil {
		return config{}, err
	}
	if flags.NArg() != 0 {
		return config{}, fmt.Errorf("unexpected positional arguments: %q", flags.Args())
	}
	if err := validateDevShutdownPolicy(devShutdownPolicy(*shutdownPolicy)); err != nil {
		return config{}, err
	}
	if *shutdownTimeout <= 0 {
		return config{}, fmt.Errorf("shutdown-timeout must be positive")
	}
	if *s3AccessKey == "" || *s3SecretKey == "" {
		return config{}, fmt.Errorf("s3-access-key and s3-secret-key must be non-empty")
	}
	if *cognitoProfile != "" && *cognitoProfile != "legacy-fixtures" {
		return config{}, fmt.Errorf("unknown Cognito fixture profile %q", *cognitoProfile)
	}
	if math.IsNaN(*snsRetryDelayScale) || *snsRetryDelayScale <= 0 || *snsRetryDelayScale > 1 {
		return config{}, fmt.Errorf("sns-retry-delay-scale must be greater than zero and at most one")
	}
	issuerBaseSet := false
	flags.Visit(func(option *flag.Flag) { issuerBaseSet = issuerBaseSet || option.Name == "issuer-base" })

	cfg := config{
		retainedCallbackPort:      *retainedCallbackPort,
		retainedCleanupFunctions:  *retainedCleanupFunctions,
		host:                      host,
		port:                      *port,
		issuerFromListener:        (*port == 0 || host.IsSet()) && !issuerBaseSet,
		shutdownPolicy:            devShutdownPolicy(*shutdownPolicy),
		shutdownTimeout:           *shutdownTimeout,
		region:                    *region,
		accountID:                 *accountID,
		s3Endpoint:                *s3Endpoint,
		s3AccessKey:               *s3AccessKey,
		s3SecretKey:               *s3SecretKey,
		s3SessionToken:            *s3SessionToken,
		consumersFile:             *consumersFile,
		lambdaFunctions:           *lambdaFunctions,
		workDir:                   *workDir,
		issuerBase:                *issuerBase,
		jwksBase:                  *jwksBase,
		cognitoPools:              *cognitoPools,
		cognitoTriggers:           *cognitoTriggers,
		cognitoDB:                 *cognitoDB,
		cognitoProfile:            *cognitoProfile,
		cognitoLog:                *cognitoLog,
		schedulerGroups:           *schedulerGroups,
		schedulerExactSeconds:     *schedulerExactSeconds,
		accessTokenTTL:            *accessTokenTTL,
		refreshTokenTTL:           *refreshTokenTTL,
		snsLog:                    *snsLog,
		snsHTTPEndpoints:          *snsHTTPEndpoints,
		snsRetryDelayScale:        *snsRetryDelayScale,
		fixtureTLSCA:              *fixtureTLSCA,
		lambdaEventBridgeEndpoint: *lambdaEventBridgeEndpoint,
		sqsDeliveryLog:            *sqsDeliveryLog,
		sesLog:                    *sesLog,
		sesConfig:                 *sesConfig,
		sesTracking:               *sesTracking,
		debug:                     *debug,
	}
	if err := validateDevEvidenceConfig(cfg); err != nil {
		return config{}, err
	}
	return cfg, validateRetainedConfig(cfg)
}
