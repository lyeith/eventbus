// Package cognitotrigger owns the configured Cognito triggers: custom
// authentication and the custom email sender, their event/result contracts
// and deadlines. App supplies a managed runtime through Execution;
// Cognito owns challenge state and operation-specific response validation.
package cognitotrigger

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"strings"

	"github.com/lyeith/eventbus/internal/devactivity"

	"gopkg.in/yaml.v3"
)

const (
	DefineAuthChallenge         = "DefineAuthChallenge"
	CreateAuthChallenge         = "CreateAuthChallenge"
	VerifyAuthChallengeResponse = "VerifyAuthChallengeResponse"
	CustomEmailSender           = "CustomEmailSender"
	// Cognito's limit for the triggers it waits for. It calls a custom sender
	// asynchronously, so Lambda's own limit applies to that one.
	defaultTimeoutSeconds = 5
	senderTimeoutSeconds  = 900
)

type Config struct {
	DevWarm *DevWarmConfig  `yaml:"dev_warm,omitempty"`
	Node    string          `yaml:"node"`
	Pools   map[string]Pool `yaml:"pools"`
	// DevActivity is supplied by the application before startup, never YAML.
	DevActivity devactivity.Activity `yaml:"-"`
}

// DevWarmConfig opts registered handlers into Lambda's managed retained workers.
// Idle retention and execution caps are private to the trigger service;
// omission keeps fresh execution. The managed runtime owns the shared policy.
type DevWarmConfig struct {
	MaxWorkers     int `yaml:"max_workers,omitempty"`
	MaxConcurrency int `yaml:"max_concurrency,omitempty"`
}

func (config *Config) Validate() error { return validateConfig(config) }

func HandlerReference(reference string) (string, string, error) { return handlerReference(reference) }

// Pool configures the three custom-authentication handlers together, a custom
// email sender with its KMS key, or both.
type Pool struct {
	DefineAuthChallenge         *Entry `yaml:"DefineAuthChallenge"`
	CreateAuthChallenge         *Entry `yaml:"CreateAuthChallenge"`
	VerifyAuthChallengeResponse *Entry `yaml:"VerifyAuthChallengeResponse"`
	CustomEmailSender           *Entry `yaml:"CustomEmailSender"`
	// KMSKeyID is LambdaConfig's member of that name, given as a key ARN.
	KMSKeyID string `yaml:"KMSKeyID"`
}

type Entry struct {
	Handler        string            `yaml:"handler"`
	TimeoutSeconds int               `yaml:"timeout_seconds"`
	Env            map[string]string `yaml:"env"`
}

// Entries returns the configured handlers by trigger name.
func (p Pool) Entries() map[string]*Entry {
	entries := map[string]*Entry{
		DefineAuthChallenge:         p.DefineAuthChallenge,
		CreateAuthChallenge:         p.CreateAuthChallenge,
		VerifyAuthChallengeResponse: p.VerifyAuthChallengeResponse,
		CustomEmailSender:           p.CustomEmailSender,
	}
	maps.DeleteFunc(entries, func(_ string, entry *Entry) bool { return entry == nil })
	return entries
}

// Load accepts exactly one YAML document and rejects unknown configuration
// fields. App resolves relative handler paths against its selected workDir.
func Load(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read Cognito trigger config: %w", err)
	}
	defer file.Close()
	var config Config
	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)
	if err := decoder.Decode(&config); err != nil {
		return nil, fmt.Errorf("parse Cognito trigger config: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, errors.New("Cognito trigger config must contain exactly one document")
	}
	if err := validateConfig(&config); err != nil {
		return nil, err
	}
	return &config, nil
}

var identifier = regexp.MustCompile(`^[A-Za-z_$][A-Za-z0-9_$]*$`)
var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func handlerReference(reference string) (module, exported string, err error) {
	module, exported, found := strings.Cut(reference, "#")
	if !found {
		exported = "handler"
	}
	if strings.TrimSpace(module) == "" || strings.ContainsRune(module, 0) || !identifier.MatchString(exported) {
		return "", "", errors.New("handler must be a module path with an optional #export name")
	}
	return module, exported, nil
}

func validateConfig(config *Config) error {
	if config == nil || len(config.Pools) == 0 {
		return errors.New("Cognito trigger config requires at least one pool")
	}
	if config.DevWarm != nil && (config.DevWarm.MaxWorkers < 0 || config.DevWarm.MaxWorkers > 32) {
		return errors.New("Cognito trigger dev_warm.max_workers must be 1..32, or omitted")
	}
	if config.DevWarm != nil && (config.DevWarm.MaxConcurrency < 0 || config.DevWarm.MaxConcurrency > 1024) {
		return errors.New("Cognito trigger dev_warm.max_concurrency must be 1..1024, or omitted")
	}
	for poolID, pool := range config.Pools {
		if strings.TrimSpace(poolID) == "" {
			return errors.New("Cognito trigger pool ID must not be empty")
		}
		entries := pool.Entries()
		if pool.CustomEmailSender == nil || pool.DefineAuthChallenge != nil || pool.CreateAuthChallenge != nil || pool.VerifyAuthChallengeResponse != nil {
			for _, name := range []string{DefineAuthChallenge, CreateAuthChallenge, VerifyAuthChallengeResponse} {
				if entries[name] == nil {
					return fmt.Errorf("Cognito trigger pool %q requires %s", poolID, name)
				}
			}
		}
		if (pool.CustomEmailSender == nil) != (pool.KMSKeyID == "") {
			return fmt.Errorf("Cognito trigger pool %q requires CustomEmailSender and KMSKeyID together", poolID)
		}
		for name, entry := range entries {
			limit := defaultTimeoutSeconds
			if name == CustomEmailSender {
				limit = senderTimeoutSeconds
			}
			if _, _, err := handlerReference(entry.Handler); err != nil {
				return fmt.Errorf("Cognito trigger pool %q %s: %w", poolID, name, err)
			}
			if entry.TimeoutSeconds < 0 || entry.TimeoutSeconds > limit {
				return fmt.Errorf("Cognito trigger pool %q %s timeout_seconds must be between 1 and %d, or omitted", poolID, name, limit)
			}
			for key, value := range entry.Env {
				if !envName.MatchString(key) || strings.ContainsRune(value, 0) {
					return fmt.Errorf("Cognito trigger pool %q %s has an invalid environment entry", poolID, name)
				}
			}
		}
	}
	return nil
}
