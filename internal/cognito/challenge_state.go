// Shared persisted challenge state and issuance for password, SRP, MFA and
// custom authentication. Custom trigger policy remains in custom_auth.go.
package cognito

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

// Legacy fixture clients retain a five-minute session when no client lifetime
// is configured. API-created clients use Cognito's configured minute lifetime.
const challengeSessionTTL = 5 * time.Minute

type challengeResult struct {
	Name     string `json:"challengeName"`
	Result   bool   `json:"challengeResult"`
	Metadata string `json:"challengeMetadata,omitempty"`
}

// State is private SQLite data. Only the current public challenge parameters
// cross the client boundary; private answers and SRP keys never do.
type authChallengeState struct {
	Mode             string            `json:"mode"`
	SRP              *SRPState         `json:"srp,omitempty"`
	History          []challengeResult `json:"history"`
	Private          map[string]string `json:"private,omitempty"`
	Metadata         string            `json:"metadata,omitempty"`
	PasswordVerified bool              `json:"password_verified"`
	// Choice-based sign-in (choice_auth.go).
	Login string      `json:"login,omitempty"`
	Code  *signInCode `json:"code,omitempty"`
}

func (s *Handler) issueStateChallenge(w http.ResponseWriter, r *http.Request, client *CognitoClient, user *CognitoUser, name string, parameters map[string]string, state *authChallengeState) {
	wire, err := s.createChallenge(r.Context(), client, user, name, state)
	if err != nil {
		writeAuthError(w, err, name)
		return
	}
	cognitoJSONResponse(w, http.StatusOK, map[string]any{"ChallengeName": name, "Session": wire, "ChallengeParameters": parameters})
}

// createChallenge persists a challenge for a user, or for a hidden one (nil)
// that no answer can complete, and returns its opaque Session.
func (s *Handler) createChallenge(ctx context.Context, client *CognitoClient, user *CognitoUser, name string, state *authChallengeState) (string, error) {
	stateJSON := ""
	if state != nil {
		encoded, err := json.Marshal(state)
		if err != nil {
			return "", err
		}
		stateJSON = string(encoded)
	}
	signing, err := s.cognito.ensureSigningKey(ctx, client.PoolID)
	if err != nil {
		return "", err
	}
	privatePEM, err := encodePrivateKeyPEM(signing.Private)
	if err != nil {
		return "", err
	}
	wire, random, err := EncodeChallengeSession([]byte(privatePEM))
	if err != nil {
		return "", err
	}
	ttl := time.Duration(client.AuthSessionValidity) * time.Minute
	if ttl <= 0 {
		ttl = challengeSessionTTL
	}
	key := challengeSessionDBKey(random)
	if user == nil {
		return wire, s.cognito.createHiddenChallenge(ctx, key, client, name, ttl, stateJSON)
	}
	refused := workflowCodeError("NotAuthorizedException", "User cannot continue authentication")
	if err := s.cognito.CreateChallengeSessionWithState(ctx, key, user.Sub, client.PoolID, client.ID, name, ttl, stateJSON); err != nil {
		return "", refused
	}
	// Prevent a disable/reset racing between password validation and insertion.
	current, err := s.cognito.LookupUserBySub(ctx, user.Sub)
	if err != nil || !current.Enabled || current.AuthVersion != user.AuthVersion {
		_, _ = s.cognito.ConsumeChallengeSession(ctx, key)
		return "", refused
	}
	return wire, nil
}

// writeAuthError reports a refusal with its Cognito code and logs the rest.
func writeAuthError(w http.ResponseWriter, err error, action string) {
	var workflow *workflowError
	if errors.As(err, &workflow) || errors.Is(err, errUserHidden) || errors.Is(err, errUserDisabled) || errors.Is(err, errTokenRevoked) || errors.Is(err, errEmailAliasExists) || errors.Is(err, sql.ErrNoRows) {
		writeWorkflowError(w, err)
		return
	}
	authInternalError(w, err, action)
}

func (s *Handler) newPasswordParameters(ctx context.Context, user *CognitoUser, client *CognitoClient) (map[string]string, error) {
	parameters := map[string]string{"USER_ID_FOR_SRP": user.Username, "USERNAME": user.Username, "requiredAttributes": "[]"}
	pool, err := s.cognito.LookupPool(ctx, user.PoolID)
	if err != nil {
		return nil, err
	}
	attributes, err := s.cognito.LoadUserAttributes(ctx, user.Sub)
	if err != nil {
		return nil, err
	}
	if pool.SchemaAttributes != nil {
		missing := MissingRequiredAttributes(pool.SchemaAttributes, attributes)
		names := make([]string, 0, len(missing))
		for _, name := range missing {
			names = append(names, "userAttributes."+name)
		}
		encoded, err := json.Marshal(names)
		if err != nil {
			return nil, err
		}
		parameters["requiredAttributes"] = string(encoded)
	}
	if client.Native || client.ReadAttributes != nil {
		attributes = FilterClientReadAttributes(pool.SchemaAttributes, client.ReadAttributes, attributes)
	}
	encoded, err := json.Marshal(attributes)
	if err != nil {
		return nil, err
	}
	parameters["userAttributes"] = string(encoded)
	return parameters, nil
}

func (s *Handler) issueNewPasswordChallenge(w http.ResponseWriter, r *http.Request, poolID, clientID string, user *CognitoUser) {
	client, err := s.cognito.LookupClient(r.Context(), clientID)
	if err != nil || client.PoolID != poolID {
		cognitoJSONError(w, http.StatusBadRequest, "NotAuthorizedException", "Invalid client")
		return
	}
	parameters, err := s.newPasswordParameters(r.Context(), user, client)
	if err != nil {
		authInternalError(w, err, "InitiateAuth")
		return
	}
	s.issueStateChallenge(w, r, client, user, "NEW_PASSWORD_REQUIRED", parameters, nil)
}
