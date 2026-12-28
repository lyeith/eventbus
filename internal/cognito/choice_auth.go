// Choice-based sign-in: the USER_AUTH flow, its selection of a first factor,
// and the one factor that exists nowhere else, a code sent by email.
//
// A sign-in code lives inside the challenge session that sent it. It has no
// key of its own, so there is no way to present it for another challenge,
// app client or person: the session a code is checked against is its owner.
//
// https://docs.aws.amazon.com/cognito/latest/developerguide/authentication-flows-selection-sdk.html
// https://docs.aws.amazon.com/cognito/latest/developerguide/amazon-cognito-user-pools-authentication-flow-methods.html
package cognito

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
)

const (
	challengeSelect      = "SELECT_CHALLENGE"
	challengePassword    = "PASSWORD"
	challengePasswordSRP = "PASSWORD_SRP"
	challengeEmailOTP    = "EMAIL_OTP"
)

type signInPolicy struct {
	AllowedFirstAuthFactors []string `json:"AllowedFirstAuthFactors"`
}

func validateFirstAuthFactors(factors []string) error {
	seen := map[string]bool{}
	for _, factor := range factors {
		if factor != challengePassword && factor != challengeEmailOTP {
			return &CapabilityError{Field: "AllowedFirstAuthFactors " + factor}
		}
		if seen[factor] {
			return fmt.Errorf("duplicate AllowedFirstAuthFactors value %q", factor)
		}
		seen[factor] = true
	}
	if len(factors) == 0 {
		return errors.New("AllowedFirstAuthFactors must contain at least one value")
	}
	return nil
}

func validateUserExistence(setting string) error {
	if setting != "" && setting != "LEGACY" && setting != preventUserExistence {
		return fmt.Errorf("invalid PreventUserExistenceErrors value %q", setting)
	}
	return nil
}

func (pool *CognitoPool) offersEmailCode() bool {
	return containsString(pool.FirstAuthFactors, challengeEmailOTP)
}

// mayUseEmailCode: an active MFA preference excludes a one-time password as
// first factor, and a correct code confirms an UNCONFIRMED user. What a code
// does for FORCE_CHANGE_PASSWORD or RESET_REQUIRED is not documented, so
// those users keep their password challenges only.
func (user *CognitoUser) mayUseEmailCode() bool {
	return user.Enabled && !user.MFAEnabled && user.Email != "" && (user.Status == "CONFIRMED" || user.Status == "UNCONFIRMED")
}

// firstFactors lists what this person can choose. A hidden user (nil) is
// offered whatever the pool allows.
func firstFactors(pool *CognitoPool, user *CognitoUser) []string {
	var factors []string
	if user == nil || user.PasswordHash != "" {
		factors = append(factors, challengePasswordSRP, challengePassword)
	}
	if pool.offersEmailCode() && (user == nil || user.mayUseEmailCode()) {
		factors = append(factors, challengeEmailOTP)
	}
	return factors
}

// signInCode is the private half of an EMAIL_OTP challenge.
type signInCode struct {
	Salt        string `json:"salt"`
	Hash        string `json:"hash"`
	Destination string `json:"destination"`
	Attempts    int    `json:"attempts"`
}

func (code *signInCode) matches(answer string) bool {
	return subtle.ConstantTimeCompare([]byte(code.Hash), []byte(verificationDigest(code.Salt, answer))) == 1
}

func (s *Handler) handleChoiceAuth(w http.ResponseWriter, r *http.Request, client *CognitoClient, parameters map[string]string, action string) {
	for name := range parameters {
		switch name {
		case "USERNAME", "SECRET_HASH", "PREFERRED_CHALLENGE", "PASSWORD", "SRP_A":
		default:
			cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", name+" is not supported with USER_AUTH by this Cognito emulator")
			return
		}
	}
	login := parameters["USERNAME"]
	if login == "" {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "USERNAME is required for USER_AUTH")
		return
	}
	if err := verifySecretHash(client.Secret, login, client.ID, parameters["SECRET_HASH"]); err != nil {
		cognitoJSONError(w, http.StatusBadRequest, "NotAuthorizedException", "Incorrect username or password.")
		return
	}
	user, err := s.workflowUser(r.Context(), client, login)
	if err != nil && !errors.Is(err, errUserHidden) {
		writeAuthError(w, err, action)
		return
	}
	pool, err := s.cognito.LookupPool(r.Context(), client.PoolID)
	if err != nil {
		authInternalError(w, err, action)
		return
	}
	available := firstFactors(pool, user)
	if preferred := parameters["PREFERRED_CHALLENGE"]; containsString(available, preferred) {
		// Cognito does not pass this operation's ClientMetadata to the sender.
		s.beginFirstFactor(w, r, client, user, preferred, parameters, available, nil, action)
		return
	}
	session, err := s.createChallenge(r.Context(), client, user, challengeSelect, &authChallengeState{Mode: "choice", Login: login})
	if err != nil {
		writeAuthError(w, err, action)
		return
	}
	cognitoJSONResponse(w, http.StatusOK, map[string]any{"ChallengeName": challengeSelect, "Session": session, "AvailableChallenges": available, "ChallengeParameters": map[string]string{}})
}

// beginFirstFactor starts an available factor. The parameters are those of
// InitiateAuth or of the SELECT_CHALLENGE response, which use the same names.
func (s *Handler) beginFirstFactor(w http.ResponseWriter, r *http.Request, client *CognitoClient, user *CognitoUser, factor string, parameters map[string]string, available []string, metadata map[string]string, action string) {
	switch factor {
	case challengePassword:
		s.handlePasswordAuth(w, r, client, initiateAuthRequest{AuthFlow: factor, AuthParameters: parameters}, action)
	case challengePasswordSRP:
		s.handleSRPInitiateAuth(w, r, client, parameters)
	case challengeEmailOTP:
		session, details, err := s.sendSignInCode(r.Context(), client, user, parameters["USERNAME"], metadata, action)
		if err != nil {
			writeAuthError(w, err, action)
			return
		}
		cognitoJSONResponse(w, http.StatusOK, map[string]any{"ChallengeName": challengeEmailOTP, "Session": session, "AvailableChallenges": available,
			"ChallengeParameters": map[string]string{"CODE_DELIVERY_DELIVERY_MEDIUM": details.DeliveryMedium, "CODE_DELIVERY_DESTINATION": details.Destination}})
	}
}

// sendSignInCode creates the challenge, then sends its code. A hidden user
// gets the same challenge without a message, and no answer completes it.
func (s *Handler) sendSignInCode(ctx context.Context, client *CognitoClient, user *CognitoUser, login string, metadata map[string]string, action string) (string, codeDeliveryDetails, error) {
	secret, err := generateVerificationCode()
	if err != nil {
		return "", codeDeliveryDetails{}, err
	}
	salt := rand.Text()
	state := &authChallengeState{Mode: "choice", Login: login, Code: &signInCode{Salt: salt, Hash: verificationDigest(salt, secret)}}
	if user != nil {
		state.Code.Destination = user.Email
	}
	session, err := s.createChallenge(ctx, client, user, challengeEmailOTP, state)
	if err != nil {
		return "", codeDeliveryDetails{}, err
	}
	if user == nil {
		return session, simulatedDelivery(login), nil
	}
	details, err := s.deliver(ctx, managedMessage{kind: signInMessage(action), clientID: client.ID, user: user, attribute: "email", destination: user.Email, code: secret, metadata: metadata})
	return session, details, err
}

// respondChoice answers SELECT_CHALLENGE and EMAIL_OTP. Its caller has bound
// the session to this client, pool and challenge and checked its lifetime.
func (s *Handler) respondChoice(w http.ResponseWriter, r *http.Request, req respondToAuthChallengeRequest, client *CognitoClient, row *CognitoChallengeSession) {
	var state authChallengeState
	if json.Unmarshal([]byte(row.StateJSON), &state) != nil || state.Mode != "choice" {
		invalidChallengeSession(w)
		return
	}
	var user *CognitoUser
	if row.Sub != "" {
		var err error
		if user, err = s.cognito.LookupUserBySub(r.Context(), row.Sub); err != nil || !user.Enabled || user.AuthVersion != row.AuthVersion {
			invalidChallengeSession(w)
			return
		}
	}
	// No response of this flow has told the caller the canonical username, so
	// the name the sign-in began with is as good.
	username := req.ChallengeResponses["USERNAME"]
	if username == "" || username != state.Login && (user == nil || username != user.Username) ||
		verifySecretHash(client.Secret, username, client.ID, req.ChallengeResponses["SECRET_HASH"]) != nil {
		invalidChallengeSession(w)
		return
	}
	const action = "RespondToAuthChallenge"
	if req.ChallengeName == challengeEmailOTP {
		answer := req.ChallengeResponses["EMAIL_OTP_CODE"]
		if answer == "" {
			cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "EMAIL_OTP_CODE is required for EMAIL_OTP")
			return
		}
		user, err := s.cognito.redeemSignInCode(r.Context(), row, answer)
		if err != nil {
			writeAuthError(w, err, action)
			return
		}
		s.writeAuthenticated(w, r, client.PoolID, client.ID, user, completedFactors(factorEmailOTP), action)
		return
	}
	pool, err := s.cognito.LookupPool(r.Context(), client.PoolID)
	if err != nil {
		authInternalError(w, err, action)
		return
	}
	available := firstFactors(pool, user)
	if !containsString(available, req.ChallengeResponses["ANSWER"]) {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "ANSWER must be one of the available challenges")
		return
	}
	if s.consumeChallenge(w, r, row) {
		s.beginFirstFactor(w, r, client, user, req.ChallengeResponses["ANSWER"], req.ChallengeResponses, available, req.ClientMetadata, action)
	}
}

// createHiddenChallenge stores a challenge that belongs to nobody (sub ”).
func (s *CognitoStore) createHiddenChallenge(ctx context.Context, session string, client *CognitoClient, name string, ttl time.Duration, stateJSON string) error {
	now := s.now()
	_, err := s.db.ExecContext(ctx, `INSERT INTO challenge_sessions(session,sub,pool_id,client_id,challenge_name,used,created_at,expires_at,state_json,auth_version) VALUES(?,'',?,?,?,0,?,?,?,0)`,
		session, client.PoolID, client.ID, name, now.Unix(), now.Add(ttl).Unix(), stateJSON)
	return err
}

// redeemSignInCode checks an answer and spends it in one transaction. A wrong
// one is counted, and the last allowed one ends the session. A right one
// proves the address it went to and confirms an UNCONFIRMED user.
func (s *CognitoStore) redeemSignInCode(ctx context.Context, row *CognitoChallengeSession, answer string) (*CognitoUser, error) {
	config, err := s.GetPoolSignInConfig(ctx, row.PoolID)
	if err != nil {
		return nil, err
	}
	invalid := workflowCodeError("NotAuthorizedException", "Invalid session")
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// The attempts so far are read again here, where nobody else can count.
	var stateJSON string
	err = tx.QueryRowContext(ctx, `SELECT state_json FROM challenge_sessions WHERE session=? AND used=0 AND expires_at>?`, row.Session, s.now().Unix()).Scan(&stateJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, invalid
	}
	if err != nil {
		return nil, err
	}
	var state authChallengeState
	if err = json.Unmarshal([]byte(stateJSON), &state); err != nil {
		return nil, err
	}
	if state.Code == nil {
		return nil, invalid
	}
	if !state.Code.matches(answer) || row.Sub == "" {
		state.Code.Attempts++
		encoded, err := json.Marshal(state)
		if err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE challenge_sessions SET state_json=?,used=? WHERE session=?`, string(encoded), boolToInt(state.Code.Attempts >= maxCodeAttempts), row.Session); err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		return nil, workflowCodeError("CodeMismatchException", "Invalid code provided, please try again")
	}
	user, err := currentWorkflowUser(ctx, tx, &CognitoUser{Sub: row.Sub, PoolID: row.PoolID, AuthVersion: row.AuthVersion}, true)
	if err != nil {
		return nil, err
	}
	if !user.mayUseEmailCode() || user.Email != state.Code.Destination {
		return nil, workflowCodeError("ExpiredCodeException", "The account has changed since this code was sent; request a new code")
	}
	if _, err = tx.ExecContext(ctx, `UPDATE challenge_sessions SET used=1 WHERE session=?`, row.Session); err != nil {
		return nil, err
	}
	confirm := user.Status == "UNCONFIRMED"
	if err = s.proveAttribute(ctx, tx, user, config, "email", confirm); err != nil {
		return nil, err
	}
	if confirm {
		if _, err = tx.ExecContext(ctx, `DELETE FROM verification_codes WHERE sub=? AND purpose='signup'`, row.Sub); err != nil {
			return nil, err
		}
	}
	return user, tx.Commit()
}
