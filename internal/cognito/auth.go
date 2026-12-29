// Password authentication, refresh grants and access-token authorization.
package cognito

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/rs/zerolog/log"
)

const (
	authFlowUserPassword      = "USER_PASSWORD_AUTH"
	authFlowRefreshToken      = "REFRESH_TOKEN_AUTH"
	authFlowRefreshTokenAlias = "REFRESH_TOKEN"
	authFlowAdminNoSRP        = "ADMIN_NO_SRP_AUTH"
	authFlowAdminUserPassword = "ADMIN_USER_PASSWORD_AUTH"
	authFlowUserSRP           = "USER_SRP_AUTH"
	authFlowCustom            = "CUSTOM_AUTH"
	authFlowChoice            = "USER_AUTH"
)

// authorizeAccessToken adds current Cognito account and revocation checks to
// cryptographic JWT validation. Offline JWT validators deliberately do not
// consult account state and continue to accept otherwise valid signed tokens.
func (s *Handler) authorizeAccessToken(w http.ResponseWriter, r *http.Request, token, action string) (*CognitoUser, bool) {
	user, _, ok := s.checkedAccessToken(w, r, token, action)
	return user, ok
}

func (s *Handler) checkedAccessToken(w http.ResponseWriter, r *http.Request, token, action string) (*CognitoUser, map[string]interface{}, bool) {
	user, claims, err := s.verifyAccessGrant(r.Context(), token)
	switch {
	case err == nil:
		return user, claims, true
	case errors.Is(err, sql.ErrNoRows):
		cognitoJSONError(w, http.StatusBadRequest, "UserNotFoundException", "User does not exist")
	case errors.Is(err, errAccessTokenRefused):
		log.Debug().Err(err).Str("action", action).Msg("access token verification failed")
		cognitoJSONError(w, http.StatusBadRequest, "NotAuthorizedException", "Access Token has been revoked")
	default:
		authInternalError(w, err, action)
	}
	return nil, nil, false
}

// errAccessTokenRefused covers every invalid, foreign, stale or revoked access
// token. Callers map it to their protocol without classifying the cause.
var errAccessTokenRefused = errors.New("access token refused")

// verifyAccessGrant is the one access-token check for Cognito API operations
// and the userInfo endpoint: signature and expiry, then current account,
// grant revision, issuer and revocation state. A deleted account returns
// sql.ErrNoRows so API callers keep their UserNotFoundException.
func (s *Handler) verifyAccessGrant(ctx context.Context, token string) (*CognitoUser, jwt.MapClaims, error) {
	claims, err := VerifyAccessToken(ctx, s.cognito, s.issuerBase, token)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", errAccessTokenRefused, err)
	}
	sub, _ := claims["sub"].(string)
	user, err := s.cognito.LookupUserBySub(ctx, sub)
	if err != nil {
		return nil, nil, err
	}
	version, err := authVersionOf(claims)
	issuer, _ := claims["iss"].(string)
	if err != nil || !user.Enabled || version != user.AuthVersion || issuer != s.poolIssuer(user.PoolID) {
		return nil, nil, errAccessTokenRefused
	}
	authTime, _ := claims["auth_time"].(float64)
	originJTI, _ := claims["origin_jti"].(string)
	if err := s.cognito.checkNotRevoked(ctx, user, int64(authTime), originJTI); err != nil {
		if errors.Is(err, errTokenRevoked) {
			return nil, nil, errAccessTokenRefused
		}
		return nil, nil, err
	}
	return user, claims, nil
}

// poolIssuer is the token issuer and discovery identifier for a pool.
func (s *Handler) poolIssuer(poolID string) string {
	return strings.TrimRight(s.issuerBase, "/") + "/" + poolID
}

type initiateAuthRequest struct {
	AuthFlow       string            `json:"AuthFlow"`
	ClientID       string            `json:"ClientId"`
	AuthParameters map[string]string `json:"AuthParameters"`
}

func (s *Handler) handleInitiateAuth(w http.ResponseWriter, r *http.Request) {
	var req initiateAuthRequest
	if !readCognitoJSON(w, r, &req) {
		return
	}
	if !validateAuthInput(w, req) {
		return
	}
	if req.AuthFlow == authFlowAdminNoSRP || req.AuthFlow == authFlowAdminUserPassword {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", req.AuthFlow+" is only valid on AdminInitiateAuth")
		return
	}
	client, ok := s.authClient(w, r, req.ClientID, "")
	if ok {
		s.dispatchAuth(w, r, client, req, "InitiateAuth")
	}
}

// AdminInitiateAuth shares password/refresh execution with InitiateAuth; only
// the allowed entry-point flows and explicit pool binding differ.
func (s *Handler) handleAdminInitiateAuth(w http.ResponseWriter, r *http.Request) {
	var req adminInitiateAuthRequest
	if !readCognitoJSON(w, r, &req) {
		return
	}
	if req.UserPoolID == "" {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "UserPoolId is required")
		return
	}
	input := initiateAuthRequest{AuthFlow: req.AuthFlow, ClientID: req.ClientID, AuthParameters: req.AuthParameters}
	if !validateAuthInput(w, input) {
		return
	}
	if req.AuthFlow == authFlowUserPassword {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "USER_PASSWORD_AUTH is only valid on InitiateAuth")
		return
	}
	client, ok := s.authClient(w, r, req.ClientID, req.UserPoolID)
	if ok {
		s.dispatchAuth(w, r, client, input, "AdminInitiateAuth")
	}
}

func validateAuthInput(w http.ResponseWriter, req initiateAuthRequest) bool {
	for _, field := range []struct{ name, value string }{{"ClientId", req.ClientID}, {"AuthFlow", req.AuthFlow}} {
		if field.value == "" {
			cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", field.name+" is required")
			return false
		}
	}
	return true
}

func (s *Handler) authClient(w http.ResponseWriter, r *http.Request, clientID, poolID string) (*CognitoClient, bool) {
	if poolID != "" {
		exists, err := s.cognito.PoolExists(r.Context(), poolID)
		if err != nil {
			authInternalError(w, err, "pool lookup")
			return nil, false
		}
		if !exists {
			cognitoJSONError(w, http.StatusBadRequest, "ResourceNotFoundException", fmt.Sprintf("User pool %s does not exist", poolID))
			return nil, false
		}
	}
	client, err := s.cognito.LookupClient(r.Context(), clientID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			cognitoJSONError(w, http.StatusBadRequest, "ResourceNotFoundException", fmt.Sprintf("App client %s does not exist", clientID))
			return nil, false
		}
		authInternalError(w, err, "client lookup")
		return nil, false
	}
	if poolID != "" && client.PoolID != poolID {
		cognitoJSONError(w, http.StatusBadRequest, "ResourceNotFoundException", fmt.Sprintf("App client %s does not belong to pool %s", clientID, poolID))
		return nil, false
	}
	return client, true
}

func (s *Handler) dispatchAuth(w http.ResponseWriter, r *http.Request, client *CognitoClient, req initiateAuthRequest, action string) {
	if !clientAllowsAuthFlow(client, req.AuthFlow) {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "Auth flow not enabled for this client")
		return
	}
	switch req.AuthFlow {
	case authFlowUserPassword, authFlowAdminNoSRP, authFlowAdminUserPassword:
		s.handlePasswordAuth(w, r, client, req, action)
	case authFlowRefreshToken, authFlowRefreshTokenAlias:
		s.handleInitiateAuthRefreshToken(w, r, client, req)
	case authFlowCustom:
		s.handleCustomInitiateAuth(w, r, client, req.AuthParameters)
	case authFlowUserSRP:
		s.handleSRPInitiateAuth(w, r, client, req.AuthParameters)
	case authFlowChoice:
		s.handleChoiceAuth(w, r, client, req.AuthParameters, action)
	default:
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "Unsupported AuthFlow: "+req.AuthFlow)
	}
}

// A nil configuration preserves legacy fixture clients, except that nobody
// gets choice-based sign-in without asking for it. Explicit configuration
// admits only the AWS ALLOW_* flows the app client enables.
func clientAllowsAuthFlow(client *CognitoClient, flow string) bool {
	if client.ExplicitAuthFlows == nil {
		return flow != authFlowChoice
	}
	var permission string
	switch flow {
	case authFlowUserPassword:
		permission = "ALLOW_USER_PASSWORD_AUTH"
	case authFlowAdminNoSRP, authFlowAdminUserPassword:
		permission = "ALLOW_ADMIN_USER_PASSWORD_AUTH"
	case authFlowRefreshToken, authFlowRefreshTokenAlias:
		permission = "ALLOW_REFRESH_TOKEN_AUTH"
	case authFlowUserSRP:
		permission = "ALLOW_USER_SRP_AUTH"
	case authFlowCustom:
		permission = "ALLOW_CUSTOM_AUTH"
	case authFlowChoice:
		permission = "ALLOW_USER_AUTH"
	default:
		return false
	}
	for _, enabled := range client.ExplicitAuthFlows {
		if enabled == permission || enabled == flow ||
			(permission == "ALLOW_ADMIN_USER_PASSWORD_AUTH" && enabled == authFlowAdminNoSRP) ||
			(permission == "ALLOW_CUSTOM_AUTH" && enabled == "CUSTOM_AUTH_FLOW_ONLY") {
			return true
		}
	}
	return false
}

func (s *Handler) handlePasswordAuth(w http.ResponseWriter, r *http.Request, client *CognitoClient, req initiateAuthRequest, action string) {
	login, password := req.AuthParameters["USERNAME"], req.AuthParameters["PASSWORD"]
	if login == "" || password == "" {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "USERNAME and PASSWORD are required for "+req.AuthFlow)
		return
	}
	if err := verifySecretHash(client.Secret, login, client.ID, req.AuthParameters["SECRET_HASH"]); err != nil {
		cognitoJSONError(w, http.StatusBadRequest, "NotAuthorizedException", "Incorrect username or password.")
		return
	}
	user, next, failure, err := s.verifyPasswordSignIn(r.Context(), client, login, password)
	if err != nil {
		authInternalError(w, err, action)
		return
	}
	if failure != nil {
		writeAuthFlowError(w, failure)
		return
	}
	switch next {
	case passwordSignInNewPassword:
		s.issueNewPasswordChallenge(w, r, client, user)
	case passwordSignInMFA:
		s.issueMFAStateChallenge(w, r, client, user, nil)
	default:
		s.writeAuthenticated(w, r, client, user, completedFactors(factorPassword), action)
	}
}

// passwordSignInStep is what a verified password permits next.
type passwordSignInStep int

const (
	passwordSignInComplete passwordSignInStep = iota
	passwordSignInNewPassword
	passwordSignInMFA
)

// verifyPasswordSignIn is the one plaintext-password and account-state check
// shared by the password API flows and managed login. Refusals carry Cognito's
// API error code and message; the returned error is an internal failure.
func (s *Handler) verifyPasswordSignIn(ctx context.Context, client *CognitoClient, login, password string) (*CognitoUser, passwordSignInStep, *authFlowError, error) {
	user, err := s.workflowUser(ctx, client, login)
	switch {
	case errors.Is(err, errUserHidden):
		return nil, 0, &authFlowError{"NotAuthorizedException", "Incorrect username or password."}, nil
	case errors.Is(err, sql.ErrNoRows):
		return nil, 0, &authFlowError{"UserNotFoundException", fmt.Sprintf("User %q does not exist", login)}, nil
	case errors.Is(err, errUserDisabled):
		return nil, 0, &authFlowError{"NotAuthorizedException", "User is disabled."}, nil
	case err != nil:
		return nil, 0, nil, err
	}
	if !s.cognito.passwordMatches(user, password) {
		return nil, 0, &authFlowError{"NotAuthorizedException", "Incorrect username or password."}, nil
	}
	switch user.Status {
	case "UNCONFIRMED":
		return nil, 0, &authFlowError{"UserNotConfirmedException", "User is not confirmed."}, nil
	case "RESET_REQUIRED":
		return nil, 0, &authFlowError{"PasswordResetRequiredException", "Password reset required for the user"}, nil
	case "FORCE_CHANGE_PASSWORD":
		expired, err := s.temporaryPasswordExpired(ctx, user)
		if err != nil {
			return nil, 0, nil, err
		}
		if expired {
			return nil, 0, &authFlowError{"NotAuthorizedException", "Temporary password has expired and must be reset by an administrator."}, nil
		}
		return user, passwordSignInNewPassword, nil, nil
	}
	if user.MFAEnabled {
		return user, passwordSignInMFA, nil, nil
	}
	return user, passwordSignInComplete, nil, nil
}

// Password and SRP flows use the same temporary-password lifetime after
// checking their password proof. Zero policy validity uses AWS's seven days.
func (s *Handler) temporaryPasswordExpired(ctx context.Context, user *CognitoUser) (bool, error) {
	if user.Status != "FORCE_CHANGE_PASSWORD" || user.PasswordChangedAt <= 0 {
		return false, nil
	}
	policy, err := loadPoolPasswordPolicy(ctx, s.cognito, user.PoolID)
	if err != nil {
		return false, err
	}
	return temporaryPasswordExpiredAt(user, policy, s.cognito.now()), nil
}

func temporaryPasswordExpiredAt(user *CognitoUser, policy *PasswordPolicy, now time.Time) bool {
	if user.Status != "FORCE_CHANGE_PASSWORD" || user.PasswordChangedAt <= 0 {
		return false
	}
	validityDays := 7
	if policy != nil && policy.TemporaryPasswordValidityDays > 0 {
		validityDays = policy.TemporaryPasswordValidityDays
	}
	return !now.Before(time.Unix(user.PasswordChangedAt, 0).Add(time.Duration(validityDays) * 24 * time.Hour))
}

// Every completed password/challenge authentication binds its account version
// before minting. A reset or disable during proof verification cannot mint a
// fresh grant from an older account snapshot.
func (s *Handler) writeAuthenticated(w http.ResponseWriter, r *http.Request, client *CognitoClient, user *CognitoUser, amr []string, action string) {
	grant := tokenGrant{AuthTime: s.cognito.now(), OriginJTI: newJTI(), AMR: amr, AuthVersion: user.AuthVersion}
	s.writeTokenResult(w, r, client, user, grant, true, action)
}

// Password sign-in issues all three tokens. Refresh renews access and ID tokens
// using the original grant while leaving its refresh token unrotated.
func (s *Handler) writeTokenResult(w http.ResponseWriter, r *http.Request, client *CognitoClient, user *CognitoUser, grant tokenGrant, includeRefresh bool, action string) {
	tokens, err := s.mintTokens(r.Context(), client, user, grant, includeRefresh)
	if errors.Is(err, errAuthenticationInvalid) {
		cognitoJSONError(w, http.StatusBadRequest, "NotAuthorizedException", "Authentication is no longer valid")
		return
	}
	if err != nil {
		authInternalError(w, err, action)
		return
	}
	result := map[string]interface{}{"AccessToken": tokens.Access, "IdToken": tokens.ID, "ExpiresIn": tokens.ExpiresIn, "TokenType": "Bearer"}
	if tokens.Refresh != "" {
		result["RefreshToken"] = tokens.Refresh
	}
	cognitoJSONResponse(w, http.StatusOK, map[string]interface{}{"AuthenticationResult": result})
}

// tokenSet is one issuance. ID is empty when an OAuth grant omitted openid;
// Refresh is empty when the grant is renewed rather than created.
type tokenSet struct {
	Access, ID, Refresh string
	ExpiresIn           int
}

// errAuthenticationInvalid means the account or grant changed while tokens
// were being minted; no token from the attempt may be returned.
var errAuthenticationInvalid = errors.New("authentication is no longer valid")

// Load only public identity fields. The signed profile, client capabilities
// and attributes must agree even if the user edits their profile mid-login.
// Release the read transaction before any key generation or signing.
func (s *CognitoStore) readTokenProfile(ctx context.Context, client *CognitoClient, proof *CognitoUser, grant tokenGrant) (*tokenIssue, error) {
	if err := grant.valid(); err != nil {
		return nil, err
	}
	if client.PoolID != proof.PoolID || grant.AuthVersion != proof.AuthVersion {
		return nil, errAuthenticationInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	issue := &tokenIssue{sub: proof.Sub, grant: grant, client: client}
	err = tx.QueryRowContext(ctx, `SELECT username,email FROM users
		WHERE sub=? AND pool_id=? AND enabled=1 AND auth_version=?`, proof.Sub, proof.PoolID, proof.AuthVersion).Scan(&issue.username, &issue.email)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errAuthenticationInvalid
	}
	if err != nil {
		return nil, err
	}
	if grant.issuesIDToken() {
		attrs, err := readUserAttributes(ctx, tx, proof.Sub)
		if err != nil {
			return nil, err
		}
		if client.Native || client.ReadAttributes != nil {
			pool, err := readPool(ctx, tx, proof.PoolID)
			if err != nil {
				return nil, err
			}
			attrs = FilterClientReadAttributes(pool.SchemaAttributes, client.ReadAttributes, attrs)
		} else if issue.email != "" {
			attrs["email"] = issue.email
		}
		issue.attributes = attrs
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return issue, nil
}

func (s *Handler) prepareTokenIssue(ctx context.Context, client *CognitoClient, user *CognitoUser, grant tokenGrant) (*tokenIssue, error) {
	issue, err := s.cognito.readTokenProfile(ctx, client, user, grant)
	if err != nil {
		return nil, err
	}
	issue.key, err = s.cognito.ensureSigningKey(ctx, user.PoolID)
	if err != nil {
		return nil, fmt.Errorf("ensure signing key: %w", err)
	}
	issue.issuer = s.poolIssuer(user.PoolID)
	issue.issuedAt = s.cognito.now()
	return issue, nil
}

// mintTokens is the one token issuer for the API flows and the OAuth token
// endpoint. Every token uses the client's persisted lifetimes, and issuance
// re-checks the account revision and revocation after signing.
func (s *Handler) mintTokens(ctx context.Context, client *CognitoClient, user *CognitoUser, grant tokenGrant, includeRefresh bool) (tokenSet, error) {
	issue, err := s.prepareTokenIssue(ctx, client, user, grant)
	if err != nil {
		return tokenSet{}, err
	}
	accessTTL, idTTL, refreshTTL, err := s.clientTokenDurations(issue.client)
	if err != nil {
		return tokenSet{}, err
	}
	// Refresh inherits the original methods. Older clients never opted
	// into choice-based sign-in and retain their existing claim set.
	if includeRefresh && !clientAllowsAuthFlow(issue.client, authFlowChoice) {
		issue.grant.AMR = nil
	}
	tokens := tokenSet{ExpiresIn: int(accessTTL.Seconds())}
	if tokens.Access, err = issue.access(accessTTL); err != nil {
		return tokenSet{}, err
	}
	if grant.issuesIDToken() {
		if tokens.ID, err = issue.id(idTTL); err != nil {
			return tokenSet{}, err
		}
	}
	if includeRefresh {
		if tokens.Refresh, err = issue.refresh(refreshTTL); err != nil {
			return tokenSet{}, err
		}
	}
	if err := s.cognito.checkTokenIssue(ctx, issue); err != nil {
		return tokenSet{}, err
	}
	return tokens, nil
}

// Bind the result to the client that authenticated the request. Check the
// account, exact client configuration and grant at the same database instant,
// without reading another set of user credentials or decoding the client again.
func (s *CognitoStore) checkTokenIssue(ctx context.Context, issue *tokenIssue) error {
	grant := issue.grant
	match, args := issue.client.admission()
	args = append(args, issue.sub, grant.AuthVersion, grant.OriginJTI)
	var cutoff int64
	err := s.db.QueryRowContext(ctx, `SELECT u.tokens_revoked_before
		FROM users u JOIN clients c ON c.pool_id=u.pool_id
		WHERE `+match+` AND u.sub=? AND u.enabled=1 AND u.auth_version=?
		AND NOT EXISTS(SELECT 1 FROM revoked_refresh_tokens WHERE jti=?)`, args...).Scan(&cutoff)
	if errors.Is(err, sql.ErrNoRows) || revokedByCutoff(grant.AuthVersion, cutoff, grant.AuthTime.Unix()) {
		return errAuthenticationInvalid
	}
	return err
}

func (s *Handler) handleInitiateAuthRefreshToken(w http.ResponseWriter, r *http.Request, client *CognitoClient, req initiateAuthRequest) {
	refreshToken := req.AuthParameters["REFRESH_TOKEN"]
	if refreshToken == "" {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "REFRESH_TOKEN is required for "+req.AuthFlow)
		return
	}
	refuse := func() {
		cognitoJSONError(w, http.StatusBadRequest, "NotAuthorizedException", "Refresh Token has been revoked")
	}
	ctx := r.Context()
	user, grant, err := s.verifyRefreshGrant(ctx, client, refreshToken)
	if errors.Is(err, errRefreshTokenRefused) {
		log.Debug().Err(err).Msg("Refresh token verification failed")
		refuse()
		return
	}
	if err != nil {
		authInternalError(w, err, "refresh")
		return
	}
	config, err := s.cognito.GetPoolSignInConfig(ctx, client.PoolID)
	if err != nil {
		authInternalError(w, err, "refresh")
		return
	}
	secretUsername := user.Username
	if config.EmailAsUsername {
		secretUsername = user.Sub
	}
	if err := verifySecretHash(client.Secret, secretUsername, client.ID, req.AuthParameters["SECRET_HASH"]); err != nil {
		refuse()
		return
	}
	s.writeTokenResult(w, r, client, user, grant, false, "refresh")
}

// errRefreshTokenRefused covers every invalid, foreign, stale or revoked
// refresh token; callers report it without classifying the cause.
var errRefreshTokenRefused = errors.New("refresh token refused")

// verifyRefreshGrant is the one refresh-token check for REFRESH_TOKEN_AUTH and
// the token endpoint: signature, client binding, issuer, current account
// revision and revocation. Client authentication stays with each caller.
func (s *Handler) verifyRefreshGrant(ctx context.Context, client *CognitoClient, refreshToken string) (*CognitoUser, tokenGrant, error) {
	claims, err := VerifyRefreshToken(ctx, s.cognito, s.issuerBase, client.ID, refreshToken)
	if err != nil {
		return nil, tokenGrant{}, fmt.Errorf("%w: %v", errRefreshTokenRefused, err)
	}
	if issuer, _ := claims["iss"].(string); issuer != s.poolIssuer(client.PoolID) {
		return nil, tokenGrant{}, errRefreshTokenRefused
	}
	sub, _ := claims["sub"].(string)
	user, err := s.cognito.LookupUserBySub(ctx, sub)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, tokenGrant{}, errRefreshTokenRefused
	}
	if err != nil {
		return nil, tokenGrant{}, err
	}
	grant, err := grantOf(claims)
	if err != nil || !user.Enabled || user.PoolID != client.PoolID || grant.AuthVersion != user.AuthVersion {
		return nil, tokenGrant{}, errRefreshTokenRefused
	}
	if err := s.cognito.checkNotRevoked(ctx, user, grant.AuthTime.Unix(), grant.OriginJTI); err != nil {
		if errors.Is(err, errTokenRevoked) {
			return nil, tokenGrant{}, errRefreshTokenRefused
		}
		return nil, tokenGrant{}, err
	}
	return user, grant, nil
}

func authInternalError(w http.ResponseWriter, err error, action string) {
	log.Error().Err(err).Str("action", action).Msg("Cognito authentication failed")
	cognitoJSONError(w, http.StatusInternalServerError, "InternalErrorException", "Authentication failed due to an internal error")
}

// authorizeClientAccessToken retains the authenticated client for native
// attribute permissions. Administrator operations use their separate lookup.
func (s *Handler) authorizeClientAccessToken(w http.ResponseWriter, r *http.Request, token, action string) (*CognitoUser, *CognitoClient, bool) {
	user, claims, ok := s.checkedAccessToken(w, r, token, action)
	if !ok {
		return nil, nil, false
	}
	clientID, _ := claims["client_id"].(string)
	client, err := s.cognito.LookupClient(r.Context(), clientID)
	if err != nil || client.PoolID != user.PoolID {
		cognitoJSONError(w, 400, "NotAuthorizedException", "App client is no longer valid")
		return nil, nil, false
	}
	scope, _ := claims["scope"].(string)
	if client.Native && !scopeIncludes(scope, defaultAPIScope) {
		cognitoJSONError(w, 400, "NotAuthorizedException", "Access Token does not have required scopes")
		return nil, nil, false
	}
	return user, client, true
}
