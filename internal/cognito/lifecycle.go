package cognito

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/rs/zerolog/log"
)

func validAdminIdentifier(w http.ResponseWriter, poolID, username string) bool {
	if poolID == "" || username == "" {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "UserPoolId and Username are required")
		return false
	}
	return true
}

func adminLookupError(w http.ResponseWriter, poolID, action string, err error) {
	switch {
	case errors.Is(err, errAdminPoolMissing):
		cognitoJSONError(w, http.StatusBadRequest, "ResourceNotFoundException", "User pool "+poolID+" does not exist")
	case errors.Is(err, sql.ErrNoRows):
		cognitoJSONError(w, http.StatusBadRequest, "UserNotFoundException", "User does not exist")
	default:
		log.Error().Err(err).Str("action", action).Msg("LookupPoolUser failed")
		cognitoJSONError(w, http.StatusInternalServerError, "InternalErrorException", err.Error())
	}
}

func (s *Handler) lookupAdminUser(w http.ResponseWriter, r *http.Request, poolID, username, action string) (*CognitoUser, bool) {
	if !validAdminIdentifier(w, poolID, username) {
		return nil, false
	}
	user, err := s.cognito.lookupPoolUser(r.Context(), poolID, username)
	if err != nil {
		adminLookupError(w, poolID, action, err)
		return nil, false
	}
	return user, true
}

func (s *Handler) handleAdminGetUser(w http.ResponseWriter, r *http.Request) {
	var req adminDeleteUserRequest
	if !readCognitoJSON(w, r, &req) || !validAdminIdentifier(w, req.UserPoolID, req.Username) {
		return
	}
	body, err := s.cognito.adminUserProfile(r.Context(), req.UserPoolID, req.Username)
	if err != nil {
		adminLookupError(w, req.UserPoolID, "AdminGetUser", err)
		return
	}
	cognitoJSONResponse(w, http.StatusOK, body)
}

type adminSetUserPasswordRequest struct {
	UserPoolID string `json:"UserPoolId"`
	Username   string `json:"Username"`
	Password   string `json:"Password"`
	Permanent  bool   `json:"Permanent"`
}

func lifecyclePasswordValidation(password string, policy *PasswordPolicy) string {
	if password == "" || utf8.RuneCountInString(password) > 256 || strings.ContainsFunc(password, unicode.IsSpace) {
		return "Password must contain 1 to 256 non-whitespace characters"
	}
	if policy != nil {
		if violation := policy.CognitoViolation(password); violation != "" {
			return changePasswordPolicyPrefix + violation
		}
	}
	return ""
}

func (s *Handler) handleAdminSetUserPassword(w http.ResponseWriter, r *http.Request) {
	var req adminSetUserPasswordRequest
	if !readCognitoJSON(w, r, &req) {
		return
	}
	user, ok := s.lookupAdminUser(w, r, req.UserPoolID, req.Username, "AdminSetUserPassword")
	if !ok {
		return
	}
	pool, err := s.cognito.LookupPool(r.Context(), req.UserPoolID)
	if err != nil {
		cognitoJSONError(w, http.StatusInternalServerError, "InternalErrorException", err.Error())
		return
	}
	if message := lifecyclePasswordValidation(req.Password, pool.PasswordPolicy); message != "" {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidPasswordException", message)
		return
	}
	status := "FORCE_CHANGE_PASSWORD"
	if req.Permanent {
		status = "CONFIRMED"
	}
	if _, err = s.cognito.replaceUserPassword(r.Context(), pool, user, req.Password, &passwordReset{status: status}, nil); err != nil {
		writeWorkflowError(w, err)
		return
	}
	cognitoJSONResponse(w, http.StatusOK, map[string]interface{}{})
}

func (s *Handler) handleAdminDisableUser(w http.ResponseWriter, r *http.Request) {
	s.handleSetUserEnabled(w, r, false, "AdminDisableUser")
}
func (s *Handler) handleAdminEnableUser(w http.ResponseWriter, r *http.Request) {
	s.handleSetUserEnabled(w, r, true, "AdminEnableUser")
}
func (s *Handler) handleSetUserEnabled(w http.ResponseWriter, r *http.Request, enabled bool, action string) {
	var req adminDeleteUserRequest
	if !readCognitoJSON(w, r, &req) {
		return
	}
	user, ok := s.lookupAdminUser(w, r, req.UserPoolID, req.Username, action)
	if !ok {
		return
	}
	if err := s.cognito.SetUserEnabled(r.Context(), user.Sub, enabled); err != nil {
		cognitoJSONError(w, http.StatusInternalServerError, "InternalErrorException", err.Error())
		return
	}
	cognitoJSONResponse(w, http.StatusOK, map[string]interface{}{})
}

type listUsersRequest struct {
	UserPoolID      string   `json:"UserPoolId"`
	Filter          string   `json:"Filter"`
	Limit           *int     `json:"Limit"`
	PaginationToken string   `json:"PaginationToken"`
	AttributesToGet []string `json:"AttributesToGet"`
}

var emailFilterRE = regexp.MustCompile(`^\s*email\s*(\^=|=)\s*("(?:[^"\\]|\\.)*")\s*$`)

func parseEmailFilter(filter string) (string, string, error) {
	match := emailFilterRE.FindStringSubmatch(filter)
	if match == nil {
		return "", "", &invalidUserListParameter{"Only email equality (=) and prefix (^=) filters are supported"}
	}
	var value string
	if err := json.Unmarshal([]byte(match[2]), &value); err != nil {
		return "", "", &invalidUserListParameter{"Invalid quoted email filter"}
	}
	return match[1], value, nil
}

// Existing user-list validation uses the same native category as inventories.
type invalidUserListParameter = invalidListParameter

func (s *Handler) handleListUsers(w http.ResponseWriter, r *http.Request) {
	var req listUsersRequest
	if !readCognitoJSON(w, r, &req) {
		return
	}
	if req.UserPoolID == "" || utf8.RuneCountInString(req.Filter) > 256 {
		cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", "UserPoolId is required and Filter must be at most 256 characters")
		return
	}
	limit := 60
	if req.Limit != nil {
		limit = *req.Limit
	}
	users, token, err := s.cognito.ListPoolUsers(r.Context(), req.UserPoolID, UserListOptions{Filter: req.Filter, Limit: limit, PaginationToken: req.PaginationToken, AttributesToGet: req.AttributesToGet})
	if err != nil {
		var invalid *invalidUserListParameter
		if errors.As(err, &invalid) {
			cognitoJSONError(w, http.StatusBadRequest, "InvalidParameterException", err.Error())
		} else if errors.Is(err, sql.ErrNoRows) {
			cognitoJSONError(w, http.StatusBadRequest, "ResourceNotFoundException", "User pool does not exist")
		} else {
			cognitoJSONError(w, http.StatusInternalServerError, "InternalErrorException", err.Error())
		}
		return
	}

	cognitoJSONResponse(w, http.StatusOK, struct {
		Users           []listedUser
		PaginationToken string `json:",omitempty"`
	}{users, token})
}
