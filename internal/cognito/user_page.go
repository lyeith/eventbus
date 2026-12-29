package cognito

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// Credentials never enter the directory view. The stable subject is
// returned only as an attribute.
type userFields struct {
	Sub                  string `json:"-"`
	Username             string
	Enabled              bool
	UserStatus           string
	UserCreateDate       float64
	UserLastModifiedDate float64
}

type listedUser struct {
	userFields
	Attributes []cognitoAttribute
}

type adminUserProfile struct {
	userFields
	UserAttributes      []cognitoAttribute
	UserMFASettingList  []string `json:",omitempty"`
	PreferredMfaSetting string   `json:",omitempty"`
}

func formatUserProfile(user *CognitoUser, attributes map[string]string) listedUser {
	return listedUser{
		userFields: userFields{
			Sub: user.Sub, Username: user.Username, Enabled: user.Enabled, UserStatus: user.Status,
			UserCreateDate: float64(user.CreatedAt), UserLastModifiedDate: float64(user.UpdatedAt),
		},
		Attributes: orderedAttributes(attributes),
	}
}

// One row per user, including profiles without any stored attributes.
// The sub comes from users, never from a mutable or legacy attribute.
const profileColumns = `sub,username,enabled,status,created_at,updated_at,mfa_enabled,
	(SELECT json_group_object(name,value) FROM user_attributes a WHERE a.sub=users.sub AND a.name!='sub')`

func (u *listedUser) scan(row interface{ Scan(...any) error }, names []string, attributes map[string]string) (bool, error) {
	var enabled, mfa int
	var raw []byte
	if err := row.Scan(&u.Sub, &u.Username, &enabled, &u.UserStatus, &u.UserCreateDate, &u.UserLastModifiedDate, &mfa, &raw); err != nil {
		return false, err
	}
	// orderedAttributes copies each pair, so only the decode map is reused.
	clear(attributes)
	if err := json.Unmarshal(raw, &attributes); err != nil {
		return false, err
	}
	attributes["sub"] = u.Sub
	if len(names) != 0 {
		selected := map[string]string{}
		for _, name := range names {
			value, exists := attributes[name]
			if !exists {
				return false, &invalidUserListParameter{"An attribute requested in AttributesToGet is missing from a returned user"}
			}
			selected[name] = value
		}
		attributes = selected
	}
	u.Attributes = orderedAttributes(attributes)
	u.Enabled = enabled != 0
	return mfa != 0, nil
}

func (s *CognitoStore) adminUserProfile(ctx context.Context, poolID, identifier string) (adminUserProfile, error) {
	var user listedUser
	var mfa bool
	lookup := identityLookup{use: adminName, identifier: identifier}
	_, err := s.readIdentity(ctx, poolID, lookup, profileColumns, func(row *sql.Row) error {
		var err error
		mfa, err = user.scan(row, nil, make(map[string]string))
		return err
	})
	if err != nil {
		return adminUserProfile{}, err
	}
	body := adminUserProfile{userFields: user.userFields, UserAttributes: user.Attributes}
	if mfa {
		body.UserMFASettingList = []string{"SOFTWARE_TOKEN_MFA"}
		body.PreferredMfaSetting = "SOFTWARE_TOKEN_MFA"
	}
	return body, nil
}

func validListAttribute(name string) bool {
	return name != "" && utf8.RuneCountInString(name) <= 32 && !strings.ContainsRune(name, 0)
}
