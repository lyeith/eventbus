package cognito

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	errUsernameExists            = errors.New("username already exists")
	errEmailAliasExists          = errors.New("email alias already exists")
	errUserDisabled              = errors.New("user is disabled")
	errPoolSignInConfigImmutable = errors.New("sign-in configuration cannot change after user creation")
)

// PoolSignInConfig selects username sign-in, verified-email aliases, or email
// sign-in with generated canonical usernames. Email modes are mutually exclusive.
type PoolSignInConfig struct {
	EmailAsUsername bool `json:"email_as_username"`
	EmailAlias      bool `json:"email_alias"`
	CaseSensitive   bool `json:"case_sensitive"`
}

func normalizeSignIn(value string, config PoolSignInConfig) string {
	if !config.CaseSensitive {
		return strings.ToLower(value)
	}
	return value
}

func (s *CognitoStore) GetPoolSignInConfig(ctx context.Context, poolID string) (PoolSignInConfig, error) {
	return readPoolSignInConfig(ctx, s.db, poolID)
}

func readPoolSignInConfig(ctx context.Context, db identityReader, poolID string) (PoolSignInConfig, error) {
	config := PoolSignInConfig{CaseSensitive: true}
	var raw string
	if err := db.QueryRowContext(ctx, `SELECT sign_in_config FROM pools WHERE id=?`, poolID).Scan(&raw); err != nil {
		return config, err
	}
	err := json.Unmarshal([]byte(raw), &config)
	return config, err
}

// SetPoolSignInConfig cannot change populated pools' identity rules. AWS fixes
// these rules at pool creation; fixture reapplication of the same rules is safe.
func (s *CognitoStore) SetPoolSignInConfig(ctx context.Context, poolID string, config PoolSignInConfig) error {
	if config.EmailAsUsername && config.EmailAlias {
		return errors.New("email username and email alias modes are mutually exclusive")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	previous, err := s.GetPoolSignInConfig(ctx, poolID)
	if err != nil {
		return err
	}
	if previous == config {
		return nil
	}
	raw, err := json.Marshal(config)
	if err != nil {
		return err
	}
	// Another WAL connection can create the first user after our read.
	// Only the UPDATE decides whether changing the rules is still legal.
	result, err := s.db.ExecContext(ctx, `UPDATE pools SET sign_in_config=? WHERE id=?
		AND NOT EXISTS (SELECT 1 FROM users WHERE pool_id=pools.id)`, string(raw), poolID)
	if err != nil {
		return err
	}
	if changed, err := result.RowsAffected(); err != nil || changed != 0 {
		return err
	}
	// The pool may have disappeared, or another writer applied these rules.
	current, err := s.GetPoolSignInConfig(ctx, poolID)
	if err != nil || current == config {
		return err
	}
	return errPoolSignInConfigImmutable
}

// migrateUserIdentity participates in bootstrap's transaction. Startup owns
// commit and rollback so identity repair cannot leave a partial schema behind.
func (s *CognitoStore) migrateUserIdentity(ctx context.Context, tx *sql.Tx) error {
	for _, statement := range []string{
		`UPDATE users SET username=email WHERE username=''`,
		`UPDATE users SET username_key=username WHERE username_key=''`,
		`UPDATE users SET updated_at=created_at WHERE updated_at=0`,
		`UPDATE users SET password_changed_at=created_at WHERE password_changed_at=0 AND password_hash!=''`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_users_pool_username ON users(pool_id,username_key)`,
	} {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("migrate user identity: %w", err)
		}
	}
	return nil
}

const byUsername = " FROM users WHERE pool_id=? AND username_key=?"

// emailOwner matches the address used to sign in. In an alias pool a
// pending address does not own the alias until it has been verified.
func (config PoolSignInConfig) emailOwner(email string) (string, string) {
	where := " FROM users WHERE pool_id=? AND email=?"
	if !config.CaseSensitive {
		// New rows use Go's Unicode lowercase mapping. NOCASE additionally
		// matches older rows whose stored ASCII case was not normalized.
		email = normalizeSignIn(email, config)
		where += " COLLATE NOCASE"
	}
	if config.EmailAlias {
		where += " AND EXISTS(SELECT 1 FROM user_attributes a WHERE a.sub=users.sub AND a.name='email_verified' AND a.value='true')"
	}
	return where, email
}

type identityReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// New accounts have no existing subject to exclude. An update may keep
// its own address, and reports alias conflicts even in email-username pools.
func (config PoolSignInConfig) checkEmail(ctx context.Context, db identityReader, poolID, existingSub, email string, verified bool) error {
	if !config.EmailAsUsername && !(config.EmailAlias && verified) {
		return nil
	}
	if existingSub != "" && email == "" {
		return nil
	}
	var taken bool
	where, email := config.emailOwner(email)
	err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1"+where+" AND sub<>?)", poolID, email, existingSub).Scan(&taken)
	if err != nil || !taken {
		return err
	}
	if config.EmailAsUsername && existingSub == "" {
		return errUsernameExists
	}
	return errEmailAliasExists
}

// This check can reject an account before deriving credentials. It never
// grants a name. At insertion the transaction repeats the email check and
// the unique (pool_id,username_key) index arbitrates canonical usernames.
func (config PoolSignInConfig) checkNewIdentity(ctx context.Context, db *sql.DB, poolID, username, email string, verified bool) error {
	if err := config.checkEmail(ctx, db, poolID, "", email, verified); err != nil {
		return err
	}
	if config.EmailAsUsername {
		return nil // the canonical username is a new subject
	}
	var taken bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1"+byUsername+")", poolID, username).Scan(&taken); err != nil {
		return err
	}
	if taken {
		return errUsernameExists
	}
	return nil
}

// LookupPoolUser resolves admin identifiers only within the requested pool.
func (s *CognitoStore) LookupPoolUser(ctx context.Context, poolID, identifier string) (*CognitoUser, error) {
	user, err := s.lookupPoolUser(ctx, poolID, identifier)
	if errors.Is(err, errAdminPoolMissing) {
		return nil, sql.ErrNoRows
	}
	return user, err
}

var errAdminPoolMissing = errors.New("user pool does not exist")

type identityUse uint8

const (
	signInName identityUse = iota
	adminName
	seedName
)

type identityLookup struct {
	use        identityUse
	identifier string
	seedEmail  string // fixtures can supply username and email separately
}

func (s *CognitoStore) lookupPoolUser(ctx context.Context, poolID, identifier string) (*CognitoUser, error) {
	user, _, err := s.resolveIdentity(ctx, poolID, identityLookup{use: adminName, identifier: identifier})
	return user, err
}

func (s *CognitoStore) resolveIdentity(ctx context.Context, poolID string, lookup identityLookup) (*CognitoUser, PoolSignInConfig, error) {
	var user *CognitoUser
	config, err := s.readIdentity(ctx, poolID, lookup, userColumns, func(row *sql.Row) error {
		var err error
		user, err = scanUserRow(row)
		return err
	})
	return user, config, err
}

// Name rules and matches must belong to the same pool incarnation. A caller
// chooses its projection but cannot carry a policy from an earlier snapshot.
func (s *CognitoStore) readIdentity(ctx context.Context, poolID string, lookup identityLookup, columns string, scan func(*sql.Row) error) (PoolSignInConfig, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return PoolSignInConfig{}, err
	}
	defer tx.Rollback()
	read := func(where, value string) error {
		return scan(tx.QueryRowContext(ctx, "SELECT "+columns+where, poolID, value))
	}
	// An exact subject is independent of pool naming rules. Legacy stores
	// may lack a foreign key, so still require a current parent.
	if lookup.use == adminName {
		if err := read(` FROM users WHERE pool_id=? AND sub=? AND EXISTS (SELECT 1 FROM pools WHERE id=users.pool_id)`, lookup.identifier); !errors.Is(err, sql.ErrNoRows) {
			return PoolSignInConfig{}, err
		}
	}
	config, err := readPoolSignInConfig(ctx, tx, poolID)
	// Seed may create a missing user but must not create in a missing pool.
	if errors.Is(err, sql.ErrNoRows) && lookup.use != signInName {
		return config, errAdminPoolMissing
	}
	if err != nil {
		return config, err
	}
	// Email-username login accepts only the email, never the generated name.
	if lookup.use != signInName || !config.EmailAsUsername {
		if err := read(byUsername, normalizeSignIn(lookup.identifier, config)); !errors.Is(err, sql.ErrNoRows) {
			return config, err
		}
	}
	// Fixture identity follows the canonical username, never an alias.
	if config.EmailAsUsername || (config.EmailAlias && lookup.use != seedName) {
		email := lookup.identifier
		if lookup.use == seedName {
			email = lookup.seedEmail
		}
		return config, read(config.emailOwner(email))
	}
	return config, sql.ErrNoRows
}

// ResolveSignInUser accepts exactly the configured sign-in attributes.
func (s *CognitoStore) ResolveSignInUser(ctx context.Context, poolID, login string) (*CognitoUser, error) {
	user, _, err := s.resolveIdentity(ctx, poolID, identityLookup{use: signInName, identifier: login})
	return user, err
}

// CreateUserIdentity stores the immutable username/sub and all initial
// attributes together with bcrypt and SRP credentials in one transaction.
func (s *CognitoStore) CreateUserIdentity(ctx context.Context, poolID, username, email, plaintext, status string, attributes map[string]string) (*CognitoUser, error) {
	if plaintext == "" {
		return nil, errors.New("password required")
	}
	return s.createUser(ctx, poolID, username, email, plaintext, status, attributes)
}

// CreatePasswordlessUser stores an account that no password matches. Its
// caller has established that the pool offers another way to sign in.
func (s *CognitoStore) CreatePasswordlessUser(ctx context.Context, poolID, username, email, status string, attributes map[string]string) (*CognitoUser, error) {
	return s.createUser(ctx, poolID, username, email, "", status, attributes)
}

func (s *CognitoStore) createUser(ctx context.Context, poolID, username, email, plaintext, status string, attributes map[string]string) (*CognitoUser, error) {
	if poolID == "" {
		return nil, errors.New("pool and username required")
	}
	pool, err := s.LookupPool(ctx, poolID)
	if err != nil {
		return nil, err
	}
	account, err := s.createInPool(ctx, pool, username, email, plaintext, status, attributes)
	if err != nil {
		return nil, err
	}
	return account.user, nil
}

type accountSnapshot struct {
	user       *CognitoUser
	attributes map[string]string
}

// createInPool commits against the exact settings used to admit the request.
// A generated password and an explicit password follow the same path. Only
// callers that have admitted passwordless creation may pass an empty one.
func (s *CognitoStore) createInPool(ctx context.Context, pool *CognitoPool, username, email, plaintext, status string, attributes map[string]string) (*accountSnapshot, error) {
	if pool.ID == "" || username == "" {
		return nil, errors.New("pool and username required")
	}
	if status != "CONFIRMED" && status != "FORCE_CHANGE_PASSWORD" && status != "UNCONFIRMED" {
		return nil, errors.New("unsupported user status")
	}
	poolID, config := pool.ID, pool.SignIn
	username = normalizeSignIn(username, config)
	email = normalizeSignIn(email, config)
	verified := attributes["email_verified"] == "true"
	if plaintext != "" {
		if err := config.checkNewIdentity(ctx, s.db, poolID, username, email, verified); err != nil {
			return nil, err
		}
	}
	sub := newULIDSub()
	if config.EmailAsUsername {
		username = sub
	}
	var write *credentialWrite
	var err error
	if plaintext == "" {
		write, err = s.beginAccountWrite(ctx, pool, credentialWrite{})
	} else {
		write, err = s.beginPasswordWrite(ctx, pool, username, plaintext)
	}
	if err != nil {
		return nil, err
	}
	defer write.close()
	tx := write.tx
	if err := config.checkEmail(ctx, tx, poolID, "", email, verified); err != nil {
		return nil, err
	}
	now := s.now().Unix()
	user, err := scanUserRow(tx.QueryRowContext(ctx, `INSERT INTO users(sub,pool_id,username,username_key,email,password_hash,status,created_at,updated_at,password_changed_at,srp_salt,srp_verifier)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING RETURNING `+userColumns, sub, poolID, username, username, email, write.hash, status, now, now, now, write.salt, write.verifier))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errUsernameExists
	}
	if err != nil {
		return nil, err
	}
	stored := make(map[string]string, len(attributes)+1)
	stored["sub"] = sub
	for name, value := range attributes {
		if name == "sub" {
			continue
		}
		if name == "email" {
			value = email
		}
		stored[name] = value
		if _, err = tx.ExecContext(ctx, `INSERT INTO user_attributes(sub,name,value) VALUES(?,?,?)`, sub, name, value); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return &accountSnapshot{user: user, attributes: stored}, nil
}

// An administrative reset changes status and revokes existing grants together.
// A self-service password change has no reset and preserves both.
type passwordReset struct {
	status     string
	invitation *resendInvitation
}

type resendInvitation struct {
	contacts []string
}

// Only RESEND needs a response profile. Read it before commit, so a missing
// destination rolls back the password change and delivery uses that revision.
func (s *CognitoStore) replaceUserPassword(ctx context.Context, pool *CognitoPool, user *CognitoUser, plaintext string, reset *passwordReset, expectedVersion *int64) (*accountSnapshot, error) {
	if user.PoolID != pool.ID {
		return nil, sql.ErrNoRows
	}
	status := user.Status
	if reset != nil {
		status = reset.status
	}
	if status != "CONFIRMED" && status != "FORCE_CHANGE_PASSWORD" {
		return nil, errors.New("unsupported user status")
	}
	write, err := s.beginPasswordWrite(ctx, pool, user.Username, plaintext)
	if err != nil {
		return nil, err
	}
	defer write.close()
	tx := write.tx
	revision := boolToInt(reset != nil)
	query := `UPDATE users SET password_hash=?,srp_salt=?,srp_verifier=?,status=?,updated_at=MAX(updated_at,?),password_changed_at=?,
	password_failures=0,password_locked_until=0,auth_version=auth_version+? WHERE sub=? AND pool_id=? AND username=?`
	now := s.now().Unix()
	arguments := []any{write.hash, write.salt, write.verifier, status, now, now, revision, user.Sub, user.PoolID, user.Username}
	if expectedVersion != nil {
		query += ` AND enabled=1 AND auth_version=?`
		arguments = append(arguments, *expectedVersion)
	}
	result, err := tx.ExecContext(ctx, query, arguments...)
	if err != nil {
		return nil, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if count == 0 {
		if expectedVersion != nil {
			return nil, errTokenRevoked
		}
		return nil, sql.ErrNoRows
	}

	if reset != nil {
		if _, err = tx.ExecContext(ctx, `DELETE FROM challenge_sessions WHERE sub=?`, user.Sub); err != nil {
			return nil, err
		}
	}
	var snapshot *accountSnapshot
	if reset != nil && reset.invitation != nil {
		current, err := scanUserRow(tx.QueryRowContext(ctx, "SELECT "+userColumns+" FROM users WHERE sub=?", user.Sub))
		if err != nil {
			return nil, err
		}
		attributes, err := readUserAttributes(ctx, tx, user.Sub)
		if err != nil {
			return nil, err
		}
		if err := checkInvitationContacts(reset.invitation.contacts, attributes); err != nil {
			return nil, err
		}
		snapshot = &accountSnapshot{user: current, attributes: attributes}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return snapshot, nil
}

func (s *CognitoStore) changePasswordBySub(ctx context.Context, sub, plaintext string, reset *passwordReset, expectedVersion *int64) error {
	user, err := s.LookupUserBySub(ctx, sub)
	if err != nil {
		return err
	}
	pool, err := s.LookupPool(ctx, user.PoolID)
	if err != nil {
		return err
	}
	_, err = s.replaceUserPassword(ctx, pool, user, plaintext, reset, expectedVersion)
	return err
}

// SetUserPassword is an administrative credential replacement that invalidates
// outstanding challenge sessions and previously issued emulator grants.
func (s *CognitoStore) SetUserPassword(ctx context.Context, sub, plaintext, status string) error {
	return s.changePasswordBySub(ctx, sub, plaintext, &passwordReset{status: status}, nil)
}

// ChangeUserPasswordPlaintext preserves grants during self-service changes.
func (s *CognitoStore) ChangeUserPasswordPlaintext(ctx context.Context, sub, plaintext string) error {
	return s.changePasswordBySub(ctx, sub, plaintext, nil, nil)
}

func (s *CognitoStore) SetUserEnabled(ctx context.Context, sub string, enabled bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current int
	if err = tx.QueryRowContext(ctx, `SELECT enabled FROM users WHERE sub=?`, sub).Scan(&current); err != nil {
		return err
	}
	if current == boolToInt(enabled) {
		return nil
	}
	revision := 0
	if !enabled {
		revision = 1
	}
	if _, err = tx.ExecContext(ctx, `UPDATE users SET enabled=?,updated_at=MAX(updated_at,?),auth_version=auth_version+? WHERE sub=?`, boolToInt(enabled), s.now().Unix(), revision, sub); err != nil {
		return err
	}
	if !enabled {
		if _, err = tx.ExecContext(ctx, `DELETE FROM challenge_sessions WHERE sub=?`, sub); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *CognitoStore) DeletePoolUser(ctx context.Context, poolID, identifier string) (bool, error) {
	user, err := s.LookupPoolUser(ctx, poolID, identifier)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `DELETE FROM challenge_sessions WHERE sub=?`, user.Sub); err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM users WHERE sub=? AND pool_id=?`, user.Sub, poolID)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return count != 0, nil
}

// User listing shares the authenticated store/pool-scoped cursor owner.
type UserListOptions struct {
	Filter          string
	Limit           int
	PaginationToken string
	AttributesToGet []string
}

// ListPoolUsers reads the directory and its attributes in one SQLite snapshot.
// The extra user detects the next page and contributes no attributes to this one.
func (s *CognitoStore) ListPoolUsers(ctx context.Context, poolID string, options UserListOptions) ([]listedUser, string, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, "", err
	}
	defer tx.Rollback()
	var generation string
	if err = tx.QueryRowContext(ctx, `SELECT inventory_generation FROM pools WHERE id=?`, poolID).Scan(&generation); err != nil {
		return nil, "", err
	}
	limit := options.Limit
	if limit < 0 || limit > 60 {
		return nil, "", &invalidUserListParameter{"Limit must be between 0 and 60"}
	}
	var operator, value string
	if options.Filter != "" {
		operator, value, err = parseEmailFilter(options.Filter)
		if err != nil {
			return nil, "", err
		}
	}
	attributes := options.AttributesToGet
	for _, name := range attributes {
		if !validListAttribute(name) {
			return nil, "", &invalidUserListParameter{"AttributesToGet names must contain 1 to 32 characters"}
		}
	}
	if len(attributes) == 0 {
		attributes = nil
	}
	queryBinding, err := listQuery(struct {
		Filter     string
		Attributes []string
	}{Filter: options.Filter, Attributes: attributes})
	if err != nil {
		return nil, "", err
	}
	cursor, err := s.beginList("ListUsers", poolID, generation, queryBinding, limit, options.PaginationToken, time.Hour)
	if err != nil {
		return nil, "", err
	}
	if limit == 0 {
		return []listedUser{}, "", nil
	}
	query := "SELECT " + profileColumns + " FROM users WHERE pool_id=? AND sub>?"
	args := []interface{}{poolID, cursor.After}
	switch operator {
	case "=":
		// Seek by the case-insensitive index. Retain the exact lower() check
		// because SQLite NOCASE stops at NUL in legacy fixture strings.
		query += ` AND email=? COLLATE NOCASE AND lower(email)=lower(?)`
		args = append(args, value, value)
	case "^=":
		query += ` AND substr(lower(email),1,length(?))=lower(?)`
		args = append(args, value, value)
	}
	query += ` ORDER BY sub LIMIT ?`
	args = append(args, limit+1)
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	users := make([]listedUser, 0, limit)
	values := make(map[string]string)
	for rows.Next() {
		if len(users) == limit {
			next, err := s.finishList(cursor, users[limit-1].Sub)
			return users, next, err
		}
		users = append(users, listedUser{})
		if _, err := users[len(users)-1].scan(rows, attributes, values); err != nil {
			return nil, "", err
		}
	}
	if err = rows.Err(); err != nil {
		return nil, "", err
	}
	return users, "", nil
}

// ConsumeChallengeSession rejects expired, replayed, disabled or superseded
// grants atomically; successful concurrent responses can consume only once.
func (s *CognitoStore) ConsumeChallengeSession(ctx context.Context, sessionID string) (bool, error) {
	result, err := s.db.ExecContext(ctx, `UPDATE challenge_sessions SET used=1 WHERE session=? AND used=0 AND expires_at>?
		AND (sub='' OR EXISTS(SELECT 1 FROM users WHERE users.sub=challenge_sessions.sub AND users.pool_id=challenge_sessions.pool_id
			AND users.enabled=1 AND users.auth_version=challenge_sessions.auth_version))`, sessionID, s.now().Unix())
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (s *CognitoStore) SetClientAuthConfig(ctx context.Context, clientID string, flows []string, sessionMinutes int) error {
	if sessionMinutes < 3 || sessionMinutes > 15 {
		return errors.New("AuthSessionValidity must be between 3 and 15")
	}
	var raw interface{}
	if flows != nil {
		encoded, err := json.Marshal(flows)
		if err != nil {
			return err
		}
		raw = string(encoded)
	}
	result, err := s.db.ExecContext(ctx, `UPDATE clients SET explicit_auth_flows=?,auth_session_validity=? WHERE id=?`, raw, sessionMinutes, clientID)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (s *CognitoStore) GetPoolRegion(ctx context.Context, poolID string) (string, error) {
	var region string
	err := s.db.QueryRowContext(ctx, `SELECT region FROM pools WHERE id=?`, poolID).Scan(&region)
	return region, err
}

// ChangeUserPasswordAtVersion rejects a proof made stale by a concurrent
// administrator reset or disable, while preserving valid current grants.
func (s *CognitoStore) ChangeUserPasswordAtVersion(ctx context.Context, sub, plaintext string, expectedVersion int64) error {
	return s.changePasswordBySub(ctx, sub, plaintext, nil, &expectedVersion)
}

// SetUserPasswordAtVersion completes a temporary-password challenge only while
// its authenticated user revision remains current and enabled.
func (s *CognitoStore) SetUserPasswordAtVersion(ctx context.Context, sub, plaintext, status string, expectedVersion int64) error {
	return s.changePasswordBySub(ctx, sub, plaintext, &passwordReset{status: status}, &expectedVersion)
}
