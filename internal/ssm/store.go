package ssm

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

var (
	errParameterAlreadyExists   = errors.New("ParameterAlreadyExists")
	errParameterNotFound        = errors.New("ParameterNotFound")
	errParameterVersionNotFound = errors.New("ParameterVersionNotFound")
	errHierarchyTypeMismatch    = errors.New("HierarchyTypeMismatchException")
	errInvalidNextToken         = errors.New("InvalidNextToken")
)

type SSMStore struct {
	parameters map[string]parameterHistory
	names      []string // raw names, sorted; updated with parameters under mu
	mu         sync.RWMutex
	sealer     cipher.AEAD
	cursorKey  [32]byte
}

type storedParameter struct {
	parameter   SSMParameter
	sealedValue []byte // plaintext is absent for SecureString
}

const retainedVersions = 100

// Versions are consecutive from 1. Grow only as a name is overwritten,
// then replace the oldest slot in place. The store lock protects all slots.
type parameterHistory struct {
	versions []storedParameter
	current  int
}

func versionSlot(version int64) int {
	return int((version - 1) % retainedVersions)
}

func (h *parameterHistory) add(value storedParameter) {
	h.current = versionSlot(value.parameter.Version)
	if len(h.versions) < retainedVersions {
		h.versions = append(h.versions, value)
	} else {
		h.versions[h.current] = value
	}
}

// Only nonempty histories are installed in the store.
func (h parameterHistory) latest() storedParameter {
	return h.versions[h.current]
}

func (h parameterHistory) selectVersion(version int64) (storedParameter, error) {
	if version == 0 {
		return h.latest(), nil
	}
	if version > 0 {
		slot := versionSlot(version)
		// A reused slot belongs to exactly one retained version.
		if slot < len(h.versions) && h.versions[slot].parameter.Version == version {
			return h.versions[slot], nil
		}
	}
	return storedParameter{}, errParameterVersionNotFound
}

type SSMParameter struct {
	Name             string
	Value            string
	Type             string
	Version          int64
	LastModifiedDate time.Time
	DataType         string
	Description      string
}

// NewSSMStore owns an ephemeral local sealing key. This models SecureString
// read choices without implementing or claiming AWS KMS key/policy behavior.
func NewSSMStore() *SSMStore {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		panic(err)
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		panic(err)
	}
	sealer, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		panic(err)
	}
	store := &SSMStore{parameters: make(map[string]parameterHistory), sealer: sealer}
	if _, err := rand.Read(store.cursorKey[:]); err != nil {
		panic(err)
	}
	return store
}

func (s *SSMStore) PutParameter(name, value, paramType string, overwrite bool) error {
	_, err := s.putParameterValue(SSMParameter{Name: name, Value: value, Type: paramType}, overwrite, nil)
	return err
}

// PutParameterValue returns a detached snapshot of the exact written version.
func (s *SSMStore) PutParameterValue(parameter SSMParameter, overwrite bool) (*SSMParameter, error) {
	result, err := s.putParameterValue(parameter, overwrite, &parameter.Description)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (s *SSMStore) putParameterValue(parameter SSMParameter, overwrite bool, description *string) (SSMParameter, error) {
	name, err := validateParameterName(parameter.Name)
	if err != nil {
		return SSMParameter{}, err
	}
	parameter.Name = name
	first, _, _ := strings.Cut(strings.TrimPrefix(name, "/"), "/")
	first = strings.ToLower(first)
	if strings.HasPrefix(first, "aws") || strings.HasPrefix(first, "ssm") {
		return SSMParameter{}, newParameterError("ValidationException", "Names cannot begin with aws or ssm")
	}
	if description != nil && utf8.RuneCountInString(*description) > 1024 {
		return SSMParameter{}, newParameterError("ValidationException", "Description can contain at most 1024 characters")
	}
	if len(parameter.Value) == 0 || len(parameter.Value) > 4096 {
		return SSMParameter{}, newParameterError("ValidationException", "Standard parameter Value must contain 1 to 4096 UTF-8 bytes")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	history, exists := s.parameters[name]
	if exists && !overwrite {
		return SSMParameter{}, errParameterAlreadyExists
	}
	var previous SSMParameter
	if exists {
		previous = history.latest().parameter
	}
	if parameter.Type == "" {
		parameter.Type = "String"
		if exists {
			parameter.Type = previous.Type
		}
	}
	switch parameter.Type {
	case "String", "StringList", "SecureString":
	default:
		return SSMParameter{}, newParameterError("UnsupportedParameterType", "Type must be String, StringList, or SecureString")
	}
	if exists && parameter.Type != previous.Type {
		return SSMParameter{}, errHierarchyTypeMismatch
	}
	if parameter.Type == "StringList" {
		parts := strings.Split(parameter.Value, ",")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
			if parts[i] == "" {
				return SSMParameter{}, newParameterError("ValidationException", "StringList items must be non-empty")
			}
		}
		parameter.Value = strings.Join(parts, ",")
	}
	if parameter.DataType == "" {
		parameter.DataType = "text"
	}
	if parameter.DataType != "text" {
		return SSMParameter{}, newParameterError("ValidationException", "Only the text DataType is supported")
	}
	if description != nil {
		parameter.Description = *description
	} else {
		parameter.Description = previous.Description
	}
	parameter.Version = previous.Version + 1
	parameter.LastModifiedDate = time.Now().UTC()
	stored := storedParameter{parameter: parameter}
	if parameter.Type == "SecureString" {
		stored.sealedValue = s.sealer.Seal(nil, nil, []byte(parameter.Value), parameterAAD(parameter))
		stored.parameter.Value = ""
	}
	history.add(stored)
	if !exists {
		index := sort.SearchStrings(s.names, name)
		s.names = slices.Insert(s.names, index, name)
	}
	s.parameters[name] = history
	return parameter, nil
}

// GetParameter retains the internal plaintext snapshot contract for fixtures.
func (s *SSMStore) GetParameter(name string) (*SSMParameter, error) {
	return s.GetParameterValue(name, 0, true)
}

func (s *SSMStore) GetParameterValue(name string, version int64, withDecryption bool) (*SSMParameter, error) {
	name, err := validateParameterName(name)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	history, exists := s.parameters[name]
	if !exists {
		return nil, errParameterNotFound
	}
	selected, err := history.selectVersion(version)
	if err != nil {
		return nil, err
	}
	return s.snapshot(selected, withDecryption)
}

func parameterAAD(parameter SSMParameter) []byte {
	return []byte(parameter.Name + "\x00" + strconv.FormatInt(parameter.Version, 10))
}

func (s *SSMStore) snapshot(stored storedParameter, withDecryption bool) (*SSMParameter, error) {
	result := stored.parameter
	if result.Type == "SecureString" {
		if withDecryption {
			value, err := s.sealer.Open(nil, nil, stored.sealedValue, parameterAAD(result))
			if err != nil {
				return nil, fmt.Errorf("open locally sealed parameter: %w", err)
			}
			result.Value = string(value)
		} else {
			result.Value = base64.StdEncoding.EncodeToString(stored.sealedValue)
		}
	}
	return &result, nil
}

// GetParametersByPath retains the internal recursive plaintext snapshot API.
// Native reads use listParametersByPath for recursive selection and pagination.
func (s *SSMStore) GetParametersByPath(path string) []*SSMParameter {
	path = fixturePath(path)
	s.mu.RLock()
	defer s.mu.RUnlock()
	names := s.pathNames(path, true, "", 0)
	result, err := s.latestSnapshots(names, true)
	if err != nil {
		panic(err) // Internal fixture invariant. Native reads report errors.
	}
	return result
}

// Hold the same read lock from name selection through the last snapshot.
func (s *SSMStore) latestSnapshots(names []string, withDecryption bool) ([]*SSMParameter, error) {
	result := make([]*SSMParameter, 0, len(names))
	for _, name := range names {
		parameter, err := s.snapshot(s.parameters[name].latest(), withDecryption)
		if err != nil {
			return nil, err
		}
		result = append(result, parameter)
	}
	return result, nil
}

type parameterNameRange struct {
	start, end int
	prefix     string
}

// pathNameRanges selects only the matching raw-name ranges. Bare and slash
// names share hierarchy semantics but retain their original lexical order.
// Callers hold mu for both the index and the associated stored versions.
func (s *SSMStore) pathNameRanges(path string) []parameterNameRange {
	if path == "/" {
		return []parameterNameRange{{start: 0, end: len(s.names)}}
	}
	if !strings.HasPrefix(path, "/") {
		return nil
	}
	prefix := path + "/"
	ranges := make([]parameterNameRange, 0, 2)
	for _, rawPrefix := range []string{prefix, strings.TrimPrefix(prefix, "/")} {
		// Only the first range may contain slash names. Invalid internal
		// double-slash paths must not accidentally match ordinary names.
		if rawPrefix != prefix && strings.HasPrefix(rawPrefix, "/") {
			continue
		}
		start := sort.SearchStrings(s.names, rawPrefix)
		end := start + sort.Search(len(s.names)-start, func(offset int) bool {
			return !strings.HasPrefix(s.names[start+offset], rawPrefix)
		})
		if start != end {
			ranges = append(ranges, parameterNameRange{start: start, end: end, prefix: rawPrefix})
		}
	}
	if len(ranges) == 2 && ranges[1].start < ranges[0].start {
		ranges[0], ranges[1] = ranges[1], ranges[0]
	}
	return ranges
}

// pathNames returns detached names after the cursor. A positive limit stops
// after the page and its lookahead; zero selects all names for the fixture API.
func (s *SSMStore) pathNames(path string, recursive bool, lastName string, limit int) []string {
	capacity := limit
	if capacity == 0 {
		capacity = 10
	}
	names := make([]string, 0, capacity)
	after := 0
	if lastName != "" {
		after = sort.Search(len(s.names), func(index int) bool { return s.names[index] > lastName })
	}
	for _, span := range s.pathNameRanges(path) {
		for index := max(span.start, after); index < span.end; {
			name := s.names[index]
			remainder := name[len(span.prefix):]
			if span.prefix == "" {
				remainder = strings.TrimPrefix(remainder, "/")
			}
			if !recursive {
				first, _, nested := strings.Cut(remainder, "/")
				if nested {
					// All descendants of this immediate child are contiguous.
					// Skip the subtree rather than revisiting it on every page.
					subtree := name[:len(name)-len(remainder)+len(first)+1]
					index += sort.Search(span.end-index, func(offset int) bool {
						return !strings.HasPrefix(s.names[index+offset], subtree)
					})
					continue
				}
			}
			names = append(names, name)
			if limit > 0 && len(names) == limit {
				return names
			}
			index++
		}
	}
	return names
}

type parameterCursor struct {
	Path           string `json:"path"`
	Recursive      bool   `json:"recursive"`
	WithDecryption bool   `json:"with_decryption"`
	LastName       string `json:"last_name"`
}

func (s *SSMStore) ListParametersByPath(path string, recursive, withDecryption bool, maxResults int, nextToken string) ([]*SSMParameter, string, error) {
	return s.listParametersByPath(fixturePath(path), recursive, withDecryption, maxResults, nextToken)
}

func (s *SSMStore) listParametersByPath(path string, recursive, withDecryption bool, maxResults int, nextToken string) ([]*SSMParameter, string, error) {
	if maxResults < 1 || maxResults > 10 {
		return nil, "", newParameterError("ValidationException", "MaxResults must be between 1 and 10")
	}
	cursor := parameterCursor{Path: path, Recursive: recursive, WithDecryption: withDecryption}
	if nextToken != "" {
		if len(nextToken) > 4096 {
			return nil, "", errInvalidNextToken
		}
		raw, err := base64.RawURLEncoding.Strict().DecodeString(nextToken)
		if err != nil || len(raw) <= sha256.Size {
			return nil, "", errInvalidNextToken
		}
		payload, signature := raw[:len(raw)-sha256.Size], raw[len(raw)-sha256.Size:]
		mac := hmac.New(sha256.New, s.cursorKey[:])
		mac.Write(payload)
		if !hmac.Equal(mac.Sum(nil), signature) {
			return nil, "", errInvalidNextToken
		}
		var previous parameterCursor
		if json.Unmarshal(payload, &previous) != nil || previous.Path != path || previous.Recursive != recursive || previous.WithDecryption != withDecryption || previous.LastName == "" {
			return nil, "", errInvalidNextToken
		}
		cursor.LastName = previous.LastName
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	names := s.pathNames(path, recursive, cursor.LastName, maxResults+1)
	end := min(maxResults, len(names))
	parameters, err := s.latestSnapshots(names[:end], withDecryption)
	if err != nil {
		return nil, "", err
	}
	token := ""
	if end < len(names) {
		cursor.LastName = names[end-1]
		payload, err := json.Marshal(cursor)
		if err != nil {
			return nil, "", err
		}
		mac := hmac.New(sha256.New, s.cursorKey[:])
		mac.Write(payload)
		token = base64.RawURLEncoding.EncodeToString(append(payload, mac.Sum(nil)...))
	}
	return parameters, token, nil
}

func (s *SSMStore) DeleteParameter(name string) {
	s.DeleteParameterIfExists(name)
}

func (s *SSMStore) DeleteParameterIfExists(name string) bool {
	return s.deleteParameter(name) == nil
}

func (s *SSMStore) deleteParameter(name string) error {
	name, err := validateParameterName(name)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.parameters[name]; !exists {
		return errParameterNotFound
	}
	delete(s.parameters, name)
	index := sort.SearchStrings(s.names, name)
	s.names = slices.Delete(s.names, index, index+1)
	return nil
}
