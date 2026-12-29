package cognito

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"strings"
)

// memoryPasswords belongs to one private SQLite connection with synthetic
// accounts. Only the store has the key. No row can select this verifier,
// and neither the key nor these records is written to a database file.
type memoryPasswords [32]byte

func newMemoryPasswords() *memoryPasswords {
	var key memoryPasswords
	rand.Read(key[:])
	return &key
}

func (key *memoryPasswords) tag(salt, password string) string {
	mac := hmac.New(sha256.New, key[:])
	mac.Write([]byte(salt))
	mac.Write([]byte{0})
	mac.Write([]byte(password))
	return base64.RawStdEncoding.EncodeToString(mac.Sum(nil))
}

func (key *memoryPasswords) hash(password string) (string, error) {
	salt := rand.Text()
	return salt + "." + key.tag(salt, password), nil
}

func (key *memoryPasswords) matches(hash, password string) bool {
	salt, tag, ok := strings.Cut(hash, ".")
	return ok && salt != "" && hmac.Equal([]byte(tag), []byte(key.tag(salt, password)))
}
