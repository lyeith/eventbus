// Package kms is the smallest AWS KMS that lets an application's own handler
// decrypt what an emulated service encrypted for it. It answers Decrypt and
// nothing else, and it writes the AWS Encryption SDK messages (message.go)
// whose data keys that operation unwraps.
//
// Key material is random and lives only in this process: a ciphertext cannot
// be decrypted after a restart, or by any other KMS. Any syntactically valid
// key ARN names a key; there is no key registry, policy or grant.
package kms

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"

	"github.com/lyeith/eventbus/internal/awsprotocol"
)

// AWS KMS accepts a ciphertext of at most 6144 bytes; the request also carries
// its base64 form, the encryption context and grant tokens.
const maxRequestBytes = 64 << 10

const symmetricDefault = "SYMMETRIC_DEFAULT"

var keyARN = regexp.MustCompile(`^arn:[a-z0-9-]+:kms:[a-z0-9-]+:[0-9]{12}:key/[A-Za-z0-9-]+$`)

// ValidateKeyARN accepts a key ARN. An Encryption SDK message names its key by
// key ARN, so an alias or a bare key ID cannot be used to encrypt here.
func ValidateKeyARN(arn string) error {
	if !keyARN.MatchString(arn) {
		return errors.New("must be a KMS key ARN, arn:aws:kms:<region>:<account>:key/<id>")
	}
	return nil
}

// Service holds one process's root key.
type Service struct{ root cipher.AEAD }

func New() *Service { return &Service{root: newGCM(randomBytes(32))} }

// wrapped is the plaintext inside a ciphertext blob: which key encrypted what.
type wrapped struct {
	KeyARN    string
	Plaintext []byte
}

// contextAAD is canonical because encoding/json sorts map keys.
func contextAAD(encryptionContext map[string]string) []byte {
	if len(encryptionContext) == 0 {
		return nil
	}
	encoded, _ := json.Marshal(encryptionContext) // strings always encode
	return encoded
}

func (s *Service) encrypt(arn string, plaintext []byte, encryptionContext map[string]string) []byte {
	body, _ := json.Marshal(wrapped{arn, plaintext}) // strings and bytes always encode
	nonce := randomBytes(s.root.NonceSize())
	return s.root.Seal(nonce, nonce, body, contextAAD(encryptionContext))
}

func (s *Service) decrypt(blob []byte, encryptionContext map[string]string) (*wrapped, bool) {
	size := s.root.NonceSize()
	if len(blob) < size {
		return nil, false
	}
	body, err := s.root.Open(nil, blob[:size], blob[size:], contextAAD(encryptionContext))
	if err != nil {
		return nil, false
	}
	var result wrapped
	return &result, json.Unmarshal(body, &result) == nil
}

type decryptRequest struct {
	CiphertextBlob      []byte
	EncryptionContext   map[string]string
	KeyID               string `json:"KeyId"`
	EncryptionAlgorithm string
	DryRun              bool
	Recipient           json.RawMessage
}

// ServeAction serves TrentService.Decrypt.
// https://docs.aws.amazon.com/kms/latest/APIReference/API_Decrypt.html
func (s *Service) ServeAction(w http.ResponseWriter, r *http.Request, action string) {
	refuse := func(code, message string) { awsprotocol.JSON11.Error(w, http.StatusBadRequest, code, message) }
	if action != "Decrypt" {
		refuse("UnsupportedOperationException", "The local KMS supports only Decrypt")
		return
	}
	body, err := awsprotocol.ReadBoundedBody(r.Body, r.ContentLength, maxRequestBytes)
	var request decryptRequest
	if err != nil || len(body) > maxRequestBytes || json.Unmarshal(body, &request) != nil {
		refuse("SerializationException", "Invalid Decrypt request")
		return
	}
	if request.DryRun || len(request.Recipient) != 0 || request.EncryptionAlgorithm != "" && request.EncryptionAlgorithm != symmetricDefault {
		refuse("ValidationException", "DryRun, Recipient and asymmetric algorithms are not supported by the local KMS")
		return
	}
	result, ok := s.decrypt(request.CiphertextBlob, request.EncryptionContext)
	if !ok {
		refuse("InvalidCiphertextException", "The ciphertext, or its encryption context, is not one this KMS produced")
		return
	}
	if request.KeyID != "" && request.KeyID != result.KeyARN && !strings.HasSuffix(result.KeyARN, ":key/"+request.KeyID) {
		refuse("IncorrectKeyException", "The key ID in the request does not identify the key that encrypted this ciphertext")
		return
	}
	awsprotocol.JSON11.Response(w, http.StatusOK, map[string]any{
		"KeyId": result.KeyARN, "Plaintext": result.Plaintext, "EncryptionAlgorithm": symmetricDefault,
	})
}

func newGCM(key []byte) cipher.AEAD {
	block, err := aes.NewCipher(key)
	if err != nil {
		panic(err) // every caller passes 32 bytes
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		panic(err)
	}
	return gcm
}

func randomBytes(size int) []byte {
	out := make([]byte, size)
	_, _ = rand.Read(out) // never fails since Go 1.24
	return out
}
