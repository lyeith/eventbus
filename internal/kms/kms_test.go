package kms

import (
	"bytes"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const testKey = "arn:aws:kms:us-east-1:000000000000:key/11111111-2222-3333-4444-555555555555"

func decrypt(t *testing.T, service *Service, request map[string]any) (int, map[string]any) {
	t.Helper()
	body, err := json.Marshal(request)
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	service.ServeAction(recorder, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body)), "Decrypt")
	var out map[string]any
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &out))
	return recorder.Code, out
}

// reader walks a message by the published field table, independently of the
// writer's helpers and constants.
type reader struct {
	t    *testing.T
	rest []byte
}

func (r *reader) take(n int) []byte {
	r.t.Helper()
	require.GreaterOrEqual(r.t, len(r.rest), n)
	out := r.rest[:n]
	r.rest = r.rest[n:]
	return out
}
func (r *reader) sized() []byte { return r.take(int(binary.BigEndian.Uint16(r.take(2)))) }

func TestMessageFollowsThePublishedFormat(t *testing.T) {
	service := New()
	for _, secret := range []string{"012345", "", "Tmp&lt;Pass1!", strings.Repeat("x", 4096)} {
		message, err := service.EncryptMessage(testKey, []byte(secret), map[string]string{"userpool-id": "us-east-1_a"})
		require.NoError(t, err)
		require.NotContains(t, string(message), "012345")
		r := &reader{t, message}
		require.Equal(t, []byte{1, 0x80, 0x01, 0x78}, r.take(4))
		id := r.take(16)
		context := &reader{t, r.sized()}
		require.Equal(t, []byte{0, 1}, context.take(2))
		require.Equal(t, "userpool-id", string(context.sized()))
		require.Equal(t, "us-east-1_a", string(context.sized()))
		require.Empty(t, context.rest)
		require.Equal(t, []byte{0, 1}, r.take(2))
		require.Equal(t, "aws-kms", string(r.sized()))
		require.Equal(t, testKey, string(r.sized()))
		wrappedKey := r.sized()
		require.Equal(t, []byte{2, 0, 0, 0, 0, 12, 0, 0, 0x10, 0}, r.take(10))
		header := message[:len(message)-len(r.rest)]

		status, body := decrypt(t, service, map[string]any{"CiphertextBlob": wrappedKey, "EncryptionContext": map[string]string{"userpool-id": "us-east-1_a"}, "KeyId": testKey})
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, testKey, body["KeyId"])
		var dataKey []byte
		require.NoError(t, json.Unmarshal([]byte(`"`+body["Plaintext"].(string)+`"`), &dataKey))
		derived, err := hkdf.Key(sha256.New, dataKey, nil, "\x01\x78"+string(id), 32)
		require.NoError(t, err)
		gcm := newGCM(derived)
		headerIV := r.take(12)
		_, err = gcm.Open(nil, headerIV, r.take(16), header)
		require.NoError(t, err, "header authentication")

		require.Equal(t, []byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 1}, r.take(8))
		iv := r.take(12)
		require.NotEqual(t, headerIV, iv)
		size := binary.BigEndian.Uint32(r.take(4))
		aad := string(id) + "AWSKMSEncryptionClient Final Frame" + "\x00\x00\x00\x01" + string(binary.BigEndian.AppendUint64(nil, uint64(size)))
		plaintext, err := gcm.Open(nil, iv, r.take(int(size)+16), []byte(aad))
		require.NoError(t, err)
		require.Equal(t, secret, string(plaintext))
		require.Empty(t, r.rest)
	}
	_, err := service.EncryptMessage(testKey, make([]byte, 4097), nil)
	require.Error(t, err)
	_, err = service.EncryptMessage("alias/mail", nil, nil)
	require.Error(t, err)
}

func TestDecryptRefusals(t *testing.T) {
	service := New()
	context := map[string]string{"userpool-id": "a"}
	blob := service.encrypt(testKey, []byte("key"), context)
	tampered := bytes.Clone(blob)
	tampered[len(tampered)-1] ^= 1
	for name, test := range map[string]struct {
		request map[string]any
		code    string
	}{
		"context":     {map[string]any{"CiphertextBlob": blob, "EncryptionContext": map[string]string{"userpool-id": "b"}}, "InvalidCiphertextException"},
		"no context":  {map[string]any{"CiphertextBlob": blob}, "InvalidCiphertextException"},
		"tampered":    {map[string]any{"CiphertextBlob": tampered, "EncryptionContext": context}, "InvalidCiphertextException"},
		"other root":  {map[string]any{"CiphertextBlob": New().encrypt(testKey, nil, context), "EncryptionContext": context}, "InvalidCiphertextException"},
		"empty":       {map[string]any{}, "InvalidCiphertextException"},
		"other key":   {map[string]any{"CiphertextBlob": blob, "EncryptionContext": context, "KeyId": strings.Replace(testKey, "1111", "9999", 1)}, "IncorrectKeyException"},
		"asymmetric":  {map[string]any{"CiphertextBlob": blob, "EncryptionAlgorithm": "RSAES_OAEP_SHA_1"}, "ValidationException"},
		"wrong shape": {map[string]any{"CiphertextBlob": 5}, "SerializationException"},
	} {
		status, body := decrypt(t, service, test.request)
		require.Equal(t, http.StatusBadRequest, status, name)
		require.Equal(t, test.code, body["__type"], name)
	}
	recorder := httptest.NewRecorder()
	service.ServeAction(recorder, httptest.NewRequest(http.MethodPost, "/", nil), "Encrypt")
	require.Contains(t, recorder.Body.String(), "UnsupportedOperationException")
}
