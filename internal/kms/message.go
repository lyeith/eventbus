package kms

import (
	"bytes"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"maps"
	"slices"
)

// The message follows the published AWS Encryption SDK format, version 1:
//
//	https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/message-format.html
//	https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/algorithms-reference.html
//	https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/body-aad-reference.html
//
// It uses algorithm suite 01 78: AES-256-GCM, HKDF with SHA-256, no signature
// and no key commitment. A reader therefore needs a commitment policy that
// allows decrypting messages without commitment, as Cognito's own sender
// example sets (REQUIRE_ENCRYPT_ALLOW_DECRYPT).
const (
	messageVersion  = 0x01
	messageType     = 0x80
	algorithmID     = 0x0178
	contentFramed   = 0x02
	frameLength     = 4096
	finalFrame      = 0xFFFFFFFF
	keyProvider     = "aws-kms"
	finalFrameLabel = "AWSKMSEncryptionClient Final Frame"
	messageIDBytes  = 16
	gcmNonceBytes   = 12
)

// EncryptMessage returns an Encryption SDK message whose one encrypted data
// key belongs to the named KMS key. The secrets sent here are codes and
// passwords, so the body is always a single final frame.
func (s *Service) EncryptMessage(arn string, plaintext []byte, encryptionContext map[string]string) ([]byte, error) {
	if err := ValidateKeyARN(arn); err != nil {
		return nil, err
	}
	if len(plaintext) > frameLength {
		return nil, errors.New("plaintext exceeds one frame")
	}
	encodedContext := encodeContext(encryptionContext)
	if len(encodedContext) > 0xFFFF {
		return nil, errors.New("encryption context is too long")
	}
	dataKey, messageID := randomBytes(32), randomBytes(messageIDBytes)
	encryptedKey := s.encrypt(arn, dataKey, encryptionContext)

	var header bytes.Buffer
	header.Write([]byte{messageVersion, messageType})
	put16(&header, algorithmID)
	header.Write(messageID)
	putSized(&header, encodedContext)
	put16(&header, 1) // encrypted data key count
	putSized(&header, []byte(keyProvider))
	putSized(&header, []byte(arn))
	putSized(&header, encryptedKey)
	header.WriteByte(contentFramed)
	put32(&header, 0) // reserved
	header.WriteByte(gcmNonceBytes)
	put32(&header, frameLength)

	info := binary.BigEndian.AppendUint16(nil, algorithmID)
	key, err := hkdf.Key(sha256.New, dataKey, nil, string(append(info, messageID...)), 32)
	if err != nil {
		return nil, err
	}
	gcm := newGCM(key)

	// The header tag authenticates everything written so far, under IV zero.
	// The frame's IV is its sequence number, so the two never coincide.
	message := bytes.NewBuffer(bytes.Clone(header.Bytes()))
	headerIV := make([]byte, gcmNonceBytes)
	message.Write(headerIV)
	message.Write(gcm.Seal(nil, headerIV, nil, header.Bytes()))

	const sequence = 1
	frameIV := binary.BigEndian.AppendUint32(make([]byte, gcmNonceBytes-4), sequence)
	aad := append(bytes.Clone(messageID), finalFrameLabel...)
	aad = binary.BigEndian.AppendUint32(aad, sequence)
	aad = binary.BigEndian.AppendUint64(aad, uint64(len(plaintext)))
	put32(message, finalFrame)
	put32(message, sequence)
	message.Write(frameIV)
	put32(message, uint32(len(plaintext)))
	message.Write(gcm.Seal(nil, frameIV, plaintext, aad))
	return message.Bytes(), nil
}

// encodeContext is the header's AAD: a pair count, then the pairs sorted by
// key. An empty context has no count either.
func encodeContext(encryptionContext map[string]string) []byte {
	if len(encryptionContext) == 0 {
		return nil
	}
	var out bytes.Buffer
	put16(&out, uint16(len(encryptionContext)))
	for _, name := range slices.Sorted(maps.Keys(encryptionContext)) {
		putSized(&out, []byte(name))
		putSized(&out, []byte(encryptionContext[name]))
	}
	return out.Bytes()
}

func put16(out *bytes.Buffer, value uint16) { out.Write(binary.BigEndian.AppendUint16(nil, value)) }
func put32(out *bytes.Buffer, value uint32) { out.Write(binary.BigEndian.AppendUint32(nil, value)) }
func putSized(out *bytes.Buffer, value []byte) {
	put16(out, uint16(len(value)))
	out.Write(value)
}
