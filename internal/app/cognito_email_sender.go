package app

import (
	"encoding/base64"

	"github.com/lyeith/eventbus/internal/cognitotrigger"
	"github.com/lyeith/eventbus/internal/kms"
	"github.com/rs/zerolog/log"
)

// cognitoEmailSender is Cognito's delivery port for pools with a custom email
// sender. Cognito owns the event, the trigger runner owns the handler, and
// the local KMS owns the encryption of the secret between them.
type cognitoEmailSender struct {
	triggers *cognitotrigger.Runner
	keys     *kms.Service
}

// NewCognitoEmailSender composes the configured handlers with the KMS whose
// Decrypt operation they call. Embedded hosts and SDK suites use it too.
func NewCognitoEmailSender(triggers *cognitotrigger.Runner, keys *kms.Service) *cognitoEmailSender {
	return &cognitoEmailSender{triggers: triggers, keys: keys}
}

func (sender *cognitoEmailSender) Sends(poolID string) bool {
	_, ok := sender.triggers.EmailSenderKey(poolID)
	return ok
}

// Send encrypts the secret into the event's request.code and starts the
// handler. userpool-id is the encryption context AWS documents in the key
// policy for custom senders.
func (sender *cognitoEmailSender) Send(poolID string, event map[string]any, secret string) error {
	key, _ := sender.triggers.EmailSenderKey(poolID)
	message, err := sender.keys.EncryptMessage(key, []byte(secret), map[string]string{"userpool-id": poolID})
	if err != nil {
		return err
	}
	event["request"].(map[string]any)["code"] = base64.StdEncoding.EncodeToString(message)
	return sender.triggers.InvokeAsync(poolID, cognitotrigger.CustomEmailSender, event, func(err error) {
		log.Warn().Err(err).Str("pool", poolID).Msg("Cognito custom email sender failed; the message was not sent")
	})
}
