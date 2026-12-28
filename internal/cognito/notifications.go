package cognito

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// NotificationSink is the delivery boundary for Cognito-managed messages.
// The core accepts the sink's delivery result without prescribing files,
// SMTP, SES, or a process runner. The development harness supplies local capture.
type NotificationSink interface {
	Deliver(context.Context, Notification) error
}

type Notification struct {
	Operation         string    `json:"operation"`
	PoolID            string    `json:"pool_id"`
	ClientID          string    `json:"client_id,omitempty"`
	Username          string    `json:"username"`
	UserSub           string    `json:"user_sub"`
	Destination       string    `json:"destination"`
	DeliveryMedium    string    `json:"delivery_medium"`
	AttributeName     string    `json:"attribute_name"`
	Purpose           string    `json:"purpose"`
	Code              string    `json:"code,omitempty"`
	TemporaryPassword string    `json:"temporary_password,omitempty"`
	Timestamp         time.Time `json:"timestamp"`
}

type AccountRecoverySetting struct {
	RecoveryMechanisms []RecoveryMechanism `json:"RecoveryMechanisms"`
}
type RecoveryMechanism struct {
	Name     string `json:"Name"`
	Priority int    `json:"Priority"`
}
type AdminCreateUserConfig struct {
	AllowAdminCreateUserOnly  bool                   `json:"AllowAdminCreateUserOnly"`
	InviteMessageTemplate     *InviteMessageTemplate `json:"InviteMessageTemplate,omitempty"`
	UnusedAccountValidityDays *int                   `json:"UnusedAccountValidityDays,omitempty"`
}
type InviteMessageTemplate struct {
	EmailMessage string `json:"EmailMessage,omitempty"`
	EmailSubject string `json:"EmailSubject,omitempty"`
	SMSMessage   string `json:"SMSMessage,omitempty"`
}

// NormalizePoolWorkflowConfig rejects unsupported selections before mutation.
// Verification and recovery support email/SMS codes captured by the sink.
func NormalizePoolWorkflowConfig(auto []string, recovery *AccountRecoverySetting, admin *AdminCreateUserConfig) error {
	seen := map[string]bool{}
	for _, attribute := range auto {
		if attribute != "email" && attribute != "phone_number" {
			return fmt.Errorf("unsupported AutoVerifiedAttributes value %q", attribute)
		}
		if seen[attribute] {
			return fmt.Errorf("duplicate AutoVerifiedAttributes value %q", attribute)
		}
		seen[attribute] = true
	}
	if recovery != nil {
		if len(recovery.RecoveryMechanisms) < 1 || len(recovery.RecoveryMechanisms) > 2 {
			return errors.New("AccountRecoverySetting must contain one or two recovery mechanisms")
		}
		names, priorities := map[string]bool{}, map[int]bool{}
		for _, mechanism := range recovery.RecoveryMechanisms {
			if mechanism.Name != "verified_email" && mechanism.Name != "verified_phone_number" && mechanism.Name != "admin_only" {
				return fmt.Errorf("unsupported account recovery mechanism %q", mechanism.Name)
			}
			if mechanism.Priority < 1 || mechanism.Priority > 2 || priorities[mechanism.Priority] || names[mechanism.Name] {
				return errors.New("recovery names and priorities must be unique, with priorities between 1 and 2")
			}
			if mechanism.Name == "admin_only" && (len(recovery.RecoveryMechanisms) != 1 || mechanism.Priority != 1) {
				return errors.New("admin_only must be the sole recovery mechanism at priority 1")
			}
			names[mechanism.Name], priorities[mechanism.Priority] = true, true
		}
	}
	if admin != nil {
		if template := admin.InviteMessageTemplate; template != nil && (template.EmailMessage != "" || template.EmailSubject != "" || template.SMSMessage != "") {
			return errors.New("custom InviteMessageTemplate is not supported")
		}
		if admin.UnusedAccountValidityDays != nil && *admin.UnusedAccountValidityDays != 7 {
			return errors.New("UnusedAccountValidityDays is deprecated; use PasswordPolicy.TemporaryPasswordValidityDays")
		}
	}
	return nil
}

type codeDeliveryDetails struct {
	Destination    string `json:"Destination"`
	DeliveryMedium string `json:"DeliveryMedium"`
	AttributeName  string `json:"AttributeName"`
}

func deliveryDetails(attribute, destination string) codeDeliveryDetails {
	medium, masked := "EMAIL", "***"
	if attribute == "phone_number" {
		medium = "SMS"
		if runes := []rune(destination); len(runes) > 4 {
			masked += string(runes[len(runes)-4:])
		}
	} else if local, domain, ok := strings.Cut(destination, "@"); ok {
		if runes := []rune(local); len(runes) != 0 {
			masked = string(runes[0]) + "***"
		}
		masked += "@"
		if runes := []rune(domain); len(runes) != 0 {
			masked += string(runes[0]) + "***"
		} else {
			masked += "***"
		}
	}
	return codeDeliveryDetails{masked, medium, attribute}
}

// invitationContacts resolves the wire selection once, including its order.
// SUPPRESS still validates the request but requires no destination.
func invitationContacts(mediums []string) ([]string, error) {
	if len(mediums) == 0 {
		return []string{"phone_number"}, nil
	}
	var contacts []string
	for _, medium := range mediums {
		var attribute string
		switch medium {
		case "EMAIL":
			attribute = "email"
		case "SMS":
			attribute = "phone_number"
		default:
			return nil, workflowCodeError("InvalidParameterException", "DesiredDeliveryMediums supports only EMAIL or SMS")
		}
		if slices.Contains(contacts, attribute) {
			return nil, workflowCodeError("InvalidParameterException", "DesiredDeliveryMediums must not contain duplicates")
		}
		contacts = append(contacts, attribute)
	}
	return contacts, nil
}

func checkInvitationContacts(contacts []string, attributes map[string]string) error {
	for _, attribute := range contacts {
		if attributes[attribute] == "" {
			return workflowCodeError("InvalidParameterException", "Missing "+attribute+" for invitation delivery")
		}
	}
	return nil
}

func (s *Handler) checkInvitation(poolID string, contacts []string, attributes map[string]string) error {
	if err := checkInvitationContacts(contacts, attributes); err != nil {
		return err
	}
	for _, attribute := range contacts {
		if s.notifications == nil && !s.customSender(poolID, attribute) {
			return workflowCodeError("CodeDeliveryFailureException", "Invitation notification capture failed")
		}
	}
	return nil
}

// messageKind is one of the messages Cognito sends by itself. Its source is
// the custom email sender's trigger source; Cognito passes the caller's
// ClientMetadata on for three of them.
// https://docs.aws.amazon.com/cognito/latest/developerguide/user-pool-lambda-custom-email-sender.html
type messageKind struct {
	operation      string
	purpose        string
	source         string
	clientMetadata bool
}

var (
	signUpMessage               = messageKind{"SignUp", "signup", "CustomEmailSender_SignUp", true}
	resendMessage               = messageKind{"ResendConfirmationCode", "signup", "CustomEmailSender_ResendCode", false}
	recoveryMessage             = messageKind{"ForgotPassword", "recovery", "CustomEmailSender_ForgotPassword", true}
	invitationMessage           = messageKind{"AdminCreateUser", "invitation", "CustomEmailSender_AdminCreateUser", false}
	verifyAttributeMessage      = messageKind{"GetUserAttributeVerificationCode", "attribute", "CustomEmailSender_VerifyUserAttribute", false}
	updateAttributeMessage      = messageKind{"UpdateUserAttributes", "attribute", "CustomEmailSender_UpdateUserAttribute", false}
	adminUpdateAttributeMessage = messageKind{"AdminUpdateUserAttributes", "attribute", "CustomEmailSender_UpdateUserAttribute", false}
)

func signInMessage(operation string) messageKind {
	return messageKind{operation, "signin", "CustomEmailSender_Authentication", true}
}

// managedMessage is one message to one person: a code, or an invitation's
// temporary password.
type managedMessage struct {
	kind                    messageKind
	clientID                string
	user                    *CognitoUser
	attribute, destination  string
	code, temporaryPassword string
	metadata                map[string]string
}

// EmailSender runs a pool's custom email sender. Send returns once the
// handler is accepted: like Cognito, the caller never learns how it ended.
type EmailSender interface {
	Sends(poolID string) bool
	Send(poolID string, event map[string]any, secret string) error
}

func (s *Handler) customSender(poolID, attribute string) bool {
	return attribute == "email" && s.emailSender != nil && s.emailSender.Sends(poolID)
}

// prepareDelivery is the one owner of every message Cognito sends: codes for
// signing up, recovering, proving an attribute and signing in, and
// invitations. Finish synchronous capture before taking the store lock.
// Only the custom sender's nonblocking admission can run inside a transaction.
func (s *Handler) prepareDelivery(ctx context.Context, message managedMessage) (codeDeliveryDetails, func() error, error) {
	details := deliveryDetails(message.attribute, message.destination)
	purpose := "verification"
	if message.kind.purpose == "signin" || message.kind.purpose == "invitation" {
		purpose = message.kind.purpose
	}
	failure := workflowCodeError("CodeDeliveryFailureException", "Failed to deliver "+purpose+" message")
	if s.customSender(message.user.PoolID, message.attribute) {
		event, secret, err := s.customEmail(ctx, message)
		if err != nil {
			return details, nil, err
		}
		return details, func() error {
			if s.emailSender.Send(message.user.PoolID, event, secret) != nil {
				return failure
			}
			return nil
		}, nil
	}
	if s.notifications != nil {
		notification := Notification{Operation: message.kind.operation, PoolID: message.user.PoolID, ClientID: message.clientID,
			Username: message.user.Username, UserSub: message.user.Sub, Destination: message.destination, DeliveryMedium: details.DeliveryMedium,
			AttributeName: message.attribute, Purpose: message.kind.verificationPurpose(message.attribute), Code: message.code, TemporaryPassword: message.temporaryPassword, Timestamp: s.cognito.now().UTC()}
		if s.notifications.Deliver(ctx, notification) == nil {
			return details, nil, nil
		}
	}
	return details, nil, failure
}

func (s *Handler) deliver(ctx context.Context, message managedMessage) (codeDeliveryDetails, error) {
	details, send, err := s.prepareDelivery(ctx, message)
	if err != nil || send == nil {
		return details, err
	}
	return details, send()
}

// verificationPurpose keys a stored code. Each attribute has its own.
func (kind messageKind) verificationPurpose(attribute string) string {
	if kind.purpose == "attribute" {
		return "attribute:" + attribute
	}
	return kind.purpose
}

// customEmail is the sender's event and the secret to encrypt into it.
func (s *Handler) customEmail(ctx context.Context, message managedMessage) (map[string]any, string, error) {
	request := map[string]any{"type": "customEmailSenderRequestV1"}
	if message.kind.clientMetadata {
		request["clientMetadata"] = message.metadata
	}
	// An attribute update can leave the caller's user snapshot with the
	// previous address. Send to the destination bound to this code.
	recipient := *message.user
	recipient.Email = message.destination
	event, err := s.triggerEvent(ctx, message.clientID, &recipient, message.kind.source, request)
	if message.temporaryPassword != "" {
		// Cognito escapes these in a temporary password, and only there:
		// https://docs.aws.amazon.com/cognito/latest/developerguide/user-pool-lambda-custom-sender-triggers.html
		return event, strings.NewReplacer("<", "&lt;", ">", "&gt;").Replace(message.temporaryPassword), err
	}
	return event, message.code, err
}

// Use the stored response snapshot: the pool can normalize addresses, and
// RESEND uses the existing account's contacts, never the request's.
func (s *Handler) deliverInvitation(ctx context.Context, user *CognitoUser, password string, contacts []string, stored map[string]string) error {
	if err := checkInvitationContacts(contacts, stored); err != nil {
		return err
	}
	for _, attribute := range contacts {
		_, err := s.deliver(ctx, managedMessage{kind: invitationMessage, user: user,
			attribute: attribute, destination: stored[attribute], temporaryPassword: password})
		if err != nil {
			return err
		}
	}
	return nil
}
