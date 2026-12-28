package messaging

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/mail"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lyeith/eventbus/internal/registration"
)

// A topic handle exposes only immutable identity. Publication, control,
// replay and deletion all acquire the same registration.
type Topic struct {
	arn, name string
	entry     registration.Entry[Broker, topicState]
}

func (t *Topic) Name() string { return t.name }
func (t *Topic) ARN() string  { return t.arn }

func (b *Broker) lockTopic(handle *Topic) *topicState {
	if handle == nil {
		return nil
	}
	return handle.entry.Lock(b)
}

func (topic *topicState) unlock() { topic.entry.Unlock() }

func (b *Broker) lockSubscription(handle *Topic, arn string) (*topicState, int) {
	topic := b.lockTopic(handle)
	if topic != nil {
		for i, sub := range topic.Subscriptions {
			if sub.ARN == arn {
				return topic, i
			}
		}
		topic.unlock()
	}
	return nil, -1
}

func snsRequiresConfirmation(protocol string) bool {
	return isSNSHTTP(protocol) || protocol == "email" || protocol == "email-json"
}

type topicState struct {
	*Topic
	// Once installed, a subscription is immutable. Control operations
	// replace it so publications can retain the selected routes.
	Subscriptions        []*Subscription
	Attributes, Tags     map[string]string
	DataProtectionPolicy string
	sequence             uint64
	dedup                expiryMap[SNSPublishResult]
	archive              []snsArchivedPublication
	archiveBytes         int
	deletedSubscriptions map[string]*Subscription
}

type Subscription struct {
	ARN, TopicARN, Protocol, Endpoint string
	FilterPolicy                      *FilterPolicy
	Attributes                        map[string]string
	Pending                           bool
	Token                             string
	TokenExpires                      time.Time
	Paused                            bool
	httpThrottle                      *snsHTTPThrottle
}

func (b *Broker) CreateTopic(name string) *Topic {
	attrs := map[string]string{}
	if strings.HasSuffix(name, ".fifo") {
		attrs["FifoTopic"] = "true"
	}
	topic, _ := b.CreateTopicWithAttributes(name, attrs, nil, "")
	return topic
}

func (b *Broker) CreateTopicWithAttributes(name string, attributes, tags map[string]string, protection string) (*Topic, error) {
	if len(name) > 256 || !snsTopicName.MatchString(name) {
		return nil, snsInvalid("Invalid topic name")
	}
	fifo := strings.HasSuffix(name, ".fifo")
	if fifo != (attributes["FifoTopic"] == "true") {
		return nil, snsInvalid("FIFO topic names must end in .fifo and set FifoTopic=true")
	}
	defaults := b.topicDefaults(name)
	for key, value := range attributes {
		if err := validateSNSTopicAttribute(key, value, fifo, true); err != nil {
			return nil, err
		}
		defaults[key] = value
	}
	if err := validateSNSTags(tags); err != nil {
		return nil, err
	}
	if protection != "" {
		if fifo {
			return nil, snsInvalid("DataProtectionPolicy is supported only on standard topics")
		}
		if err := validateSNSProtectionPolicy(protection); err != nil {
			return nil, err
		}
	}
	arn := fmt.Sprintf("arn:aws:sns:%s:%s:%s", b.region, b.accountID, name)
	b.mu.Lock()
	defer b.mu.Unlock()
	if topic := b.topics[arn]; topic != nil {
		return topic, nil
	}
	topic := &Topic{arn: arn, name: name}
	state := &topicState{Topic: topic, Attributes: defaults, Tags: maps.Clone(tags), DataProtectionPolicy: protection}
	if state.Tags == nil {
		state.Tags = make(map[string]string)
	}
	topic.entry = registration.New(b, state)
	b.topics[arn] = topic
	return topic, nil
}

func (b *Broker) topicDefaults(name string) map[string]string {
	arn := fmt.Sprintf("arn:aws:sns:%s:%s:%s", b.region, b.accountID, name)
	policy, _ := json.Marshal(map[string]any{"Version": "2008-10-17", "Id": "__default_policy_ID", "Statement": []any{map[string]any{"Sid": "__default_statement_ID", "Effect": "Allow", "Principal": map[string]any{"AWS": "*"}, "Action": []string{"SNS:GetTopicAttributes", "SNS:SetTopicAttributes", "SNS:AddPermission", "SNS:RemovePermission", "SNS:DeleteTopic", "SNS:Subscribe", "SNS:ListSubscriptionsByTopic", "SNS:Publish"}, "Resource": arn, "Condition": map[string]any{"StringEquals": map[string]string{"AWS:SourceOwner": b.accountID}}}}})
	attrs := map[string]string{"DisplayName": "", "Policy": string(policy), "TracingConfig": "PassThrough", "SignatureVersion": "1", "MaximumMessageSize": "262144", "FifoTopic": "false"}
	if strings.HasSuffix(name, ".fifo") {
		attrs["FifoTopic"] = "true"
		attrs["ContentBasedDeduplication"] = "false"
		attrs["FifoThroughputScope"] = "Topic"
	}
	return attrs
}

func validateSNSTopicAttribute(name, value string, fifo, creating bool) error {
	switch name {
	case "FifoTopic":
		if !creating {
			return snsInvalid("FifoTopic cannot be changed")
		}
		if value != "true" && value != "false" {
			return snsInvalid("FifoTopic must be true or false")
		}
	case "DisplayName":
		if len(value) > 100 {
			return snsInvalid("DisplayName exceeds 100 bytes")
		}
	case "Policy":
		var object map[string]any
		if json.Unmarshal([]byte(value), &object) != nil || object == nil {
			return snsInvalid("Policy must be a JSON object")
		}
		if _, ok := object["Statement"]; !ok {
			return snsInvalid("Policy must contain Statement")
		}
	case "DeliveryPolicy":
		if _, _, err := effectiveSNSHTTPPolicy(value, "", false); err != nil {
			return err
		}
	case "TracingConfig":
		if fifo || value != "PassThrough" && value != "Active" {
			return snsInvalid("TracingConfig must be PassThrough or Active on a standard topic")
		}
	case "SignatureVersion":
		if value != "1" && value != "2" {
			return snsInvalid("SignatureVersion must be 1 or 2")
		}
	case "MaximumMessageSize":
		size, err := strconv.Atoi(value)
		if err != nil || size < 1024 || size > 1048576 {
			return snsInvalid("MaximumMessageSize must be 1024..1048576")
		}
	case "ContentBasedDeduplication":
		if !fifo || value != "true" && value != "false" {
			return snsInvalid("ContentBasedDeduplication requires FIFO and a boolean value")
		}
	case "FifoThroughputScope":
		if !fifo || value != "Topic" && value != "MessageGroup" {
			return snsInvalid("FifoThroughputScope must be Topic or MessageGroup for FIFO")
		}
	case "ArchivePolicy":
		if !fifo {
			return snsInvalid("ArchivePolicy requires a FIFO topic")
		}
		if _, err := snsArchiveRetention(value); err != nil {
			return err
		}
	case "KmsMasterKeyId":
		if value == "" {
			return snsInvalid("KmsMasterKeyId must not be empty")
		}
	default:
		prefixes := []string{"HTTP", "Firehose", "Lambda", "Application", "SQS"}
		allowed := false
		for _, prefix := range prefixes {
			if name == prefix+"SuccessFeedbackRoleArn" || name == prefix+"FailureFeedbackRoleArn" {
				allowed = true
				if value != "" && !strings.HasPrefix(value, "arn:") {
					return snsInvalid("Feedback role must be an ARN")
				}
			}
			if name == prefix+"SuccessFeedbackSampleRate" {
				allowed = true
				rate, err := strconv.Atoi(value)
				if err != nil || rate < 0 || rate > 100 {
					return snsInvalid("Feedback sample rate must be 0..100")
				}
			}
		}
		if !allowed {
			return snsInvalid("Invalid topic attribute: " + name)
		}
	}
	return nil
}

func validateSNSProtectionPolicy(value string) error {
	var policy map[string]any
	if len(value) > 30720 || json.Unmarshal([]byte(value), &policy) != nil || policy == nil {
		return snsInvalid("DataProtectionPolicy must be a JSON object of at most 30720 bytes")
	}
	if _, ok := policy["Statement"]; !ok {
		return snsInvalid("DataProtectionPolicy requires Statement")
	}
	return nil
}

func validateSNSTags(tags map[string]string) error {
	if len(tags) > 50 {
		return &snsError{400, "TagLimitExceeded", "Cannot add more than 50 tags to a topic"}
	}
	for key, value := range tags {
		if key == "" || len([]rune(key)) > 128 || len([]rune(value)) > 256 || strings.HasPrefix(strings.ToLower(key), "aws:") {
			return snsInvalid("Invalid tag key or value")
		}
	}
	return nil
}

func (b *Broker) GetTopic(arn string) *Topic {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.topics[arn]
}
func (b *Broker) ListTopics() []*Topic {
	b.mu.RLock()
	topics := make([]*Topic, 0, len(b.topics))
	for _, topic := range b.topics {
		topics = append(topics, topic)
	}
	b.mu.RUnlock()
	sort.Slice(topics, func(i, j int) bool { return topics[i].arn < topics[j].arn })
	return topics
}

// Deletion is idempotent. Check the selected topic's archive policy before
// releasing its name. Registry lookups never wait on a registration lock.
func (b *Broker) deleteTopic(handle *Topic) *snsError {
	topic := b.lockTopic(handle)
	if topic == nil {
		return nil
	}
	defer topic.unlock()
	if retention, _ := snsArchiveRetention(topic.Attributes["ArchivePolicy"]); retention > 0 {
		return &snsError{400, "InvalidState", "Disable ArchivePolicy before deleting an archived topic"}
	}
	topic.entry.Retire(&b.mu, func() { delete(b.topics, topic.arn) })
	return nil
}

func (b *Broker) topicAttributes(topic *topicState) map[string]string {
	attributes := maps.Clone(topic.Attributes)
	retention, _ := snsArchiveRetention(attributes["ArchivePolicy"])
	snsPruneArchive(topic, retention, time.Now())
	if len(topic.archive) > 0 {
		attributes["BeginningArchiveTime"] = topic.archive[0].PublishedAt.UTC().Format(time.RFC3339Nano)
	}
	confirmed, pending := 0, 0
	for _, subscription := range topic.Subscriptions {
		if subscription.Pending {
			pending++
		} else {
			confirmed++
		}
	}
	attributes["TopicArn"] = topic.arn
	attributes["Owner"] = b.accountID
	attributes["SubscriptionsConfirmed"] = strconv.Itoa(confirmed)
	attributes["SubscriptionsPending"] = strconv.Itoa(pending)
	attributes["SubscriptionsDeleted"] = "0"
	attributes["EffectiveDeliveryPolicy"] = snsHTTPTopicEffectiveJSON(attributes["DeliveryPolicy"])
	return attributes
}

var errSubscriptionAttributesDiffer = errors.New("subscription already exists with different attributes")

func (b *Broker) Subscribe(topicARN, protocol, endpoint string, filter *FilterPolicy) (*Subscription, error) {
	attributes := map[string]string{}
	if filter != nil {
		attributes["FilterPolicy"] = filter.JSON()
	}
	return b.subscribeSNS(topicARN, protocol, endpoint, attributes, "")
}

func (b *Broker) validateSNSSubscriptionEndpoint(protocol, endpoint string) error {
	switch protocol {
	case "firehose":
		return b.validateFirehoseEndpoint(endpoint)
	case "lambda":
		return b.validateLambdaEndpoint(endpoint)
	case "sqs":
		parts := strings.SplitN(endpoint, ":", 6)
		expected := protocol
		if len(parts) != 6 || parts[0] != "arn" || parts[2] != expected || parts[3] == "" || parts[4] == "" || parts[5] == "" {
			return snsInvalid("Invalid " + protocol + " endpoint ARN")
		}
	case "application":
		return b.validateSNSApplicationEndpoint(endpoint)
	case "sms":
		if !smsE164Pattern.MatchString(endpoint) {
			return snsInvalid("SMS endpoint must be an E.164 phone number")
		}
	case "http", "https":
		parsed, err := url.Parse(endpoint)
		if err != nil || parsed.Scheme != protocol || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
			return snsInvalid("Invalid HTTP/S endpoint")
		}
	case "email", "email-json":
		parsed, err := mail.ParseAddress(endpoint)
		if err != nil || parsed.Address != endpoint {
			return snsInvalid("Invalid email endpoint")
		}
	default:
		return snsInvalid("Invalid subscription protocol")
	}
	return nil
}

// SNS owns redrive policy validation. This checks immutable resource identity,
// without acquiring Broker/queue locks while a caller holds topic state locks.
func (b *Broker) validateSNSRedrivePolicy(topicARN, raw string) error {
	if raw == "" {
		return nil
	}
	var policy map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &policy) != nil || len(policy) != 1 {
		return snsInvalid("RedrivePolicy must contain only deadLetterTargetArn")
	}
	var arn string
	if json.Unmarshal(policy["deadLetterTargetArn"], &arn) != nil {
		return snsInvalid("RedrivePolicy requires a deadLetterTargetArn")
	}
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[1] != "aws" || parts[2] != "sqs" || parts[3] != b.region || parts[4] != b.accountID {
		return snsInvalid("SNS dead-letter queue must be in the subscription's account and region")
	}
	fifo := strings.HasSuffix(parts[5], ".fifo")
	name := strings.TrimSuffix(parts[5], ".fifo")
	if name == "" || len(parts[5]) > 80 || strings.Trim(name, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != "" {
		return snsInvalid("Invalid dead-letter queue ARN")
	}
	if fifo != strings.HasSuffix(topicARN, ".fifo") {
		return snsInvalid("SNS dead-letter queue type must match the topic's FIFO type")
	}
	return nil
}

func validateSNSSubscriptionAttributes(attributes map[string]string, protocol, topicPolicy string) (*FilterPolicy, error) {
	scope := attributes["FilterPolicyScope"]
	if scope == "" {
		scope = "MessageAttributes"
	}
	if scope != "MessageAttributes" && scope != "MessageBody" {
		return nil, snsInvalid("FilterPolicyScope must be MessageAttributes or MessageBody")
	}
	filter, err := ParseFilterPolicy(attributes["FilterPolicy"])
	if err != nil {
		return nil, snsInvalid("Invalid FilterPolicy: " + err.Error())
	}
	if filter != nil {
		if err := filter.ValidateScope(scope); err != nil {
			return nil, snsInvalid("Invalid FilterPolicy: " + err.Error())
		}
	}
	for name, value := range attributes {
		switch name {
		case "FilterPolicy", "FilterPolicyScope":
		case "RawMessageDelivery":
			if value != "true" && value != "false" {
				return nil, snsInvalid("RawMessageDelivery must be true or false")
			}
			if value == "true" && protocol != "sqs" && protocol != "http" && protocol != "https" && protocol != "firehose" {
				return nil, snsInvalid("RawMessageDelivery is unsupported for this protocol")
			}
		case "DeliveryPolicy":
			if !isSNSHTTP(protocol) {
				return nil, snsInvalid("DeliveryPolicy requires HTTP/S")
			}
		case "RedrivePolicy":
			// Broker validates the policy and its topic/resource relationship.
		case "SubscriptionRoleArn":
			if protocol != "firehose" || len(value) > 512 || !snsFirehoseRoleRE.MatchString(value) {
				return nil, snsInvalid("SubscriptionRoleArn requires a Firehose subscription and IAM role ARN")
			}
		case "ReplayPolicy":
			if _, _, err := snsReplayPolicy(value); err != nil {
				return nil, err
			}
		default:
			return nil, snsInvalid("Invalid subscription attribute: " + name)
		}
	}
	if isSNSHTTP(protocol) {
		if _, _, err := effectiveSNSHTTPPolicy(topicPolicy, attributes["DeliveryPolicy"], attributes["RawMessageDelivery"] == "true"); err != nil {
			return nil, err
		}
	}
	if protocol == "firehose" && attributes["SubscriptionRoleArn"] == "" {
		return nil, snsInvalid("Firehose subscriptions require SubscriptionRoleArn")
	}
	return filter, nil
}

func (topic *topicState) messageLimit() int {
	size, _ := strconv.Atoi(topic.Attributes["MaximumMessageSize"])
	return size
}

// Both changing a topic limit and adding an endpoint must leave the same
// valid combination of message size, protocol and subscription count.
func validateSNSTopicCapacity(limit, count int, protocol string) error {
	if limit <= 262144 {
		return nil
	}
	if count > 100 {
		return snsInvalid("Large topics support at most 100 subscriptions")
	}
	if protocol != "sqs" && protocol != "lambda" && protocol != "firehose" {
		return snsInvalid("Large topics support only SQS, Lambda or Firehose subscriptions")
	}
	return nil
}

// A restore is another admission. Check current policy and find any live
// endpoint before creating a subscription or committing a saved one.
func (topic *topicState) admitSubscription(protocol, endpoint string, attrs map[string]string) (*Subscription, *FilterPolicy, error) {
	filter, err := validateSNSSubscriptionAttributes(attrs, protocol, topic.Attributes["DeliveryPolicy"])
	if err != nil {
		return nil, nil, err
	}
	for _, existing := range topic.Subscriptions {
		if existing.Protocol == protocol && existing.Endpoint == endpoint {
			return existing, filter, nil
		}
	}
	fifo := topic.Attributes["FifoTopic"] == "true"
	if fifo && protocol != "sqs" {
		return nil, nil, snsInvalid("FIFO topics support only SQS subscriptions")
	}
	if err := validateSNSTopicCapacity(topic.messageLimit(), len(topic.Subscriptions)+1, protocol); err != nil {
		return nil, nil, err
	}
	if attrs["ReplayPolicy"] != "" && !fifo {
		return nil, nil, snsInvalid("ReplayPolicy requires a FIFO topic")
	}
	return nil, filter, nil
}

func (s *Subscription) writableAttributes() map[string]string {
	attrs := maps.Clone(s.Attributes)
	delete(attrs, "ConfirmationWasAuthenticated")
	delete(attrs, "ReplayStatus")
	return attrs
}

func (topic *topicState) confirmSubscription(token string, authenticated bool) (string, error) {
	now := time.Now()
	position := slices.IndexFunc(topic.Subscriptions, func(sub *Subscription) bool {
		return sub.Token == token && now.Before(sub.TokenExpires)
	})
	var selected Subscription
	if position >= 0 {
		selected = *topic.Subscriptions[position]
	} else {
		saved := topic.deletedSubscriptions[token]
		if saved == nil || !now.Before(saved.TokenExpires) {
			return "", snsInvalid("Invalid or expired subscription token")
		}
		existing, filter, err := topic.admitSubscription(saved.Protocol, saved.Endpoint, saved.writableAttributes())
		if err != nil {
			return "", err
		}
		if existing != nil {
			return "", snsInvalid("The endpoint already has a subscription")
		}
		selected = *saved
		selected.FilterPolicy = filter
		delete(topic.deletedSubscriptions, token)
	}
	selected.Pending = false
	selected.Attributes = maps.Clone(selected.Attributes)
	selected.Attributes["ConfirmationWasAuthenticated"] = strconv.FormatBool(authenticated)
	if position >= 0 {
		topic.Subscriptions[position] = &selected
	} else {
		topic.Subscriptions = append(topic.Subscriptions, &selected)
	}
	return selected.ARN, nil
}

func (b *Broker) subscribeSNS(topicARN, protocol, endpoint string, attributes map[string]string, requestID string) (*Subscription, error) {
	if !snsTopicARNValid(topicARN) {
		return nil, snsInvalid("Invalid TopicArn")
	}
	handle := b.GetTopic(topicARN)
	if handle == nil {
		return nil, snsNotFound("Topic does not exist")
	}
	if protocol == "firehose" && strings.HasSuffix(topicARN, ".fifo") {
		return nil, snsInvalid("Firehose subscriptions require a standard SNS topic")
	}
	if err := b.validateSNSSubscriptionEndpoint(protocol, endpoint); err != nil {
		return nil, err
	}
	if err := b.validateSNSRedrivePolicy(topicARN, attributes["RedrivePolicy"]); err != nil {
		return nil, err
	}
	normalized := maps.Clone(attributes)
	if normalized == nil {
		normalized = make(map[string]string)
	}
	if normalized["RawMessageDelivery"] == "" {
		normalized["RawMessageDelivery"] = "false"
	}
	if normalized["FilterPolicyScope"] == "" {
		normalized["FilterPolicyScope"] = "MessageAttributes"
	}
	pending := snsRequiresConfirmation(protocol)
	var route snsHTTPRoute
	if pending {
		route = b.snsHTTPRoute(protocol, endpoint)
	}
	topic := b.lockTopic(handle)
	if topic == nil {
		return nil, snsNotFound("Topic does not exist")
	}
	defer topic.unlock()
	existing, filter, err := topic.admitSubscription(protocol, endpoint, normalized)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		if !existing.FilterPolicy.Equal(filter) {
			return nil, errSubscriptionAttributesDiffer
		}
		for name, value := range normalized {
			if name != "FilterPolicy" && existing.Attributes[name] != value {
				return nil, errSubscriptionAttributesDiffer
			}
		}
		return snsSubscriptionSnapshot(existing), nil
	}
	subscription := &Subscription{ARN: topicARN + ":" + uuid.NewString(), TopicARN: topicARN, Protocol: protocol, Endpoint: endpoint, Attributes: normalized, FilterPolicy: filter, Pending: pending}
	if isSNSHTTP(protocol) {
		subscription.httpThrottle = &snsHTTPThrottle{}
	}
	var submitConfirmation func()
	if pending {
		subscription.Token = uuid.NewString()
		subscription.TokenExpires = time.Now().Add(48 * time.Hour)
		commit, cancel, err := b.prepareSNSConfirmation("Subscribe", requestID, "SubscriptionConfirmation", subscription, subscription.Token, topic.Attributes["DeliveryPolicy"], route)
		if err != nil {
			return nil, err
		}
		defer cancel()
		submitConfirmation = commit
	}
	if policy := normalized["ReplayPolicy"]; policy != "" {
		if err := b.snsReplay(topic, subscription, policy, "Subscribe", requestID); err != nil {
			return nil, err
		}
		_, end, _ := snsReplayPolicy(policy)
		subscription.Paused = !end.IsZero()
		subscription.Attributes["ReplayStatus"] = "Completed"
	}
	topic.Subscriptions = append(topic.Subscriptions, subscription)
	snapshot := snsSubscriptionSnapshot(subscription)
	if submitConfirmation != nil {
		submitConfirmation()
	}
	return snapshot, nil
}

func snsSubscriptionSnapshot(subscription *Subscription) *Subscription {
	copy := *subscription
	copy.Attributes = maps.Clone(subscription.Attributes)
	if subscription.FilterPolicy != nil {
		// The compiled tree is immutable. The public policy and its
		// string-only representation belong to the caller.
		policy := *subscription.FilterPolicy
		policy.Attributes = maps.Clone(policy.Attributes)
		for name, values := range policy.Attributes {
			policy.Attributes[name] = slices.Clone(values)
		}
		copy.FilterPolicy = &policy
	}
	return &copy
}

func (b *Broker) ListSubscriptionsByTopic(topicARN string) ([]*Subscription, error) {
	return b.listSubscriptions(b.GetTopic(topicARN))
}

func (b *Broker) listSubscriptions(handle *Topic) ([]*Subscription, error) {
	topic := b.lockTopic(handle)
	if topic == nil {
		return nil, snsNotFound("Topic does not exist")
	}
	subscriptions := make([]*Subscription, len(topic.Subscriptions))
	for index, subscription := range topic.Subscriptions {
		subscriptions[index] = snsSubscriptionSnapshot(subscription)
	}
	topic.unlock()
	sort.Slice(subscriptions, func(i, j int) bool { return subscriptions[i].ARN < subscriptions[j].ARN })
	return subscriptions, nil
}

func (b *Broker) Publish(topicARN, message string, attributes map[string]MessageAttribute) (string, error) {
	result, err := b.PublishSNS(SNSPublishInput{TopicARN: topicARN, Message: message, Attributes: attributes})
	return result.MessageID, err
}

func (b *Broker) PublishSNS(input SNSPublishInput) (SNSPublishResult, error) {
	targets := 0
	if input.TopicARN != "" {
		targets++
	}
	if input.TargetARN != "" {
		targets++
	}
	if input.PhoneNumber != "" {
		targets++
	}
	if targets != 1 {
		return SNSPublishResult{}, snsInvalid("Exactly one of TopicArn, TargetArn or PhoneNumber is required")
	}
	if input.Operation == "" {
		input.Operation = "Publish"
	}
	if input.TargetARN != "" && snsTopicARNValid(input.TargetARN) {
		input.TopicARN, input.TargetARN = input.TargetARN, ""
	}
	if input.TopicARN != "" {
		if !snsTopicARNValid(input.TopicARN) {
			return SNSPublishResult{}, snsInvalid("Invalid TopicArn")
		}
		entries := []snsPublishEntry{{input: input}}
		if err := b.publishTopic(b.GetTopic(input.TopicARN), entries); err != nil {
			return SNSPublishResult{}, err
		}
		return entries[0].result, entries[0].err
	}
	if err := validateSNSPublish(input, 262144); err != nil {
		return SNSPublishResult{}, err
	}
	if input.MessageGroupID != "" || input.MessageDeduplicationID != "" {
		return SNSPublishResult{}, snsInvalid("FIFO parameters require a topic")
	}
	if input.PhoneNumber != "" {
		return b.publishSMS(input)
	}
	return b.publishMobile(input)
}

// PublishBatch requires a nonempty ID even for a one-entry batch.
// Keep each ID with the input and outcome it identifies.
type snsPublishEntry struct {
	batchID string
	input   SNSPublishInput
	result  SNSPublishResult
	err     error
}

// A standard publication needs immutable routes and a live handle for
// committing intent. Only FIFO publications mutate topic state. They can
// target only SQS and retain the registration through ordered submission.
type snsPublishTarget struct {
	handle         *Topic
	subscriptions  []*Subscription
	deliveryPolicy string
	limit          int
	fifo           *topicState
}

func (b *Broker) publishTopic(handle *Topic, entries []snsPublishEntry) error {
	if len(entries) == 0 {
		return &snsError{400, "EmptyBatchRequest", "PublishBatch requires entries"}
	}
	topic := b.lockTopic(handle)
	if topic == nil {
		return snsNotFound("Topic does not exist")
	}
	target := snsPublishTarget{
		handle: handle, limit: topic.messageLimit(),
		subscriptions: topic.Subscriptions, deliveryPolicy: topic.Attributes["DeliveryPolicy"],
	}
	if topic.Attributes["FifoTopic"] == "true" {
		target.fifo = topic
		defer topic.unlock()
	} else {
		target.subscriptions = slices.Clone(target.subscriptions)
		topic.unlock()
	}
	if entries[0].batchID != "" {
		total := 0
		for i := range entries {
			total += snsMessageSize(entries[i].input)
		}
		if total > target.limit {
			return &snsError{400, "BatchRequestTooLong", fmt.Sprintf("Batch payload exceeds %d bytes", target.limit)}
		}
	}
	for i := range entries {
		entry := &entries[i]
		entry.result, entry.err = b.publishEntry(target, entry.input)
	}
	return nil
}

// A standard-topic integration may read, update or retire the topic during
// planning. Commit against the selected instance, never a fresh ARN lookup.
func (b *Broker) captureTopicIntent(target snsPublishTarget, record SNSCaptureRecord) error {
	if target.fifo == nil {
		topic := b.lockTopic(target.handle)
		if topic == nil {
			return snsNotFound("Topic does not exist")
		}
		defer topic.unlock()
	}
	if err := b.CaptureSNS(record); err != nil {
		return snsInternal("Unable to capture publication")
	}
	return nil
}

func (b *Broker) publishEntry(target snsPublishTarget, input SNSPublishInput) (SNSPublishResult, error) {
	if input.TargetARN != "" || input.PhoneNumber != "" {
		return SNSPublishResult{}, snsInvalid("Exactly one of TopicArn, TargetArn or PhoneNumber is required")
	}
	input.TopicARN = target.handle.arn
	if err := validateSNSPublish(input, target.limit); err != nil {
		return SNSPublishResult{}, err
	}
	if target.fifo == nil && input.MessageDeduplicationID != "" {
		return SNSPublishResult{}, snsInvalid("MessageDeduplicationId requires a FIFO topic")
	}
	dedupID := input.MessageDeduplicationID
	var key string
	var retention int
	now := time.Now()
	var result SNSPublishResult
	if topic := target.fifo; topic != nil {
		if input.MessageGroupID == "" {
			return SNSPublishResult{}, snsInvalid("FIFO publications require MessageGroupId")
		}
		if dedupID == "" {
			if topic.Attributes["ContentBasedDeduplication"] != "true" {
				return SNSPublishResult{}, snsInvalid("FIFO publications require MessageDeduplicationId or ContentBasedDeduplication")
			}
			hash := sha256.Sum256([]byte(input.Message))
			dedupID = hex.EncodeToString(hash[:])
		}
		key = dedupID
		if topic.Attributes["FifoThroughputScope"] == "MessageGroup" {
			key = input.MessageGroupID + "\x00" + dedupID
		}
		topic.dedup.prune(now)
		if previous, exists := topic.dedup.get(key, now); exists {
			if err := b.captureTopicIntent(target, snsCapturePublication(input, previous, []SNSCaptureDelivery{}, map[string]any{"deduplicated": true})); err != nil {
				return SNSPublishResult{}, err
			}
			return previous, nil
		}
		retention, _ = snsArchiveRetention(topic.Attributes["ArchivePolicy"])
		if err := snsPrepareArchive(topic, input, retention, now); err != nil {
			return SNSPublishResult{}, err
		}
		result.SequenceNumber = strconv.FormatUint(topic.sequence+1, 10)
	}
	result.MessageID = uuid.NewString()
	plans, deliveries := b.snsPlanDeliveries(input, result, target.subscriptions, target.deliveryPolicy, now, false)
	var owner *snsRetryOwner
	tasks := snsDeliveryTasks(input, result, plans, dedupID)
	if len(tasks) != 0 {
		owner = b.snsRetryOwner()
		if err := owner.reserve(tasks); err != nil {
			return SNSPublishResult{}, err
		}
	}
	if err := b.captureTopicIntent(target, snsCapturePublication(input, result, deliveries, nil)); err != nil {
		if owner != nil {
			owner.abandon(tasks)
		}
		return SNSPublishResult{}, err
	}
	if topic := target.fifo; topic != nil {
		topic.sequence++
		topic.dedup.put(key, result, now.Add(5*time.Minute))
		if retention > 0 {
			snsCommitArchive(topic, input, result, now)
		}
	}
	if owner != nil && owner.send(tasks) != nil {
		// The publication is already accepted. Reporting a retryable refusal
		// here would duplicate deliveries on a standard topic. Capture's
		// terminal failure rejects the next request before any acceptance.
		log.Printf("SNS outcome capture failed after acceptance operation=%s request_id=%s message_id=%s", input.Operation, input.RequestID, result.MessageID)
	}
	return result, nil
}

func snsCapturePublication(input SNSPublishInput, result SNSPublishResult, deliveries []SNSCaptureDelivery, details map[string]any) SNSCaptureRecord {
	return SNSCaptureRecord{Operation: input.Operation, RequestID: input.RequestID, MessageID: result.MessageID, TargetARN: input.TopicARN, PhoneNumber: input.PhoneNumber, Subject: input.Subject, Message: input.Message, MessageStructure: input.MessageStructure, MessageAttributes: input.Attributes, MessageGroupID: input.MessageGroupID, MessageDeduplicationID: input.MessageDeduplicationID, SequenceNumber: result.SequenceNumber, Deliveries: deliveries, Details: details}
}

type snsEnvelope struct {
	Type              string                     `json:"Type"`
	MessageID         string                     `json:"MessageId"`
	TopicArn          string                     `json:"TopicArn"`
	Subject           string                     `json:"Subject,omitempty"`
	Message           string                     `json:"Message"`
	Timestamp         string                     `json:"Timestamp"`
	SequenceNumber    string                     `json:"SequenceNumber,omitempty"`
	Replayed          bool                       `json:"Replayed,omitempty"`
	MessageAttributes map[string]snsEnvelopeAttr `json:"MessageAttributes,omitempty"`
}
type snsEnvelopeAttr struct {
	Type  string `json:"Type"`
	Value string `json:"Value"`
}

func buildSNSEnvelope(messageID, topicARN, message string, attrs map[string]MessageAttribute) (string, error) {
	return buildSNSEnvelopeWithSubject(messageID, topicARN, message, "", attrs)
}
func buildSNSEnvelopeWithSubject(messageID, topicARN, message, subject string, attrs map[string]MessageAttribute) (string, error) {
	return buildSNSNotification(SNSPublishInput{TopicARN: topicARN, Subject: subject}, SNSPublishResult{MessageID: messageID}, message, attrs, time.Now(), false)
}
func buildSNSNotification(input SNSPublishInput, result SNSPublishResult, message string, attrs map[string]MessageAttribute, publishedAt time.Time, replayed bool) (string, error) {
	envelope := snsEnvelope{Type: "Notification", MessageID: result.MessageID, TopicArn: input.TopicARN, Subject: input.Subject, Message: message, Timestamp: publishedAt.UTC().Format(time.RFC3339Nano), SequenceNumber: result.SequenceNumber, Replayed: replayed}
	if len(attrs) > 0 {
		envelope.MessageAttributes = make(map[string]snsEnvelopeAttr, len(attrs))
		for name, attribute := range attrs {
			value := attribute.StringValue
			if strings.SplitN(attribute.DataType, ".", 2)[0] == "Binary" {
				value = base64.StdEncoding.EncodeToString(attribute.BinaryValue)
			}
			envelope.MessageAttributes[name] = snsEnvelopeAttr{attribute.DataType, value}
		}
	}
	data, err := json.Marshal(envelope)
	return string(data), err
}
