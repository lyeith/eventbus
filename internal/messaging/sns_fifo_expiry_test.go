package messaging

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSNSFIFOExpiryKeepsNativeGroupScopeAndDuplicateCapture(t *testing.T) {
	for _, scope := range []string{"Topic", "MessageGroup"} {
		t.Run(scope, func(t *testing.T) {
			broker := newTestBroker()
			topic, err := broker.CreateTopicWithAttributes("prepared-expiry.fifo", map[string]string{
				"FifoTopic": "true", "FifoThroughputScope": scope,
			}, nil, "")
			require.NoError(t, err)
			var capture bytes.Buffer
			broker.SetSNSCapture(NewSNSCapture(&capture))
			input := SNSPublishInput{TopicARN: topic.arn, Message: "body", MessageGroupID: "east", MessageDeduplicationID: "same"}
			first, err := broker.PublishSNS(input)
			require.NoError(t, err)
			state := lockTestTopic(t, broker, topic)
			originalBound := state.dedup.earliest
			state.unlock()
			require.WithinDuration(t, time.Now().Add(5*time.Minute), originalBound, time.Second)

			input.MessageGroupID = "west"
			second, err := broker.PublishSNS(input)
			require.NoError(t, err)
			sequence := uint64(1)
			if scope == "MessageGroup" {
				require.NotEqual(t, first.MessageID, second.MessageID)
				require.Equal(t, "2", second.SequenceNumber)
				sequence++
			} else {
				require.Equal(t, first, second)
			}
			duplicate, err := broker.PublishSNS(input)
			require.NoError(t, err)
			require.Equal(t, second, duplicate)
			state = lockTestTopic(t, broker, topic)
			duplicateBound := state.dedup.earliest
			expired := time.Now().Add(-time.Second)
			for key, entry := range state.dedup.entries {
				entry.expires = expired
				state.dedup.entries[key] = entry
			}
			state.dedup.earliest = time.Time{}
			state.unlock()
			require.Equal(t, originalBound, duplicateBound, "duplicates cannot extend the five-minute window")

			afterExpiry, err := broker.PublishSNS(input)
			require.NoError(t, err)
			require.NotEqual(t, second.MessageID, afterExpiry.MessageID)
			require.Equal(t, fmt.Sprint(sequence+1), afterExpiry.SequenceNumber)
			state = lockTestTopic(t, broker, topic)
			remaining, nextBound := len(state.dedup.entries), state.dedup.earliest
			state.unlock()
			require.Equal(t, 1, remaining)
			require.True(t, nextBound.After(time.Now()))
			records := snsLambdaCaptureRecords(t, &capture)
			require.Len(t, records, 4)
			require.Equal(t, true, records[2].Details["deduplicated"])
			require.Equal(t, second.MessageID, records[2].MessageID)
			require.Equal(t, afterExpiry.MessageID, records[3].MessageID)
			require.Nil(t, records[3].Details)
		})
	}
}

func TestMessagingExpiryConservativeBoundAndInclusiveExpiry(t *testing.T) {
	now := time.Now()
	var history expiryMap[string]
	history.put("expired", "old", now)
	history.put("live", "first", now.Add(time.Minute))
	history.prune(now)
	require.NotContains(t, history.entries, "expired")
	require.Equal(t, now.Add(time.Minute), history.earliest)
	history.put("live", "replacement", now.Add(5*time.Minute))
	require.Equal(t, now.Add(time.Minute), history.earliest, "replacement can leave an early bound")
	history.put("earlier", "out of order", now.Add(30*time.Second))
	require.Equal(t, now.Add(30*time.Second), history.earliest)
	history.prune(now.Add(30*time.Second - time.Nanosecond))
	require.Contains(t, history.entries, "earlier")
	_, current := history.get("earlier", now.Add(30*time.Second))
	require.False(t, current, "lookup respects expiry without housekeeping")
	require.Contains(t, history.entries, "earlier")
	history.prune(now.Add(30 * time.Second))
	require.NotContains(t, history.entries, "earlier")
	require.Equal(t, now.Add(5*time.Minute), history.earliest)
	history.prune(now.Add(5 * time.Minute))
	require.Empty(t, history.entries)
	require.True(t, history.earliest.IsZero())
}
