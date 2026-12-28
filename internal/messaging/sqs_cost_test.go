//go:build performance

package messaging

import (
	"strconv"
	"testing"
	"time"
)

// Issue and settle real leases before the benchmark loop. Grouped runs use a
// different tenant for each completed message. No receipt or history map is seeded.
func settledQueue(b *testing.B, count int, grouped bool) (*Broker, *Queue) {
	b.Helper()
	broker := newTestBroker()
	queue := broker.CreateQueue("poll-cost", time.Minute, 0)
	for i := range count {
		input := QueueMessageInput{Body: "done"}
		if grouped {
			input.MessageGroupID = strconv.Itoa(i)
		}
		if _, err := broker.SendQueueMessage(queue, input); err != nil {
			b.Fatal(err)
		}
	}
	state := lockTestQueue(b, broker, queue)
	defer state.unlock()
	now := time.Now()
	selected := collectVisibleForReceiveLocked(state, count, time.Minute, now, nil, false)
	if selected.count != count {
		b.Fatalf("leased %d messages, want %d", selected.count, count)
	}
	for receipt := range state.inFlight {
		if !settleCurrentSQSReceiptLocked(state, receipt, sqsReceiptNativeSettlement, now.Add(time.Second)) {
			b.Fatal("lease was not settled")
		}
	}
	return broker, queue
}

func BenchmarkSQSEmptyReceive(b *testing.B) {
	for _, count := range []int{0, 10_000, 100_000} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			broker, queue := settledQueue(b, count, false)
			b.ReportAllocs()
			for b.Loop() {
				if len(broker.ReceiveMessages(queue, 1, 0)) != 0 {
					b.Fatal("expected empty queue")
				}
			}
		})
	}
}

// A byte-limited mapping can leave both candidates waiting on every poll.
// Isolate selection from receipt housekeeping and wire serialization.
func BenchmarkSQSStandardFairSelection(b *testing.B) {
	for _, count := range []int{0, 10_000} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			broker, queue := settledQueue(b, count, true)
			for _, group := range []string{"0", "fresh"} {
				if _, err := broker.SendQueueMessage(queue, QueueMessageInput{Body: "ready", MessageGroupID: group}); err != nil {
					b.Fatal(err)
				}
			}
			skip := func(*Message) sqsReceiveDisposition { return sqsReceiveSkip }
			now := time.Now().Add(time.Second)
			state := lockTestQueue(b, broker, queue)
			defer state.unlock()
			b.ReportAllocs()
			for b.Loop() {
				selected := collectVisibleForReceiveLocked(state, 1, time.Minute, now, skip, false)
				if selected.count != 0 || len(state.messages) != 2 {
					b.Fatal("skipped records must remain queued")
				}
			}
		})
	}
}

// Isolate scheduling from payload encoding, receipt maintenance and leasing.
// A poll samples the same active leases and visible candidates each iteration.
func BenchmarkSQSStandardReceiveOrder(b *testing.B) {
	ungrouped := func(int) string { return "" }
	busy := func(int) string { return "busy" }
	mixed := func(i int) string {
		if i%2 == 0 {
			return "busy"
		}
		return "fresh"
	}
	for _, tc := range []struct {
		name                      string
		active, waiting           int
		activeGroup, waitingGroup func(int) string
	}{
		{"10000-active-groups/2-grouped", 10_000, 2, strconv.Itoa, strconv.Itoa},
		{"10000-active-groups/2-ungrouped", 10_000, 2, strconv.Itoa, ungrouped},
		{"10000-active-ungrouped/2-ungrouped", 10_000, 2, ungrouped, ungrouped},
		{"0-active/10000-mixed", 0, 10_000, nil, mixed},
		{"30-busy/10000-fresh-groups", 30, 10_000, busy, strconv.Itoa},
		{"30-busy/10000-mixed", 30, 10_000, busy, mixed},
	} {
		b.Run(tc.name, func(b *testing.B) {
			broker := newTestBroker()
			queue := broker.CreateQueue("order-cost", time.Minute, 0)
			send := func(count int, group func(int) string) {
				for i := range count {
					if _, err := broker.SendQueueMessage(queue, QueueMessageInput{Body: "item", MessageGroupID: group(i)}); err != nil {
						b.Fatal(err)
					}
				}
			}
			send(tc.active, tc.activeGroup)
			for left := tc.active; left > 0; {
				count := min(left, 5000)
				batch, err := broker.ReceiveSQSLambdaMappingBatchContext(b.Context(), queue, SQSLambdaBatchOptions{
					MaxRecords: count, Window: time.Second, MaxPayloadBytes: testSQSLambdaPayloadLimit,
				})
				if err != nil || len(batch.Records) != count {
					b.Fatalf("leased %d of %d records: %v", len(batch.Records), count, err)
				}
				left -= count
			}
			send(tc.waiting, tc.waitingGroup)
			now := time.Now().Add(time.Second)
			state := lockTestQueue(b, broker, queue)
			defer state.unlock()
			b.ReportAllocs()
			for b.Loop() {
				standardReceiveOrderLocked(state, now)
			}
		})
	}
}
