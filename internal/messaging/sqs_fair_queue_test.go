package messaging

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSQSStandardFairQueueProtectsQuietTenantsAcrossReceives(t *testing.T) {
	broker := newTestBroker()
	queue := queuePerformanceRegressionFixture(t, broker, "fair-feedback")
	for range 40 {
		queuePerformanceRegressionSend(t, broker, queue, "noisy", "A", 0)
	}
	for range 3 {
		messages, err := broker.ReceiveMessagesContext(t.Context(), queue, 10, 0)
		require.NoError(t, err)
		require.Len(t, messages, 10)
	}
	waiting, active := broker.QueueDepth(queue)
	require.Equal(t, 10, waiting)
	require.Equal(t, 30, active)

	quietB := queuePerformanceRegressionSend(t, broker, queue, "quiet", "B", 0)
	messages, err := broker.ReceiveMessagesContext(t.Context(), queue, 1, 0)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, quietB.MessageID, messages[0].ID)

	quietC := queuePerformanceRegressionSend(t, broker, queue, "quiet", "C", 0)
	ungrouped := queuePerformanceRegressionSend(t, broker, queue, "also quiet", "", 0)
	batch, batchErr := broker.ReceiveSQSLambdaMappingBatchContext(t.Context(), queue, SQSLambdaBatchOptions{
		MaxRecords: 10, MaxPayloadBytes: testSQSLambdaPayloadLimit,
	})
	require.NoError(t, batchErr)
	require.Len(t, batch.Records, 10)
	require.Equal(t, quietC.MessageID, batch.Records[0].MessageID)
	require.Equal(t, ungrouped.MessageID, batch.Records[1].MessageID)
	for _, record := range batch.Records[2:] {
		require.Equal(t, "A", record.Attributes["MessageGroupId"])
	}
}

func TestSQSStandardFairQueueFallsBackToLeastBusyNoisyTenant(t *testing.T) {
	broker := newTestBroker()
	queue := queuePerformanceRegressionFixture(t, broker, "fair-noisy-tenants")
	for _, tenant := range []struct {
		group string
		count int
	}{{"A", 31}, {"B", 30}} {
		for range tenant.count {
			queuePerformanceRegressionSend(t, broker, queue, "in flight", tenant.group, 0)
		}
		withTestQueue(t, broker, queue, func(state *queueState) {
			selected := collectVisibleForReceiveLocked(state, tenant.count, state.visibilityTimeout, time.Now(), nil, false)
			require.Equal(t, tenant.count, selected.count)
		})
	}
	queuePerformanceRegressionSend(t, broker, queue, "A-waiting", "A", 0)
	want := queuePerformanceRegressionSend(t, broker, queue, "B-waiting", "B", 0)

	messages, err := broker.ReceiveMessagesContext(t.Context(), queue, 1, 0)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, want.MessageID, messages[0].ID)
}

func TestSQSStandardFairQueueAccountsForSlowLeases(t *testing.T) {
	for _, finish := range []string{"in-flight", "native-delete", "mapping-ack", "visibility-expiry"} {
		t.Run(finish, func(t *testing.T) {
			broker := newTestBroker()
			queue := queuePerformanceRegressionFixture(t, broker, "fair-lease-time")
			queuePerformanceRegressionSend(t, broker, queue, "slow work", "A", 0)
			newA := queuePerformanceRegressionSend(t, broker, queue, "older waiting", "A", 0)
			newB := queuePerformanceRegressionSend(t, broker, queue, "newer waiting", "B", 0)
			start := time.Now()
			end := start.Add(10 * time.Second)
			timeout := time.Minute
			if finish == "visibility-expiry" {
				timeout = 10 * time.Second
			}

			state := lockTestQueue(t, broker, queue)
			defer state.unlock()
			lease := collectVisibleForReceiveLocked(state, 1, timeout, start, nil, true).messages[0]
			switch finish {
			case "native-delete":
				require.True(t, settleCurrentSQSReceiptLocked(state, lease.ReceiptHandle, sqsReceiptNativeSettlement, end))
			case "mapping-ack":
				require.True(t, settleCurrentSQSReceiptLocked(state, lease.ReceiptHandle, sqsReceiptMappingSettlement, end))
			case "visibility-expiry":
				require.Equal(t, 1, state.pruneLocked(end, end))
			}

			next := collectVisibleForReceiveLocked(state, 1, time.Minute, end, nil, true).messages[0]
			require.Equal(t, newB.MessageID, next.ID)

			afterHistory := end.Add(6 * time.Minute)
			state.pruneLocked(afterHistory, afterHistory)
			next = collectVisibleForReceiveLocked(state, 1, time.Minute, afterHistory, nil, true).messages[0]
			require.Equal(t, newA.MessageID, next.ID)
		})
	}
}

// docs/EVENT-SOURCES.md requires unleased records to keep their queue order.
// Vary their relative positions and whether the admitted quiet record has a group.
func TestSQSStandardFairQueuePreservesDeferredOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		large := strings.Repeat("x", 4096)
		deferred := []struct {
			body, group string
			delay       int
		}{
			{"ready but noisy", "A", 0},
			{"delayed", "A", 60},
			{large, "B", 0},
			{large, "", 0},
		}
		for _, group := range []string{"C", ""} {
			for shift := range deferred {
				broker := newTestBroker()
				queue := queuePerformanceRegressionFixture(t, broker, "fair-deferred")
				for range 30 {
					queuePerformanceRegressionSend(t, broker, queue, "busy", "A", 0)
				}
				var busy []*Message
				for range 3 {
					busy = append(busy, broker.ReceiveMessages(queue, 10, 0)...)
				}
				require.Len(t, busy, 30)
				time.Sleep(time.Second)
				var want []string
				for i := range deferred {
					item := deferred[(i+shift)%len(deferred)]
					sent := queuePerformanceRegressionSend(t, broker, queue, item.body, item.group, item.delay)
					want = append(want, sent.MessageID)
				}
				quiet := queuePerformanceRegressionSend(t, broker, queue, "fits", group, 0)
				batch, err := broker.ReceiveSQSLambdaMappingBatchContext(t.Context(), queue, SQSLambdaBatchOptions{
					MaxRecords: 1, MaxPayloadBytes: 2048,
				})
				require.NoError(t, err)
				require.Len(t, batch.Records, 1)
				require.Equal(t, quiet.MessageID, batch.Records[0].MessageID)
				requireSQSLambdaReceiptAck(t, broker, queue, batch.Records[0].ReceiptHandle, true)
				for _, message := range busy {
					require.True(t, broker.DeleteMessage(queue, message.ReceiptHandle))
				}

				// Advance past both the delay and all completed lease samples.
				time.Sleep(6 * time.Minute)
				var got []string
				for _, message := range broker.ReceiveMessages(queue, 10, 0) {
					require.Equal(t, 1, message.ReceiveCount)
					got = append(got, message.ID)
				}
				require.Equal(t, want, got, "group %q, rotation %d", group, shift)
			}
		}
	})
}

// docs/MESSAGING.md uses strictly over 10% of all work, including ungrouped
// work. Freeze time for concurrency alone, then compare equal-duration history.
func TestSQSStandardFairQueueShareBoundary(t *testing.T) {
	for _, tc := range []struct {
		name               string
		grouped, ungrouped int
		settle             bool
		wantFirst          string
	}{
		{"below minimum", 29, 0, false, "A"},
		{"active 30 of 300", 30, 270, false, "A"},
		{"active 30 of 299", 30, 269, false, "B"},
		{"completed 1 of 10", 1, 9, true, "A"},
		{"completed 1 of 9", 1, 8, true, "B"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				broker := newTestBroker()
				queue := queuePerformanceRegressionFixture(t, broker, "fair-share")
				for range tc.grouped {
					queuePerformanceRegressionSend(t, broker, queue, "grouped", "A", 0)
				}
				for range tc.ungrouped {
					queuePerformanceRegressionSend(t, broker, queue, "ungrouped", "", 0)
				}
				for left := tc.grouped + tc.ungrouped; left > 0; left -= 10 {
					leased := broker.ReceiveMessages(queue, 10, 0)
					require.Len(t, leased, min(left, 10))
					if tc.settle {
						time.Sleep(time.Second)
						for _, message := range leased {
							require.True(t, broker.DeleteMessage(queue, message.ReceiptHandle))
						}
					}
				}
				queuePerformanceRegressionSend(t, broker, queue, "first waiting", "A", 0)
				queuePerformanceRegressionSend(t, broker, queue, "second waiting", "B", 0)
				got := broker.ReceiveMessages(queue, 1, 0)
				require.Len(t, got, 1)
				require.Equal(t, tc.wantFirst, got[0].GroupID)
			})
		})
	}
}
