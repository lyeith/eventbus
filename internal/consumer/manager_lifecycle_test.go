package consumer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lyeith/eventbus/internal/messaging"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// The adapter gates real native receives; it never substitutes lease semantics.
type consumerReceiveBroker struct {
	*messaging.Broker
	onReceive func(context.Context, *messaging.Queue, int, time.Duration, time.Duration) ([]*messaging.Message, error)
}

func (broker consumerReceiveBroker) ReceiveConsumerBatchContext(ctx context.Context, queue *messaging.Queue, max int, wait, visibility time.Duration) ([]*messaging.Message, error) {
	return broker.onReceive(ctx, queue, max, wait, visibility)
}

func TestConsumerFIFODefaultAfterFailure(t *testing.T) {
	for _, tc := range []struct{ name, source, dlq string }{
		{"move to default", "orders.fifo", "orders-dlq.fifo"},
		{"retry when default exceeds name limit", strings.Repeat("q", 75) + ".fifo", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "consumers.yaml")
			data := "consumers:\n  - name: orders\n    handler: app.run\n    max_receive_count: 1\n    queue: " + tc.source + "\n"
			require.NoError(t, os.WriteFile(path, []byte(data), 0600))
			cfg, err := LoadConsumerConfig(path)
			require.NoError(t, err)
			entry := cfg.Consumers[0]
			require.Equal(t, tc.dlq, entry.DeadLetterQueue)

			synctest.Test(t, func(t *testing.T) {
				broker := messaging.NewBroker("us-east-1", "000000000000", 0)
				source := broker.CreateQueue(tc.source, 0, 0)
				destination := source
				if tc.dlq != "" {
					destination = broker.CreateQueue(tc.dlq, 0, 0)
				}
				sent, err := broker.SendQueueMessage(source, messaging.QueueMessageInput{
					Body: "order", MessageGroupID: "orders", MessageDeduplicationID: "one",
				})
				require.NoError(t, err)
				receive := func(q *messaging.Queue) []*messaging.Message {
					messages, err := broker.ReceiveConsumerBatchContext(t.Context(), q, 1, 0, time.Minute)
					require.NoError(t, err)
					return messages
				}
				batch := receive(source)
				require.Len(t, batch, 1)
				NewConsumerManager(broker, "").settleBatch(zerolog.Nop(), entry, source, batch, nil, true)
				require.Empty(t, receive(source))
				if destination == source {
					time.Sleep(baseRetryVisibility)
				}
				retried := receive(destination)
				require.Len(t, retried, 1)
				require.Equal(t, sent.MessageID, retried[0].ID)
				require.Equal(t, "orders", retried[0].GroupID)
				require.NotEqual(t, batch[0].ReceiptHandle, retried[0].ReceiptHandle)
			})
		})
	}
}

func TestConsumerCancellationInterruptsExistingEmptyQueue(t *testing.T) {
	broker := messaging.NewBroker("us-east-1", "000000000000", 0)
	queue := broker.CreateQueue("empty", 0, 0)
	entered := make(chan struct{})
	var once sync.Once
	adapter := consumerReceiveBroker{Broker: broker, onReceive: func(ctx context.Context, queue *messaging.Queue, max int, wait, visibility time.Duration) ([]*messaging.Message, error) {
		once.Do(func() { close(entered) })
		return broker.ReceiveConsumerBatchContext(ctx, queue, max, wait, visibility)
	}}
	manager := NewConsumerManager(adapter, t.TempDir())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	manager.Start(ctx, []ConsumerEntry{{Name: "empty", Queue: queue.Name(), Type: "go", Handler: "never-started", BatchSize: 1, TimeoutSeconds: 10}})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("consumer did not enter its native receive")
	}
	cancel()
	joined, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	require.NoError(t, manager.Wait(joined), "cancellation must interrupt the five-second native long poll")
	waiting, inFlight := broker.QueueDepth(queue)
	require.Zero(t, waiting)
	require.Zero(t, inFlight)
	canceled, stopCanceled := context.WithCancel(t.Context())
	stopCanceled()
	require.NoError(t, manager.Wait(canceled), "a completed join takes priority over a later canceled waiter")
}

func TestConsumerCanceledAcceptedBatchPreservesSettlement(t *testing.T) {
	for _, mode := range []string{"retry", "dead-letter"} {
		t.Run(mode, func(t *testing.T) {
			broker := messaging.NewBroker("us-east-1", "000000000000", 0)
			queue := broker.CreateQueue("accepted", 0, 0)
			dlq := broker.CreateQueue("accepted-dlq", 0, 0)
			_, err := broker.SendQueueMessage(queue, messaging.QueueMessageInput{Body: "owned"})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			received := make(chan []*messaging.Message, 1)
			adapter := consumerReceiveBroker{Broker: broker, onReceive: func(ctx context.Context, queue *messaging.Queue, max int, wait, visibility time.Duration) ([]*messaging.Message, error) {
				messages, err := broker.ReceiveConsumerBatchContext(ctx, queue, max, wait, visibility)
				if len(messages) != 0 {
					// Cancellation after native receipt admission must not turn that
					// accepted lease into a success or start a new handler process.
					cancel()
					received <- messages
				}
				return messages, err
			}}
			directory := t.TempDir()
			marker := filepath.Join(directory, "started")
			handler := filepath.Join(directory, "handler")
			require.NoError(t, os.WriteFile(handler, []byte("#!/bin/sh\nprintf started > \"$STARTED_FILE\"\nprintf '{}\\n'\n"), 0700))
			manager := NewConsumerManager(adapter, directory)
			maxReceives := 2
			if mode == "dead-letter" {
				maxReceives = 1
			}
			manager.Start(ctx, []ConsumerEntry{{Name: "accepted", Queue: queue.Name(), DeadLetterQueue: dlq.Name(), MaxReceiveCount: maxReceives, Type: "go", Handler: handler, BatchSize: 1, TimeoutSeconds: 10, Env: map[string]string{"STARTED_FILE": marker}}})
			joined, stop := context.WithTimeout(t.Context(), 2*time.Second)
			defer stop()
			require.NoError(t, manager.Wait(joined), "joined caller cancellation is not sticky ownership uncertainty")
			var messages []*messaging.Message
			select {
			case messages = <-received:
			default:
				t.Fatal("fixture did not admit a real native receipt")
			}
			require.Len(t, messages, 1)
			require.Equal(t, 40*time.Second, messages[0].VisibleAt.Sub(messages[0].ReceivedAt), "the accepted lease includes the handler timeout and cleanup allowance")
			_, err = os.Stat(marker)
			require.ErrorIs(t, err, os.ErrNotExist, "a canceled accepted batch must not start its handler")
			waiting, inFlight := broker.QueueDepth(queue)
			require.Zero(t, waiting)
			if mode == "retry" {
				require.Equal(t, 1, inFlight)
				waiting, inFlight = broker.QueueDepth(dlq)
				require.Zero(t, waiting)
				require.Zero(t, inFlight)
				require.True(t, broker.DeleteMessage(queue, messages[0].ReceiptHandle), "the original accepted lease remains current")
			} else {
				require.Zero(t, inFlight)
				deadLetters := broker.ReceiveMessages(dlq, 1, 0)
				require.Len(t, deadLetters, 1)
				require.Equal(t, messages[0].ID, deadLetters[0].ID)
				require.Equal(t, "owned", deadLetters[0].Body)
			}
		})
	}
}

func TestConsumerContextualReceivePreservesLegacyBatchClamping(t *testing.T) {
	for _, tc := range []struct{ configured, expected int }{{-1, 1}, {0, 1}, {11, 10}} {
		t.Run(fmt.Sprint(tc.configured), func(t *testing.T) {
			broker := messaging.NewBroker("us-east-1", "000000000000", 0)
			queue := broker.CreateQueue("batch-bounds", 0, 0)
			for range 11 {
				_, err := broker.SendQueueMessage(queue, messaging.QueueMessageInput{Body: "owned"})
				require.NoError(t, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			observed := make(chan int, 1)
			adapter := consumerReceiveBroker{Broker: broker, onReceive: func(ctx context.Context, queue *messaging.Queue, max int, wait, visibility time.Duration) ([]*messaging.Message, error) {
				messages, err := broker.ReceiveConsumerBatchContext(ctx, queue, max, wait, visibility)
				observed <- max
				cancel()
				return messages, err
			}}
			manager := NewConsumerManager(adapter, t.TempDir())
			manager.Start(ctx, []ConsumerEntry{{Name: "bounds", Queue: queue.Name(), Type: "go", Handler: "must-not-start", BatchSize: tc.configured, TimeoutSeconds: 10, MaxReceiveCount: 2}})
			joined, stop := context.WithTimeout(t.Context(), 2*time.Second)
			defer stop()
			require.NoError(t, manager.Wait(joined))
			select {
			case actual := <-observed:
				require.Equal(t, tc.expected, actual)
			default:
				t.Fatal("the consumer did not use the contextual native port")
			}
			waiting, inFlight := broker.QueueDepth(queue)
			require.Equal(t, 11-tc.expected, waiting)
			require.Equal(t, tc.expected, inFlight)
		})
	}
}
