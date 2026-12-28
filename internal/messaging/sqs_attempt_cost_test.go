//go:build performance

package messaging

import (
	"strconv"
	"testing"
)

// Use a fixed iteration count. Each measured receive adds one more distinct
// attempt to the initial history, all within the five-minute retry window.
func BenchmarkSQSFIFOReceiveAttemptHistory(b *testing.B) {
	for _, history := range []int{0, 10_000} {
		b.Run(strconv.Itoa(history), func(b *testing.B) {
			broker := newTestBroker()
			queue, failure := broker.createSQSQueue("attempt-cost.fifo", map[string]string{"FifoQueue": "true"}, nil)
			if failure != nil {
				b.Fatal(failure)
			}
			send := func(index int) string {
				id := strconv.Itoa(index)
				_, err := broker.SendQueueMessage(queue, QueueMessageInput{Body: "work", MessageGroupID: "group", MessageDeduplicationID: id})
				if err != nil {
					b.Fatal(err)
				}
				return id
			}
			receiveAndSettle := func(id string) {
				batch, failure := broker.receiveSQS(b.Context(), queue, 1, 0, nil, id)
				if failure != nil || len(batch) != 1 || !broker.DeleteMessage(queue, batch[0].ReceiptHandle) {
					b.Fatalf("attempt %s failed to receive and settle one message: %v", id, failure)
				}
			}
			for index := range history {
				receiveAndSettle(send(index))
			}
			b.ReportAllocs()
			index := history
			for b.Loop() {
				b.StopTimer()
				id := send(index)
				index++
				b.StartTimer()
				receiveAndSettle(id)
			}
		})
	}
}
