//go:build performance

package messaging

import "testing"

// Measure the complete send and one detached delivery, including settlement.
// The caller reuses its input map and binary buffer across sends.
func BenchmarkSQSSendAttributes(b *testing.B) {
	broker := newTestBroker()
	queue := broker.CreateQueue("attribute-cost", 0, 0)
	input := QueueMessageInput{Body: "work", Attributes: map[string]MessageAttribute{
		"Count":   {DataType: "Number.decimal", StringValue: "+001.2300e+1"},
		"Payload": {DataType: "Binary.chunk", BinaryValue: make([]byte, 64<<10)},
	}}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := broker.SendQueueMessage(queue, input); err != nil {
			b.Fatal(err)
		}
		messages := broker.ReceiveMessages(queue, 1, 0)
		if len(messages) != 1 || !broker.DeleteMessage(queue, messages[0].ReceiptHandle) {
			b.Fatal("expected exactly one current delivery")
		}
	}
}
