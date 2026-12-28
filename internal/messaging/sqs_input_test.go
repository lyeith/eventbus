package messaging

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/require"
)

func TestSQSSendOwnsNormalizedAttributes(t *testing.T) {
	broker := newTestBroker()
	queue := broker.CreateQueue("attributes", 0, 0)
	const trace = "Root=1-67891233-abcdef012345678912345678"
	input := QueueMessageInput{Body: "work", Attributes: map[string]MessageAttribute{
		"Count":   {DataType: "Number.decimal", StringValue: "+001.2300e+1"},
		"Payload": {DataType: "Binary.chunk", BinaryValue: []byte{0, 255, 2}},
	}, SystemAttributes: map[string]MessageAttribute{
		"AWSTraceHeader": {DataType: "String", StringValue: trace},
	}}
	sent, err := broker.SendQueueMessage(queue, input)
	require.NoError(t, err)
	// Independent digest of the two length-prefixed attributes with the
	// decimal encoded as "12.3" and the original binary bytes.
	require.Equal(t, "e82a637983c210dae2313d9c0c74cb91", sent.MD5OfMessageAttributes)
	require.Equal(t, "+001.2300e+1", input.Attributes["Count"].StringValue)
	input.Attributes["Payload"].BinaryValue[1] = 9
	delete(input.Attributes, "Count")
	delete(input.SystemAttributes, "AWSTraceHeader")

	receive := func() *Message {
		t.Helper()
		batch := broker.ReceiveMessages(queue, 1, 0)
		require.Len(t, batch, 1)
		message := batch[0]
		require.Equal(t, sent.MessageID, message.ID)
		require.Equal(t, MessageAttribute{DataType: "Number.decimal", StringValue: "12.3"}, message.Attributes["Count"])
		require.Equal(t, []byte{0, 255, 2}, message.Attributes["Payload"].BinaryValue)
		require.Equal(t, trace, message.SystemAttributes["AWSTraceHeader"].StringValue)
		return message
	}
	first := receive()
	first.Attributes["Payload"].BinaryValue[0] = 42
	delete(first.Attributes, "Count")
	delete(first.SystemAttributes, "AWSTraceHeader")
	require.True(t, broker.ExtendMessageVisibility(queue, first.ReceiptHandle, 0))
	second := receive()
	require.Equal(t, 2, second.ReceiveCount)
	require.True(t, broker.DeleteMessage(queue, second.ReceiptHandle))
}

func TestSQSSendRejectsInvalidAttributeBeforeCopy(t *testing.T) {
	broker := newTestBroker()
	queue := broker.CreateQueue("invalid-input", 0, 0)
	for _, attribute := range []MessageAttribute{
		{DataType: "String", StringValue: "value", BinaryValue: []byte{}},
		{DataType: "Number", StringValue: "1", BinaryValue: []byte{}},
		{DataType: "Binary", BinaryValue: []byte{}},
		{DataType: "Number.custom", StringValue: "1.2.3"},
		{DataType: "Number", StringValue: "9.9999999999999999999999999999999999999e-129"},
		{DataType: "Number", StringValue: "-1.0000000000000000000000000000000000001e126"},
	} {
		input := QueueMessageInput{Body: "rejected", Attributes: map[string]MessageAttribute{"Value": attribute}}
		_, err := broker.SendQueueMessage(queue, input)
		var failure *sqsError
		require.ErrorAs(t, err, &failure, "%+v", attribute)
		require.Equal(t, "InvalidParameterValue", failure.Code)
		require.Equal(t, attribute, input.Attributes["Value"])
	}
	require.Empty(t, broker.ReceiveMessages(queue, 10, 0))
}

func TestSQSDecimalMagnitudeAndPrecision(t *testing.T) {
	for input, want := range map[string]string{
		"-0.000e-999":   "0",
		"+0010.00e-129": "0." + strings.Repeat("0", 127) + "1",
		"-0.10000e127":  "-1" + strings.Repeat("0", 126),
		"9.9999999999999999999999999999999999999e125": strings.Repeat("9", 38) + strings.Repeat("0", 88),
	} {
		got, err := normalizeSQSNumber(input)
		require.Nil(t, err, input)
		require.Equal(t, want, got, input)
	}
}

// A present but empty binary member still conflicts with a text attribute.
// Both adapters must preserve its presence until validation.
func TestSQSSendRejectsEmptyBinaryOnString(t *testing.T) {
	broker, server, _, client := setupTestServer(t)
	attributes := map[string]sqstypes.MessageAttributeValue{
		"Value": {DataType: aws.String("String"), StringValue: aws.String("text"), BinaryValue: []byte{}},
	}
	t.Run("JSON", func(t *testing.T) {
		queue := broker.CreateQueue("mixed-JSON", 0, 0)
		_, err := client.SendMessage(t.Context(), &sqs.SendMessageInput{
			QueueUrl: &queue.url, MessageBody: aws.String("rejected"), MessageAttributes: attributes,
		})
		require.ErrorContains(t, err, "InvalidParameterValue")
		require.Empty(t, broker.ReceiveMessages(queue, 1, 0))
	})
	t.Run("batch", func(t *testing.T) {
		queue := broker.CreateQueue("mixed-batch", 0, 0)
		result, err := client.SendMessageBatch(t.Context(), &sqs.SendMessageBatchInput{
			QueueUrl: &queue.url, Entries: []sqstypes.SendMessageBatchRequestEntry{
				{Id: aws.String("bad"), MessageBody: aws.String("rejected"), MessageAttributes: attributes},
				{Id: aws.String("good"), MessageBody: aws.String("accepted")},
			},
		})
		require.NoError(t, err)
		require.Len(t, result.Failed, 1)
		require.Equal(t, "bad", *result.Failed[0].Id)
		require.Equal(t, "InvalidParameterValue", *result.Failed[0].Code)
		require.Len(t, result.Successful, 1)
		require.Equal(t, "good", *result.Successful[0].Id)
		got := broker.ReceiveMessages(queue, 10, 0)
		require.Len(t, got, 1)
		require.Equal(t, "accepted", got[0].Body)
	})
	t.Run("Query", func(t *testing.T) {
		queue := broker.CreateQueue("mixed-Query", 0, 0)
		response, err := http.PostForm(server.URL, url.Values{
			"Action": {"SendMessage"}, "QueueUrl": {queue.url}, "MessageBody": {"rejected"},
			"MessageAttribute.1.Name": {"Value"}, "MessageAttribute.1.Value.DataType": {"String"},
			"MessageAttribute.1.Value.StringValue": {"text"}, "MessageAttribute.1.Value.BinaryValue": {""},
		})
		require.NoError(t, err)
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, response.StatusCode, "%s", body)
		require.Contains(t, string(body), "<Code>InvalidParameterValue</Code>")
		require.Empty(t, broker.ReceiveMessages(queue, 1, 0))
	})
}
