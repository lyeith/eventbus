package messaging

import (
	"context"
	"net"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/lyeith/eventbus/internal/server"
	"github.com/stretchr/testify/require"
)

func setupTestServer(t *testing.T) (*Broker, *httptest.Server, *sns.Client, *sqs.Client) {
	t.Helper()

	ts := httptest.NewUnstartedServer(nil)
	port := ts.Listener.Addr().(*net.TCPAddr).Port
	broker := NewBroker("us-east-1", "000000000000", port)
	ts.Config.Handler = server.New(server.Services{Messaging: NewHandler(broker)})
	ts.Start()
	t.Cleanup(ts.Close)

	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	require.NoError(t, err)

	snsClient := sns.NewFromConfig(cfg, func(o *sns.Options) {
		o.BaseEndpoint = aws.String(ts.URL)
	})
	sqsClient := sqs.NewFromConfig(cfg, func(o *sqs.Options) {
		o.BaseEndpoint = aws.String(ts.URL)
	})

	return broker, ts, snsClient, sqsClient
}
