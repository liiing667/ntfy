package client_test

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"heckel.io/ntfy/v2/client"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func testClientWithRoundTrip(t *testing.T, rt http.RoundTripper) *client.Client {
	t.Helper()
	cfg := client.NewConfig()
	cfg.DefaultHost = "http://publish-reliability-test.local"
	cfg.HTTPClient = &http.Client{Transport: rt}
	return client.New(cfg)
}

func TestClient_Publish_DecodesLargeEscapedReceipt(t *testing.T) {
	// The raw message is legal and under the server's 4 KiB body limit, but JSON escaping makes
	// the success receipt larger than the old fixed 4096-byte client read limit.
	body := strings.Repeat(`"`, 1400) + `\\` + strings.Repeat(`\`, 1400)
	receipt := fmt.Sprintf(`{"id":"msg123456789","publish_id":"key12345678","message":%q}`, body)
	require.Greater(t, len(receipt), 4096)

	c := testClientWithRoundTrip(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, http.MethodPost, req.Method)
		require.Equal(t, "key12345678", req.Header.Get("X-Publish-Id"))
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(receipt)),
		}, nil
	}))

	msg, err := c.Publish("mytopic", body, client.WithPublishID("key12345678"))
	require.NoError(t, err)
	require.Equal(t, body, msg.Message)
	require.Equal(t, "key12345678", msg.PublishID)
	require.Equal(t, receipt, msg.Raw)
}

func TestClient_PublishReceipt_Query(t *testing.T) {
	var path string
	c := testClientWithRoundTrip(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		path = req.URL.Path
		receipt := `{
			"publish_id":"key12345678",
			"topic":"mytopic",
			"message_id":"msg123456789",
			"state":"delivered",
			"delivery_count":2,
			"message":{"id":"msg123456789","message":"hello"}
		}`
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(receipt))}, nil
	}))

	receipt, err := c.PublishReceipt("mytopic", "key12345678")
	require.NoError(t, err)
	require.NotNil(t, receipt)
	require.Equal(t, "/mytopic/publish-receipt/key12345678", path)
	require.Equal(t, "delivered", receipt.State)
	require.Equal(t, 2, receipt.DeliveryCount)
	require.NotNil(t, receipt.Message)
	require.Equal(t, "hello", receipt.Message.Message)
}

func TestClient_PublishReceipt_NotFoundIsNil(t *testing.T) {
	c := testClientWithRoundTrip(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"error":"not found"}`))}, nil
	}))
	receipt, err := c.PublishReceipt("mytopic", "missing-key-1234")
	require.NoError(t, err)
	require.Nil(t, receipt)
}
