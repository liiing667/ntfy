package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"heckel.io/ntfy/v2/client"
	"heckel.io/ntfy/v2/message"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/util"
)

type publishReliabilityReport struct {
	OK                     bool           `json:"ok"`
	Topic                  string         `json:"topic"`
	QuoteBody              string         `json:"quote_body"`
	QuoteReceiptBytes      int            `json:"quote_receipt_bytes"`
	EscapeBodyLength       int            `json:"escape_body_length"`
	EscapeReceiptBytes     int            `json:"escape_receipt_bytes"`
	EscapeReceiptTruncated bool           `json:"escape_receipt_was_larger_than_old_4096_limit"`
	QuoteIdentity          string         `json:"quote_identity"`
	EscapeIdentity         string         `json:"escape_identity"`
	Fault                  map[string]any `json:"fault_persistence_block"`
	Recovery               map[string]any `json:"receipt_loss_and_retry"`
	Reopen                 map[string]any `json:"reopen_query"`
	NormalText             map[string]any `json:"normal_short_text"`
	AttachmentConversion   map[string]any `json:"automatic_attachment_conversion"`
	Checks                 []string       `json:"checks"`
}

type reliabilityPipeAddr struct{}

func (reliabilityPipeAddr) Network() string { return "pipe" }
func (reliabilityPipeAddr) String() string  { return "reliability-pipe" }

type reliabilityPipeListener struct {
	ch     chan net.Conn
	once   sync.Once
	closed chan struct{}
}

func newReliabilityPipeListener() *reliabilityPipeListener {
	return &reliabilityPipeListener{ch: make(chan net.Conn, 32), closed: make(chan struct{})}
}

func (l *reliabilityPipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.ch:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *reliabilityPipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *reliabilityPipeListener) Addr() net.Addr { return reliabilityPipeAddr{} }

type reliabilityPipeTransport struct {
	listener    *reliabilityPipeListener
	corruptNext atomic.Bool
}

func (t *reliabilityPipeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	transport := &http.Transport{DialContext: t.dial}
	resp, err := transport.RoundTrip(req)
	if err != nil || !t.corruptNext.CompareAndSwap(true, false) {
		return resp, err
	}
	if resp.Body != nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	// Simulate a lost/truncated client acknowledgement after the server has committed and sent.
	return &http.Response{
		Status:        "200 OK",
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        make(http.Header),
		Body:          io.NopCloser(strings.NewReader(`{"id":"truncated-receipt"`)),
		ContentLength: -1,
		Request:       req,
	}, nil
}

func (t *reliabilityPipeTransport) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	serverConn, clientConn := net.Pipe()
	select {
	case t.listener.ch <- serverConn:
		return clientConn, nil
	case <-ctx.Done():
		_ = serverConn.Close()
		_ = clientConn.Close()
		return nil, ctx.Err()
	case <-t.listener.closed:
		_ = serverConn.Close()
		_ = clientConn.Close()
		return nil, net.ErrClosed
	}
}

type reliabilityPipeHarness struct {
	client    *client.Client
	transport *reliabilityPipeTransport
	server    *http.Server
	listener  *reliabilityPipeListener
}

func startReliabilityPipeServer(t *testing.T, s *Server) *reliabilityPipeHarness {
	t.Helper()
	listener := newReliabilityPipeListener()
	httpServer := &http.Server{Handler: http.HandlerFunc(s.handle)}
	go func() { _ = httpServer.Serve(listener) }()
	transport := &reliabilityPipeTransport{listener: listener}
	httpClient := &http.Client{Transport: transport}
	cfg := client.NewConfig()
	cfg.DefaultHost = "http://publish-reliability.local"
	cfg.HTTPClient = httpClient
	c := client.New(cfg)
	h := &reliabilityPipeHarness{client: c, transport: transport, server: httpServer, listener: listener}
	t.Cleanup(h.close)
	return h
}

func (h *reliabilityPipeHarness) close() {
	_ = h.server.Close()
	_ = h.listener.Close()
}

type reliabilityLiveCollector struct {
	mu     sync.Mutex
	msgs   []*client.Message
	signal chan struct{}
}

func newReliabilityLiveCollector(c *client.Client) *reliabilityLiveCollector {
	l := &reliabilityLiveCollector{signal: make(chan struct{}, 1)}
	go func() {
		for m := range c.Messages {
			l.mu.Lock()
			l.msgs = append(l.msgs, m)
			l.mu.Unlock()
			select {
			case l.signal <- struct{}{}:
			default:
			}
		}
	}()
	return l
}

func (l *reliabilityLiveCollector) wait(pred func(*client.Message) bool, timeout time.Duration) (*client.Message, bool) {
	deadline := time.Now().Add(timeout)
	for {
		l.mu.Lock()
		for _, m := range l.msgs {
			if pred(m) {
				l.mu.Unlock()
				return m, true
			}
		}
		l.mu.Unlock()
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, false
		}
		wait := minDuration(20*time.Millisecond, remaining)
		select {
		case <-l.signal:
		case <-time.After(wait):
		}
	}
}

func (l *reliabilityLiveCollector) count(pred func(*client.Message) bool) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := 0
	for _, m := range l.msgs {
		if pred(m) {
			count++
		}
	}
	return count
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func reliabilityCountMessages(msgs []*client.Message, pred func(*client.Message) bool) int {
	count := 0
	for _, m := range msgs {
		if pred(m) {
			count++
		}
	}
	return count
}

func reliabilityTestConfig(dir string) *Config {
	conf := NewConfig()
	conf.CacheFile = filepath.Join(dir, "cache.db")
	conf.CacheStartupQueries = "pragma journal_mode=WAL; pragma synchronous=NORMAL; pragma temp_store=MEMORY;"
	conf.AttachmentCacheDir = filepath.Join(dir, "attachments")
	conf.BaseURL = "http://publish-reliability.local"
	return conf
}

func waitReliabilitySubscriber(t *testing.T, s *Server, topic string) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, tt := range s.allTopics() {
			if tt.ID == topic && tt.SubscribersCount() > 0 {
				return true
			}
		}
		return false
	}, 2*time.Second, 20*time.Millisecond)
}

func waitReliabilityReceiptCount(t *testing.T, c *client.Client, topic, key string, want int) *client.PublishReceipt {
	t.Helper()
	var receipt *client.PublishReceipt
	require.Eventually(t, func() bool {
		var err error
		receipt, err = c.PublishReceipt(topic, key)
		return err == nil && receipt != nil && receipt.DeliveryCount >= want
	}, 3*time.Second, 20*time.Millisecond)
	return receipt
}

// TestServer_PublishReliability_EndToEnd exercises the exact operator scenario from the task:
// real client publishes with quote/backslash bodies, one persistence rejection, live + history
// visibility checks, receipt-loss recovery and idempotent retry, then a reopened server/query.
func TestServer_PublishReliability_EndToEnd(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "attachments"), 0o700))
	report := &publishReliabilityReport{Checks: []string{}}
	t.Cleanup(func() {
		b, _ := json.MarshalIndent(report, "", "  ")
		_ = os.MkdirAll("../artifacts", 0o755)
		_ = os.WriteFile("../artifacts/publish-reliability-verification.json", b, 0o644)
	})
	addCheck := func(name string, ok bool) {
		t.Helper()
		require.True(t, ok, name)
		report.Checks = append(report.Checks, name)
	}

	topic := "rel" + util.RandomString(10)
	report.Topic = topic

	s, err := New(reliabilityTestConfig(dir))
	require.NoError(t, err)
	t.Cleanup(s.Stop)
	h1 := startReliabilityPipeServer(t, s)
	c1 := h1.client

	subscriptionID, err := c1.Subscribe(topic)
	require.NoError(t, err)
	defer c1.Unsubscribe(subscriptionID)
	live1 := newReliabilityLiveCollector(c1)
	waitReliabilitySubscriber(t, s, topic)

	// 1. Legal bodies containing quotes and backslashes are decoded completely from success receipts.
	quoteBody := `He said "hello" and the path is C:\temp\ntfy\readme.txt`
	quoteKey := "quote-" + util.RandomString(16)
	quoteMsg, err := c1.Publish(topic, quoteBody, client.WithPublishID(quoteKey), client.WithNoFirebase())
	require.NoError(t, err)
	require.Equal(t, quoteBody, quoteMsg.Message)
	require.Equal(t, quoteKey, quoteMsg.PublishID)
	quoteLive, ok := live1.wait(func(m *client.Message) bool { return m.PublishID == quoteKey }, 2*time.Second)
	require.True(t, ok)
	require.Equal(t, quoteBody, quoteLive.Message)
	report.QuoteBody = quoteBody
	report.QuoteIdentity = quoteKey
	report.QuoteReceiptBytes = len(quoteMsg.Raw)
	addCheck("quote body round-trips through client receipt and live subscription", quoteMsg.Message == quoteBody && quoteLive.Message == quoteBody)

	escapeBody := strings.Repeat("\"", 1400) + `\\` + strings.Repeat(`\`, 1400)
	escapeKey := "escape-" + util.RandomString(16)
	escapeMsg, err := c1.Publish(topic, escapeBody, client.WithPublishID(escapeKey), client.WithNoFirebase())
	require.NoError(t, err)
	require.Equal(t, escapeBody, escapeMsg.Message)
	require.Equal(t, escapeKey, escapeMsg.PublishID)
	escapeLive, ok := live1.wait(func(m *client.Message) bool { return m.PublishID == escapeKey }, 2*time.Second)
	require.True(t, ok)
	require.Equal(t, escapeBody, escapeLive.Message)
	report.EscapeBodyLength = len(escapeBody)
	report.EscapeReceiptBytes = len(escapeMsg.Raw)
	report.EscapeIdentity = escapeKey
	report.EscapeReceiptTruncated = len(escapeMsg.Raw) > 4096
	addCheck("escaped quote/backslash receipt is not truncated at 4096 bytes", len(escapeMsg.Raw) > 4096 && escapeMsg.Message == escapeBody)

	// 2. Block exactly one message persistence write. The stable-key path persists before fan-out,
	//    so the rejected attempt must not appear on live subscribers or history.
	faultBody := `Persistence fault: "retry" and C:\fault\path`
	faultKey := "fault-" + util.RandomString(16)
	faultCalls := atomic.Int32{}
	s.messageCache.SetAddMessageFault(func(_ []*model.Message) error {
		if faultCalls.Add(1) == 1 {
			return errors.New("injected persistence write failure")
		}
		return nil
	})
	_, faultErr := c1.Publish(topic, faultBody, client.WithPublishID(faultKey), client.WithNoFirebase())
	require.Error(t, faultErr)
	require.Contains(t, faultErr.Error(), `"http":500`)

	failedReceipt, err := c1.PublishReceipt(topic, faultKey)
	require.NoError(t, err)
	require.NotNil(t, failedReceipt)
	require.Equal(t, message.PublishReceiptFailed, failedReceipt.State)
	require.Contains(t, failedReceipt.LastError, "injected persistence write failure")
	faultMessageID := failedReceipt.MessageID

	time.Sleep(300 * time.Millisecond)
	liveDuringFault := live1.count(func(m *client.Message) bool {
		return m.PublishID == faultKey || m.ID == faultMessageID || m.Message == faultBody
	})
	require.Equal(t, 0, liveDuringFault)
	historyDuringFault, err := c1.Poll(topic, client.WithSinceAll())
	require.NoError(t, err)
	historyDuringFaultCount := reliabilityCountMessages(historyDuringFault, func(m *client.Message) bool {
		return m.ID == faultMessageID || m.Message == faultBody
	})
	require.Equal(t, 0, historyDuringFaultCount)
	report.Fault = map[string]any{
		"key":                         faultKey,
		"server_message_id":           faultMessageID,
		"client_error":                faultErr.Error(),
		"receipt_state":               failedReceipt.State,
		"receipt_last_error":          failedReceipt.LastError,
		"live_copies_during_block":    liveDuringFault,
		"history_copies_during_block": historyDuringFaultCount,
	}
	addCheck("persistence rejection is visible as failed receipt and absent from live/history", failedReceipt.State == "failed" && liveDuringFault == 0 && historyDuringFaultCount == 0)

	// 3. Restore writes. Simulate loss/truncation of the first successful client acknowledgement,
	//    then query the stable identity and retry it; idempotent replay must not fan out again.
	h1.transport.corruptNext.Store(true)
	_, lostAckErr := c1.Publish(topic, faultBody, client.WithPublishID(faultKey), client.WithNoFirebase())
	require.Error(t, lostAckErr)
	faultLive, ok := live1.wait(func(m *client.Message) bool {
		return m.PublishID == faultKey || m.ID == faultMessageID || m.Message == faultBody
	}, 2*time.Second)
	require.True(t, ok)
	require.Equal(t, faultBody, faultLive.Message)

	afterLoss, err := c1.PublishReceipt(topic, faultKey)
	require.NoError(t, err)
	require.NotNil(t, afterLoss)
	require.Equal(t, message.PublishReceiptDelivered, afterLoss.State)
	require.NotNil(t, afterLoss.Message)
	require.Equal(t, faultMessageID, afterLoss.MessageID)
	require.Equal(t, faultLive.ID, faultMessageID)
	deliveredReceipt := waitReliabilityReceiptCount(t, c1, topic, faultKey, 1)
	require.False(t, h1.transport.corruptNext.Load())

	replayMsg, err := c1.Publish(topic, faultBody, client.WithPublishID(faultKey), client.WithNoFirebase())
	require.NoError(t, err)
	require.Equal(t, faultKey, replayMsg.PublishID)
	require.Equal(t, faultMessageID, replayMsg.ID)
	time.Sleep(300 * time.Millisecond)
	liveFaultCopies := live1.count(func(m *client.Message) bool {
		return m.PublishID == faultKey || m.ID == faultMessageID || m.Message == faultBody
	})
	require.Equal(t, 1, liveFaultCopies)
	historyAfterRetry, err := c1.Poll(topic, client.WithSinceAll())
	require.NoError(t, err)
	historyIDCopies := reliabilityCountMessages(historyAfterRetry, func(m *client.Message) bool { return m.ID == faultMessageID })
	historyBodyCopies := reliabilityCountMessages(historyAfterRetry, func(m *client.Message) bool { return m.Message == faultBody })
	require.Equal(t, 1, historyIDCopies)
	require.Equal(t, 1, historyBodyCopies)
	report.Recovery = map[string]any{
		"truncated_ack_error":                lostAckErr.Error(),
		"receipt_after_lost_ack":             afterLoss.State,
		"delivery_count_before_reopen":       deliveredReceipt.DeliveryCount,
		"retry_message_id":                   replayMsg.ID,
		"live_copies_after_idempotent_retry": liveFaultCopies,
		"history_id_copies":                  historyIDCopies,
		"history_body_copies":                historyBodyCopies,
	}
	addCheck("lost acknowledgement is reconciled by stable query and retry creates no duplicate", liveFaultCopies == 1 && historyIDCopies == 1 && historyBodyCopies == 1)

	// 4. Reopen the server against the same SQLite database and query the identity again.
	h1.close()
	s.Stop()
	s2, err := New(reliabilityTestConfig(dir))
	require.NoError(t, err)
	t.Cleanup(s2.Stop)
	h2 := startReliabilityPipeServer(t, s2)
	c2 := h2.client

	reconnectSubID, err := c2.Subscribe(topic, client.WithSinceAll())
	require.NoError(t, err)
	defer c2.Unsubscribe(reconnectSubID)
	live2 := newReliabilityLiveCollector(c2)
	waitReliabilitySubscriber(t, s2, topic)
	reconnectFault, ok := live2.wait(func(m *client.Message) bool {
		return m.ID == faultMessageID && m.Message == faultBody
	}, 3*time.Second)
	require.True(t, ok)

	reopenedReceipt, err := c2.PublishReceipt(topic, faultKey)
	require.NoError(t, err)
	require.NotNil(t, reopenedReceipt)
	require.Equal(t, message.PublishReceiptDelivered, reopenedReceipt.State)
	require.Equal(t, faultMessageID, reopenedReceipt.MessageID)
	require.NotNil(t, reopenedReceipt.Message)
	require.Equal(t, faultBody, reopenedReceipt.Message.Message)
	require.GreaterOrEqual(t, reopenedReceipt.DeliveryCount, 1)
	reopenedHistory, err := c2.Poll(topic, client.WithSinceAll())
	require.NoError(t, err)
	reopenedIDCopies := reliabilityCountMessages(reopenedHistory, func(m *client.Message) bool { return m.ID == faultMessageID })
	require.Equal(t, 1, reopenedIDCopies)
	report.Reopen = map[string]any{
		"receipt_state":          reopenedReceipt.State,
		"publish_identity":       faultKey,
		"message_id":             reopenedReceipt.MessageID,
		"delivery_count":         reopenedReceipt.DeliveryCount,
		"reconnect_history_seen": reconnectFault.ID == faultMessageID,
		"history_id_copies":      reopenedIDCopies,
	}
	addCheck("reopened query preserves publish identity, delivery count and one history copy", reopenedReceipt.State == "delivered" && reopenedReceipt.DeliveryCount >= 1 && reopenedIDCopies == 1)

	// 5. Normal short text remains available after the reliability changes.
	normalBody := "正常短文本继续可用 " + util.RandomString(8)
	normalKey := "normal-" + util.RandomString(16)
	normalMsg, err := c2.Publish(topic, normalBody, client.WithPublishID(normalKey), client.WithNoFirebase())
	require.NoError(t, err)
	require.Equal(t, normalBody, normalMsg.Message)
	normalLive, ok := live2.wait(func(m *client.Message) bool { return m.PublishID == normalKey }, 2*time.Second)
	require.True(t, ok)
	require.Equal(t, normalBody, normalLive.Message)
	normalReceipt := waitReliabilityReceiptCount(t, c2, topic, normalKey, 1)
	report.NormalText = map[string]any{
		"key":            normalKey,
		"message_id":     normalMsg.ID,
		"live_received":  normalLive.Message == normalBody,
		"delivery_count": normalReceipt.DeliveryCount,
	}
	addCheck("normal short text publish/subscribe still works", normalLive.Message == normalBody && normalReceipt.DeliveryCount >= 1)

	// 6. Automatic attachment conversion for an over-4-KiB UTF-8 body still works and is downloadable.
	attachTopic := "att" + util.RandomString(8)
	attachBody := strings.Repeat("automatic attachment conversion line 0123456789\n", 120)
	attachKey := "attach-" + util.RandomString(16)
	attachSubID, err := c2.Subscribe(attachTopic)
	require.NoError(t, err)
	defer c2.Unsubscribe(attachSubID)
	waitReliabilitySubscriber(t, s2, attachTopic)
	attachMsg, err := c2.Publish(attachTopic, attachBody, client.WithPublishID(attachKey), client.WithNoFirebase())
	require.NoError(t, err)
	require.NotNil(t, attachMsg.Attachment)
	require.NotEmpty(t, attachMsg.Attachment.Name)
	require.Contains(t, attachMsg.Attachment.URL, "/file/")
	attachLive, ok := live2.wait(func(m *client.Message) bool { return m.PublishID == attachKey }, 2*time.Second)
	require.True(t, ok)
	require.NotNil(t, attachLive.Attachment)
	require.Equal(t, attachMsg.Attachment.URL, attachLive.Attachment.URL)
	downloadResp, err := c2.HTTPClient().Get(attachMsg.Attachment.URL)
	require.NoError(t, err)
	defer downloadResp.Body.Close()
	require.Equal(t, http.StatusOK, downloadResp.StatusCode)
	downloaded, err := io.ReadAll(downloadResp.Body)
	require.NoError(t, err)
	require.Equal(t, attachBody, string(downloaded))
	attachReceipt := waitReliabilityReceiptCount(t, c2, attachTopic, attachKey, 1)
	report.AttachmentConversion = map[string]any{
		"key":             attachKey,
		"message_id":      attachMsg.ID,
		"attachment_name": attachMsg.Attachment.Name,
		"attachment_url":  attachMsg.Attachment.URL,
		"body_bytes":      len(attachBody),
		"download_bytes":  len(downloaded),
		"bytes_match":     string(downloaded) == attachBody,
		"delivery_count":  attachReceipt.DeliveryCount,
	}
	addCheck("oversized text is automatically converted to a downloadable attachment", string(downloaded) == attachBody && attachReceipt.DeliveryCount >= 1)

	report.OK = true
	t.Logf("publish reliability E2E report: %+v", report)
}
