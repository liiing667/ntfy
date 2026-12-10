package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/model"
)

const reconnectTestBody = "0123456789" // Exactly the 10-byte workload in the acceptance scenario.

type reconnectSafeRecorder struct {
	mu sync.Mutex
	rr *httptest.ResponseRecorder
}

func newReconnectSafeRecorder() *reconnectSafeRecorder {
	return &reconnectSafeRecorder{rr: httptest.NewRecorder()}
}

func (r *reconnectSafeRecorder) Header() http.Header { return r.rr.Header() }

func (r *reconnectSafeRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rr.Write(p)
}

func (r *reconnectSafeRecorder) WriteHeader(statusCode int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rr.WriteHeader(statusCode)
}

func (r *reconnectSafeRecorder) Flush() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rr.Flush()
}

func (r *reconnectSafeRecorder) bodyString() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rr.Body.String()
}

func newReconnectTestServer(t *testing.T) *Server {
	t.Helper()
	conf := NewConfig()
	conf.CacheFile = filepath.Join(t.TempDir(), "cache.db")
	conf.CacheStartupQueries = "pragma journal_mode = WAL; pragma synchronous = normal; pragma temp_store = memory;"
	conf.AttachmentCacheDir = t.TempDir()
	conf.TemplateDir = t.TempDir()
	conf.KeepaliveInterval = time.Hour
	s, err := New(conf)
	require.NoError(t, err)
	t.Cleanup(s.Stop)
	return s
}

func publishReconnectTestMessage(t *testing.T, s *Server, topic, body string) *model.Message {
	t.Helper()
	req := httptest.NewRequest(http.MethodPut, "/"+topic, strings.NewReader(body))
	req.RemoteAddr = "192.0.2.10:1234"
	rr := httptest.NewRecorder()
	s.handle(rr, req)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	m := &model.Message{}
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), m))
	return m
}

func openReconnectTestStream(t *testing.T, s *Server, target string) (*reconnectSafeRecorder, context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rr := newReconnectSafeRecorder()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	req.RemoteAddr = "192.0.2.10:1234"
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.handle(rr, req)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("reconnect subscription handler did not stop")
		}
	})
	return rr, cancel, done
}

func waitForReconnectMessage(t *testing.T, rr *reconnectSafeRecorder, id string, timeout time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	deadline := start.Add(timeout)
	for time.Now().Before(deadline) {
		if strings.Contains(rr.bodyString(), `"id":"`+id+`"`) {
			return time.Since(start)
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("message %s was not replayed within %v; body=%s", id, timeout, rr.bodyString())
	return 0
}

func countReconnectMessageIDs(t *testing.T, body, id string) int {
	t.Helper()
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(body), "\n") {
		if line == "" {
			continue
		}
		var msg model.Message
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			continue // SSE framing is not used by the JSON endpoint in this test.
		}
		if msg.Event == model.MessageEvent && msg.ID == id {
			count++
		}
	}
	return count
}

// TestServer_Reconnect_AllHistoryReplayAndTailDeliverOnce reproduces the reported race:
// the message is already in the cache when the reconnecting stream replays all history,
// and the tail later reads the same committed row. Both paths must reach the one new
// connection only once.
func TestServer_Reconnect_AllHistoryReplayAndTailDeliverOnce(t *testing.T) {
	t.Parallel()
	s := newReconnectTestServer(t)
	const topicName = "reconnect-exactly-once"
	m := publishReconnectTestMessage(t, s, topicName, reconnectTestBody)

	rr, cancel, done := openReconnectTestStream(t, s, "/"+topicName+"/json?since=all")
	firstReplayLatency := waitForReconnectMessage(t, rr, m.ID, 500*time.Millisecond)
	t.Logf("first cached replay arrived after %v", firstReplayLatency)

	topic, err := s.topicFromID(nil, topicName)
	require.NoError(t, err)

	// The background tail has a one-second poll interval. Explicitly exercise the same
	// PublishMissed path after the cache replay has claimed the connection's ID.
	require.Equal(t, 0, topic.PublishMissed([]*model.Message{m}))

	// Let the real tail loop run as well; its read can otherwise race the explicit call.
	time.Sleep(1200 * time.Millisecond)

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("subscription handler did not stop")
	}
	require.Equal(t, 1, countReconnectMessageIDs(t, rr.bodyString(), m.ID), "body=%s", rr.bodyString())
}

// TestTopic_ClaimReplayAndDeliverAreExclusive verifies the per-connection ledger directly.
func TestTopic_ClaimReplayAndDeliverAreExclusive(t *testing.T) {
	t.Parallel()
	to := newTopic("reconnect-topic")
	received := make(chan *model.Message, 1)
	subscriberID := to.Subscribe(func(_ *visitor, m *model.Message) error {
		received <- m
		return nil
	}, nil, func() {})
	m := model.NewDefaultMessage("reconnect-topic", reconnectTestBody)

	require.True(t, to.ClaimReplay(subscriberID, m))
	require.False(t, to.ClaimReplay(subscriberID, m))
	require.Equal(t, 0, to.PublishMissed([]*model.Message{m}))

	select {
	case msg := <-received:
		t.Fatalf("topic delivery ran after replay claim: %+v", msg)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestServer_Reconnect_SecondReconnectStillOneCopy checks the later reconnect described in
// the report: a fresh connection gets the cached history once, without the old tail cursor
// replaying the message again.
func TestServer_Reconnect_SecondReconnectStillOneCopy(t *testing.T) {
	t.Parallel()
	s := newReconnectTestServer(t)
	const topicName = "reconnect-second"
	m := publishReconnectTestMessage(t, s, topicName, reconnectTestBody)

	rr1, cancel1, done1 := openReconnectTestStream(t, s, "/"+topicName+"/json?since=all")
	waitForReconnectMessage(t, rr1, m.ID, time.Second)
	time.Sleep(1200 * time.Millisecond) // Let the tail pass the published row.
	cancel1()
	<-done1

	rr2, cancel2, done2 := openReconnectTestStream(t, s, "/"+topicName+"/json?since=all")
	waitForReconnectMessage(t, rr2, m.ID, time.Second)
	time.Sleep(1200 * time.Millisecond)
	cancel2()
	<-done2

	require.Equal(t, 1, countReconnectMessageIDs(t, rr1.bodyString(), m.ID), "first body=%s", rr1.bodyString())
	require.Equal(t, 1, countReconnectMessageIDs(t, rr2.bodyString(), m.ID), "second body=%s", rr2.bodyString())
}
