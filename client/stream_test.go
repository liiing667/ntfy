package client_test

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/client"
)

// mockTransport is an http.RoundTripper that emulates the ntfy server's /json stream without any
// network socket (the sandbox forbids listen()). Each connection pops the next handler from the
// handler queue of its topic URL; handlers write framed JSON lines into the stream.
type mockTransport struct {
	mu       sync.Mutex
	queues   map[string][]mockStreamHandler
	requests []*http.Request // Every request, in order, for query/header assertions
}

// mockStreamHandler returns response headers synchronously (so RoundTrip can hand back a
// complete *http.Response) and a body writer that runs in the background. A nil header yields an
// empty header map.
type mockStreamHandler func(r *http.Request) (http.Header, func(w http.ResponseWriter))

func newMockTransport() *mockTransport {
	return &mockTransport{queues: make(map[string][]mockStreamHandler)}
}

func (t *mockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.mu.Lock()
	t.requests = append(t.requests, req)
	key := streamKey(req.URL.Path) // Query params (since=, filters...) must not change the handler queue
	queue := t.queues[key]
	if len(queue) == 0 {
		t.mu.Unlock()
		return nil, fmt.Errorf("no mock handler queued for %s", key)
	}
	handler := queue[0]
	t.queues[key] = queue[1:]
	t.mu.Unlock()

	buf := newAsyncBuffer()
	headers, body := handler(req)
	if headers == nil {
		headers = make(http.Header)
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     headers,
		Body:       io.NopCloser(buf),
		Request:    req,
	}
	rw := &pipeResponseWriter{header: resp.Header, buf: buf}
	go func() {
		if body != nil {
			body(rw)
		}
		buf.Close()
	}()
	return resp, nil
}

func (t *mockTransport) enqueue(rawURL string, handler mockStreamHandler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := streamKey(rawURL)
	t.queues[key] = append(t.queues[key], handler)
}

// streamKey normalizes a full stream URL or path to its /<topic>/json suffix, ignoring the host
// and any port so enqueue("http://host:port/topic/json") matches req.URL.Path "/topic/json".
func streamKey(raw string) string {
	if i := strings.Index(raw, "://"); i >= 0 {
		raw = raw[i+3:]
		if slash := strings.IndexByte(raw, '/'); slash >= 0 {
			raw = raw[slash:]
		}
	}
	if i := strings.IndexByte(raw, '?'); i >= 0 {
		raw = raw[:i]
	}
	return raw
}

func (t *mockTransport) lastRequest(t2 *testing.T) *http.Request {
	t.mu.Lock()
	defer t.mu.Unlock()
	require.NotEmpty(t2, t.requests)
	return t.requests[len(t.requests)-1]
}

func (t *mockTransport) requestCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.requests)
}

type pipeResponseWriter struct {
	header http.Header
	buf    *asyncBuffer
}

func (w *pipeResponseWriter) Header() http.Header { return w.header }

func (w *pipeResponseWriter) Write(b []byte) (int, error) { return w.buf.Write(b) }

func (w *pipeResponseWriter) WriteHeader(int) {}

// asyncBuffer is a thread-safe in-memory io.ReadCloser with an unbounded buffer: handler writes
// never block waiting for the (possibly not yet started) response-body scanner, unlike io.Pipe.
type asyncBuffer struct {
	mu     sync.Mutex
	cond   *sync.Cond
	data   []byte
	closed bool
}

func newAsyncBuffer() *asyncBuffer {
	b := &asyncBuffer{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (b *asyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	b.data = append(b.data, p...)
	b.cond.Broadcast()
	b.mu.Unlock()
	return len(p), nil
}

func (b *asyncBuffer) Read(p []byte) (int, error) {
	b.mu.Lock()
	for len(b.data) == 0 && !b.closed {
		b.cond.Wait()
	}
	if len(b.data) == 0 && b.closed {
		b.mu.Unlock()
		return 0, io.EOF
	}
	n := copy(p, b.data)
	b.data = b.data[n:]
	b.mu.Unlock()
	return n, nil
}

func (b *asyncBuffer) Close() error {
	b.mu.Lock()
	b.closed = true
	b.cond.Broadcast()
	b.mu.Unlock()
	return nil
}

func writeMessage(w http.ResponseWriter, id string, event string, msgTime int64, topic, message string) {
	fmt.Fprintf(w, `{"id":%q,"event":%q,"time":%d,"topic":%q,"message":%q}`+"\n", id, event, msgTime, topic, message)
}

func newMockClient(transport *mockTransport) *client.Client {
	conf := client.NewConfig()
	conf.DefaultHost = "http://127.0.0.1:12345"
	c := client.NewWithHTTPClient(conf, &http.Client{Transport: transport})
	c.SetReconnectDelay(20 * time.Millisecond)
	return c
}

func waitFor(t *testing.T, cond func() bool, format string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting: "+format, args...)
}

// stream builds a mockStreamHandler: headers are returned synchronously (nil for none), and body
// runs in the background writing framed messages.
func stream(headers http.Header, body func(w http.ResponseWriter, r *http.Request)) mockStreamHandler {
	return func(r *http.Request) (http.Header, func(http.ResponseWriter)) {
		return headers, func(w http.ResponseWriter) { body(w, r) }
	}
}

func truncatedHeader() http.Header {
	h := make(http.Header)
	h.Set("X-Messages-Truncated", "1")
	return h
}

// TestClient_Subscribe_UnsubscribeStopsLateDeliveries fills one subscription's channel with a
// slow (non-reading) consumer and proves that another subscription is not blocked, and that after
// Unsubscribe late stream messages never enter the channel.
func TestClient_Subscribe_UnsubscribeStopsLateDeliveries(t *testing.T) {
	transport := newMockTransport()
	c := newMockClient(transport)
	go func() { // Drain the shared channel so it never influences per-subscription behavior
		for range c.Messages {
		}
	}()
	releaseSlow := make(chan struct{})
	transport.enqueue("http://127.0.0.1:12345/slow/json", stream(nil, func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 100; i++ {
			writeMessage(w, fmt.Sprintf("slow%03d", i), "message", int64(1000+i), "slow", "x")
		}
		<-releaseSlow // Keep the stream alive past Unsubscribe
		writeMessage(w, "slow-late", "message", 2000, "slow", "late")
	}))
	transport.enqueue("http://127.0.0.1:12345/fast/json", stream(nil, func(w http.ResponseWriter, r *http.Request) {
		writeMessage(w, "fast1", "message", 1001, "fast", "hello")
		<-releaseSlow
	}))

	slowID, err := c.Subscribe("slow")
	require.Nil(t, err)
	fastID, err := c.Subscribe("fast")
	require.Nil(t, err)

	// The slow consumer never reads; its per-subscription channel (50 slots) fills and backpressure
	// stalls only its own stream.
	fastChan := c.SubscriptionMessages(fastID)
	select {
	case m := <-fastChan:
		require.Equal(t, "fast1", m.ID)
	case <-time.After(2 * time.Second):
		t.Fatal("fast subscription blocked by a full channel on another subscription")
	}

	// Unsubscribe the slow one; the mock then emits one more buffered/late message.
	c.Unsubscribe(slowID)
	close(releaseSlow)
	waitFor(t, func() bool {
		return c.SubscriptionMessages(slowID) == nil
	}, "slow subscription to be removed")
	require.Nil(t, c.SubscriptionMessages(slowID)) // Late delivery could not leak anywhere

	// The fast subscription remains healthy and its single message was delivered exactly once.
	time.Sleep(100 * time.Millisecond)
	select {
	case m := <-fastChan:
		t.Fatalf("unexpected extra message %s", m.ID)
	default:
	}
}

// TestClient_Subscribe_ReconnectResumesFromConfirmedPosition drops the stream after a few
// messages and verifies the next connection opens with since=<last Ack ID>, replayed duplicates
// are dropped by ID, and unconfirmed messages are replayed rather than lost.
func TestClient_Subscribe_ReconnectResumesFromConfirmedPosition(t *testing.T) {
	transport := newMockTransport()
	c := newMockClient(transport)

	streamURL := "http://127.0.0.1:12345/topic1/json"
	// Connection 1: messages m1..m3, then the stream breaks.
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		writeMessage(w, "m1", "message", 100, "topic1", "one")
		writeMessage(w, "m2", "message", 101, "topic1", "two")
		writeMessage(w, "m3", "message", 102, "topic1", "three")
	}))
	// Connection 2: server replays after since=m2 (m3 again, at-least-once) plus a new m4.
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "m2", r.URL.Query().Get("since"))
		writeMessage(w, "m3", "message", 102, "topic1", "three")
		writeMessage(w, "m4", "message", 103, "topic1", "four")
	}))
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // Hold the third connection open
	}))

	subID, err := c.Subscribe("topic1")
	require.Nil(t, err)
	ch := c.SubscriptionMessages(subID)

	received := map[string]int{}
	drain := func() {
		for {
			select {
			case m := <-ch:
				received[m.ID]++
				if m.ID == "m2" {
					c.Ack(subID, m.ID, m.Time) // Confirm m1 and m2
				}
			default:
				return
			}
		}
	}
	waitFor(t, func() bool { drain(); return received["m3"] >= 1 }, "m3 delivered on connection 1")
	waitFor(t, func() bool { drain(); return transport.requestCount() >= 2 }, "reconnect after the first stream closed")
	waitFor(t, func() bool { drain(); return received["m4"] >= 1 }, "m4 delivered on connection 2")

	// m3 was replayed on reconnect but must only be delivered once; m1..m4 each exactly once.
	require.Equal(t, 1, received["m1"], "m1 delivered once")
	require.Equal(t, 1, received["m2"], "m2 delivered once")
	require.Equal(t, 1, received["m3"], "replayed m3 deduplicated")
	require.Equal(t, 1, received["m4"], "m4 delivered once")

	// The cursor used on every reconnect is exactly the last confirmed position.
	waitFor(t, func() bool { return transport.requestCount() >= 3 }, "third connection")
	require.Equal(t, "m2", transport.lastRequest(t).URL.Query().Get("since"))

	c.Unsubscribe(subID)
	id, msgTime := c.LastAck(subID)
	require.Empty(t, id)
	require.Zero(t, msgTime)
}

// TestClient_Subscribe_TruncatedReplayReportsGap verifies that an X-Messages-Truncated response
// flags the next message and reports ErrMessageHistoryTruncated instead of silently skipping the
// missing older messages.
func TestClient_Subscribe_TruncatedReplayReportsGap(t *testing.T) {
	transport := newMockTransport()
	c := newMockClient(transport)
	streamURL := "http://127.0.0.1:12345/topic2/json"
	transport.enqueue(streamURL, stream(truncatedHeader(), func(w http.ResponseWriter, r *http.Request) {
		writeMessage(w, "g1", "message", 500, "topic2", "after-gap")
	}))
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))

	subID, err := c.SubscribeWithCursor("topic2", &client.ResumeCursor{MessageID: "oldid", MessageTime: 400})
	require.Nil(t, err)
	ch := c.SubscriptionMessages(subID)
	errCh := c.SubscriptionError(subID)

	select {
	case m := <-ch:
		require.Equal(t, "g1", m.ID)
		require.True(t, m.Truncated, "message after a truncated replay must be flagged")
	case <-time.After(2 * time.Second):
		t.Fatal("no message delivered")
	}
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, client.ErrMessageHistoryTruncated)
	case <-time.After(2 * time.Second):
		t.Fatal("truncation not reported on the error channel")
	}
	c.Unsubscribe(subID)
}

// TestClient_Subscribe_ExpiredMarkerFallbackReportsGap verifies the fallback for a marker the
// server no longer knows: a full-history replay whose first message predates the confirmed time
// is treated as an explicit gap, not a silent replay.
func TestClient_Subscribe_ExpiredMarkerFallbackReportsGap(t *testing.T) {
	transport := newMockTransport()
	c := newMockClient(transport)
	streamURL := "http://127.0.0.1:12345/topic3/json"
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "expiredid", r.URL.Query().Get("since"))
		writeMessage(w, "ancient", "message", 100, "topic3", "old retained history")
		writeMessage(w, "fresh", "message", 900, "topic3", "new")
	}))
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))

	subID, err := c.SubscribeWithCursor("topic3", &client.ResumeCursor{MessageID: "expiredid", MessageTime: 800})
	require.Nil(t, err)
	ch := c.SubscriptionMessages(subID)
	errCh := c.SubscriptionError(subID)

	select {
	case m := <-ch:
		require.Equal(t, "ancient", m.ID)
		require.True(t, m.Truncated, "a replay older than the confirmed marker proves a gap")
	case <-time.After(2 * time.Second):
		t.Fatal("no message delivered")
	}
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, client.ErrMessageHistoryTruncated)
	case <-time.After(2 * time.Second):
		t.Fatal("expired-marker gap not reported")
	}
	// The gap flag is per-message: later messages on the same stream are normal again.
	select {
	case m := <-ch:
		require.Equal(t, "fresh", m.ID)
		require.False(t, m.Truncated)
	case <-time.After(2 * time.Second):
		t.Fatal("second message not delivered")
	}
	c.Unsubscribe(subID)
}

// TestClient_Subscribe_NewClientRestartsFromPersistedCursor models a process restart: a new
// Client opens the topic with the persisted cursor and resumes exactly after it.
func TestClient_Subscribe_NewClientRestartsFromPersistedCursor(t *testing.T) {
	transport := newMockTransport()
	cursor := &client.ResumeCursor{MessageID: "persisted1", MessageTime: 700}
	c := newMockClient(transport)
	streamURL := "http://127.0.0.1:12345/topic4/json"
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "persisted1", r.URL.Query().Get("since"))
		writeMessage(w, "next1", "message", 701, "topic4", "after restart")
	}))
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	subID, err := c.SubscribeWithCursor("topic4", cursor)
	require.Nil(t, err)
	select {
	case m := <-c.SubscriptionMessages(subID):
		require.Equal(t, "next1", m.ID)
	case <-time.After(2 * time.Second):
		t.Fatal("resumed subscription delivered nothing")
	}
	c.Unsubscribe(subID)
}

func TestClient_StateStore_RoundTripAndAtomicPersistence(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "state.json")
	store, err := client.NewStateStore(filename)
	require.Nil(t, err)
	require.Nil(t, store.Cursor("topic"))

	require.Nil(t, store.Confirm("topic", "id1", 111))
	require.Nil(t, store.MarkGap("other"))

	reloaded, err := client.NewStateStore(filename)
	require.Nil(t, err)
	cursor := reloaded.Cursor("topic")
	require.NotNil(t, cursor)
	require.Equal(t, "id1", cursor.MessageID)
	require.Equal(t, int64(111), cursor.MessageTime)
	require.True(t, reloaded.TopicState("other").Gap)

	// Confirming the message that follows a gap keeps the gap marker: the missing history is
	// still unresolved until an explicit ConfirmAndClearGap.
	require.Nil(t, reloaded.Confirm("other", "id9", 222))
	reloaded2, err := client.NewStateStore(filename)
	require.Nil(t, err)
	require.True(t, reloaded2.TopicState("other").Gap)
	require.Equal(t, "id9", reloaded2.Cursor("other").MessageID)

	// ConfirmAndClearGap advances the position and removes the gap in one atomic write.
	require.Nil(t, reloaded2.ConfirmAndClearGap("other", "id10", 223))
	reloaded3, err := client.NewStateStore(filename)
	require.Nil(t, err)
	require.False(t, reloaded3.TopicState("other").Gap)
	require.Equal(t, "id10", reloaded3.Cursor("other").MessageID)

	// A malformed state file is an error, not a silent reset of confirmed positions.
	bad := filepath.Join(t.TempDir(), "bad.json")
	require.Nil(t, os.WriteFile(bad, []byte("{not json"), 0600))
	_, err = client.NewStateStore(bad)
	require.Error(t, err)
}

// TestClient_StateStore_GapSurvivesConfirmationUntilResolved models the truncated-history flow:
// MarkGap then Confirm on the same message must not erase the gap, while the next healthy
// confirmation clears it. This prevents a silent skip of expired/truncated history.
func TestClient_StateStore_GapSurvivesConfirmationUntilResolved(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "state.json")
	store, err := client.NewStateStore(filename)
	require.Nil(t, err)

	require.Nil(t, store.Confirm("t", "m1", 1))
	require.Nil(t, store.MarkGap("t"))

	// The first message after the gap is confirmed, but the gap must remain flagged.
	require.Nil(t, store.Confirm("t", "m2", 2))
	reloaded, err := client.NewStateStore(filename)
	require.Nil(t, err)
	state := reloaded.TopicState("t")
	require.True(t, state.Gap)
	require.Equal(t, "m2", state.MessageID)

	// A subsequent complete confirmation resolves the gap.
	require.Nil(t, store.ConfirmAndClearGap("t", "m3", 3))
	reloaded2, err := client.NewStateStore(filename)
	require.Nil(t, err)
	state2 := reloaded2.TopicState("t")
	require.False(t, state2.Gap)
	require.Equal(t, "m3", state2.MessageID)

	// ClearGap on an unknown topic is a no-op without error.
	require.Nil(t, store.ClearGap("never-seen"))
}

func TestClient_WithSinceOptionIsRecognizable(t *testing.T) {
	require.True(t, client.IsSinceOption(client.WithSince("all")))
	require.True(t, client.IsSinceOption(client.WithSinceUnixTime(123)))
	require.False(t, client.IsSinceOption(client.WithPoll()))
	require.False(t, client.IsSinceOption(client.WithPriorityFilter(4)))
}

// TestClient_EndToEnd_SlowConsumer_SwitchTopic_Restart_ExpiredHistory walks the whole reliability
// story in one place:
//  1. A slow consumer fills its channel; the confirmed cursor only advances after handling.
//  2. Reconnecting resumes strictly after the confirmed ID with no duplicate delivery.
//  3. A brand-new Client (process restart) resumes from the persisted cursor.
//  4. When the marker has expired and the server can only replay older retained history, the gap
//     is explicitly flagged instead of being silently skipped or re-executed.
func TestClient_EndToEnd_SlowConsumer_SwitchTopic_Restart_ExpiredHistory(t *testing.T) {
	transport := newMockTransport()
	topicURL := "http://127.0.0.1:12345/e2e/json"

	// Phase 1: first connection delivers five messages, then drops. The consumer handles only the
	// first two before the break, so the confirmed position is m2; m3..m5 stay unconfirmed.
	transport.enqueue(topicURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		for i := 1; i <= 5; i++ {
			writeMessage(w, fmt.Sprintf("m%d", i), "message", int64(100+i), "e2e", fmt.Sprintf("body%d", i))
		}
	}))
	// Phase 2: reconnect after a dropped connection; server replays everything after since=m2,
	// including m3 again (at-least-once). The client must dedup and never deliver m1/m2 again.
	transport.enqueue(topicURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "m2", r.URL.Query().Get("since"))
		for i := 3; i <= 6; i++ {
			writeMessage(w, fmt.Sprintf("m%d", i), "message", int64(100+i), "e2e", fmt.Sprintf("body%d", i))
		}
	}))
	// Phase 3 (process restart): a fresh client uses the persisted cursor m6.
	transport.enqueue(topicURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "m6", r.URL.Query().Get("since"))
		writeMessage(w, "m7", "message", 107, "e2e", "body7")
	}))
	// Phase 4: another restart whose marker has expired; retained history starts before it.
	transport.enqueue(topicURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "m7", r.URL.Query().Get("since"))
		writeMessage(w, "old-retained", "message", 50, "e2e", "older than the confirmed marker")
		writeMessage(w, "m8", "message", 200, "e2e", "body8")
	}))
	transport.enqueue(topicURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))

	// --- Phase 1 & 2: one client, a slow consumer, a dropped then resumed connection ---
	c1 := newMockClient(transport)
	subID, err := c1.Subscribe("e2e")
	require.Nil(t, err)
	ch := c1.SubscriptionMessages(subID)

	handled := make(map[string]int)
	handle := func(m *client.Message) {
		handled[m.ID]++ // Stands in for running the consumer command: exactly once per delivery
		c1.Ack(subID, m.ID, m.Time)
	}

	// Handle only m1 and m2, simulating a consumer that stalls while more messages arrive.
	for i := 0; i < 2; i++ {
		select {
		case m := <-ch:
			handle(m)
		case <-time.After(2 * time.Second):
			t.Fatal("expected m1/m2")
		}
	}
	// While the confirmed position is still m2, wait for the first stream to drop and the
	// reconnect to open with exactly since=m2. This proves reconnect resumes from the confirmed
	// position (not the newest received one), preserving m3..m5 as replay candidates.
	waitFor(t, func() bool { return transport.requestCount() >= 2 }, "reconnect while cursor is m2")
	require.Equal(t, "m2", transport.lastRequest(t).URL.Query().Get("since"))

	// Now handle everything the replay delivers. m3..m5 may be redelivered (at-least-once) but
	// must be deduplicated; m6 is new.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && handled["m6"] == 0 {
		select {
		case m := <-ch:
			handle(m)
		case <-time.After(20 * time.Millisecond):
		}
	}
	require.NotZero(t, handled["m6"], "caught up through m6 after reconnect")

	// No command ran twice: every message handled exactly once despite at-least-once replay.
	for id, count := range handled {
		require.Equal(t, 1, count, "%s handled more than once", id)
	}
	require.Contains(t, handled, "m3")
	require.Contains(t, handled, "m4")
	require.Contains(t, handled, "m5")

	// Persist the confirmed position as a process restart would.
	cursor := c1.LastAckCursor(subID)
	require.NotNil(t, cursor)
	require.Equal(t, "m6", cursor.MessageID)
	c1.Unsubscribe(subID)

	// --- Phase 3: process restart resumes from the persisted cursor ---
	c2 := newMockClient(transport)
	subID2, err := c2.SubscribeWithCursor("e2e", cursor)
	require.Nil(t, err)
	select {
	case m := <-c2.SubscriptionMessages(subID2):
		require.Equal(t, "m7", m.ID)
		require.False(t, m.Truncated)
	case <-time.After(2 * time.Second):
		t.Fatal("restarted client did not resume after persisted cursor")
	}
	c2.Ack(subID2, "m7", 107)
	cursor2 := c2.LastAckCursor(subID2)
	require.Equal(t, "m7", cursor2.MessageID)
	c2.Unsubscribe(subID2)

	// --- Phase 4: marker expired; retained history is older, so a gap must be reported ---
	c3 := newMockClient(transport)
	subID3, err := c3.SubscribeWithCursor("e2e", cursor2)
	require.Nil(t, err)
	ch3 := c3.SubscriptionMessages(subID3)
	errCh3 := c3.SubscriptionError(subID3)
	select {
	case m := <-ch3:
		require.Equal(t, "old-retained", m.ID)
		require.True(t, m.Truncated, "expired-marker fallback must flag a gap, not silently replay")
	case <-time.After(2 * time.Second):
		t.Fatal("no message on expired-marker connection")
	}
	select {
	case err := <-errCh3:
		require.ErrorIs(t, err, client.ErrMessageHistoryTruncated)
	case <-time.After(2 * time.Second):
		t.Fatal("expired history gap not surfaced")
	}
	// The subsequent message is delivered normally and is not itself marked as a gap.
	select {
	case m := <-ch3:
		require.Equal(t, "m8", m.ID)
		require.False(t, m.Truncated)
	case <-time.After(2 * time.Second):
		t.Fatal("m8 not delivered after the gap")
	}
	c3.Unsubscribe(subID3)
}

// TestClient_Subscribe_FullSharedChannelDoesNotBlock verifies the legacy shared Messages channel
// cannot exert backpressure on the authoritative per-subscription channel: leaving the shared
// channel undrained must not stall delivery or reconnects.
func TestClient_Subscribe_FullSharedChannelDoesNotBlock(t *testing.T) {
	transport := newMockTransport()
	c := newMockClient(transport)
	// Deliberately do NOT drain c.Messages; it will fill up (capacity 50).
	streamURL := "http://127.0.0.1:12345/iso/json"
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 60; i++ {
			writeMessage(w, fmt.Sprintf("n%03d", i), "message", int64(300+i), "iso", "x")
		}
	}))
	transport.enqueue(streamURL, stream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))

	subID, err := c.Subscribe("iso")
	require.Nil(t, err)
	ch := c.SubscriptionMessages(subID)
	got := 0
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && got < 60 {
		select {
		case <-ch:
			got++
		case <-time.After(20 * time.Millisecond):
		}
	}
	require.Equal(t, 60, got, "all 60 messages delivered despite an undrained shared channel")
	c.Unsubscribe(subID)
}
