package cmd

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/client"
)

// The tests in this file run the real `ntfy subscribe` pipeline end to end without any network
// socket: a mock RoundTripper emulates /json streams, real consumer commands execute and append
// to a record file, and the confirmed positions are persisted to a real state file.

// withRelTransport swaps the transport of http.DefaultClient (used by client.New) for the
// duration of the test.
func withRelTransport(t *testing.T, transport http.RoundTripper) {
	t.Helper()
	original := http.DefaultClient.Transport
	http.DefaultClient.Transport = transport
	originalFactory := newSubscribeClient
	stop := make(chan struct{})
	subscribeStop = stop
	newSubscribeClient = func(conf *client.Config, stopChan <-chan struct{}) *client.Client {
		c := client.New(conf)
		c.SetReconnectDelay(20 * time.Millisecond)
		go func() {
			<-stopChan
			for _, id := range c.ActiveSubscriptionIDs() {
				c.Unsubscribe(id)
			}
		}()
		return c
	}
	t.Cleanup(func() {
		close(stop)
		time.Sleep(50 * time.Millisecond) // Let the receive loops exit before the next test starts.
		http.DefaultClient.Transport = original
		subscribeStop = nil
		newSubscribeClient = originalFactory
	})
}

// startSubscribe runs `ntfy subscribe` in a background goroutine. The mock's last handler keeps
// the stream open, so the app keeps running until the test process ends; that mirrors a real
// long-lived subscribe process and is sufficient for the assertions made here.
func startSubscribe(t *testing.T, args ...string) {
	t.Helper()
	go func() {
		app, _, _, _ := newTestApp()
		if err := app.Run(append([]string{"ntfy", "subscribe"}, args...)); err != nil {
			t.Logf("subscribe returned: %v", err)
		}
	}()
}

func waitForRel(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func recordLines(filename string) ([]string, error) {
	b, err := os.ReadFile(filename)
	if os.IsNotExist(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	trimmed := strings.TrimRight(string(b), "\n")
	if trimmed == "" {
		return nil, nil
	}
	return strings.Split(trimmed, "\n"), nil
}

func loadRelState(t *testing.T, filename string) map[string]client.TopicState {
	t.Helper()
	b, err := os.ReadFile(filename)
	require.Nil(t, err)
	raw := make(map[string]json.RawMessage)
	require.Nil(t, json.Unmarshal(b, &raw))
	out := make(map[string]client.TopicState)
	for key, value := range raw {
		var ts client.TopicState
		require.Nil(t, json.Unmarshal(value, &ts))
		out[key] = ts
	}
	return out
}

// TestCLI_Reliability_SlowConsumer_Reconnect_Restart executes a real (slow) consumer command and
// proves the end-to-end lifecycle required by the reliability task:
//
//  1. A 60-message burst fills the per-subscription channel behind a slow consumer; every message
//     is still handled exactly once and the state cursor advances only after the command ran.
//  2. After the stream drops, the reconnect opens with since=<confirmed ID> and an at-least-once
//     redelivery is deduplicated, so the consumer command never runs twice.
//  3. A brand-new client (simulated process restart) with the same state file resumes strictly
//     after the persisted cursor, again without duplicate command execution.
func TestCLI_Reliability_SlowConsumer_Reconnect_Restart(t *testing.T) {
	transport := newRelMockTransport()
	withRelTransport(t, transport)

	const host = "http://mock.local"
	const topic = "slow"
	const path = "/" + topic + "/json"
	const url = host + "/" + topic

	tmp := t.TempDir()
	stateFile := filepath.Join(tmp, "state.json")
	recordFile := filepath.Join(tmp, "executed.log")
	command := fmt.Sprintf(`sleep 0.02; printf '%%s\n' "$NTFY_ID" >> %s`, recordFile)

	// Connection 1: a burst larger than the 50-slot channel, then EOF to force a reconnect.
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		for i := 1; i <= 60; i++ {
			relWriteMessage(w, fmt.Sprintf("m%d", i), int64(100+i), topic, "burst", 3)
		}
	}))
	// Connection 2: redeliver one already-confirmed message (at-least-once), then a new one.
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		since := r.URL.Query().Get("since")
		require.NotEmpty(t, since, "reconnect must resume with since=<confirmed ID>")
		relWriteMessage(w, since, 0, topic, "redelivered", 3)
		relWriteMessage(w, "m61", 162, topic, "after-reconnect", 3)
	}))
	// Connection 3: held open for the rest of the test.
	hold := make(chan struct{})
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-hold
	}))

	startSubscribe(t, "--state", stateFile, url, command)

	waitForRel(t, "61 distinct messages handled", func() bool {
		lines, err := recordLines(recordFile)
		return err == nil && len(lines) >= 61
	})
	// Leave time for an incorrect redelivery to execute a second time before asserting.
	time.Sleep(200 * time.Millisecond)
	lines, err := recordLines(recordFile)
	require.Nil(t, err)
	seen := make(map[string]int)
	for _, line := range lines {
		seen[line]++
	}
	require.Len(t, seen, 61, "consumer command ran exactly once per distinct message")
	for id, count := range seen {
		require.Equal(t, 1, count, "message %s handled more than once", id)
	}

	state := loadRelState(t, stateFile)
	require.Contains(t, state, url)
	require.Equal(t, "m61", state[url].MessageID, "confirmed cursor persisted after handling")
	require.False(t, state[url].Gap)

	sinces := transport.sinceFor(path)
	require.GreaterOrEqual(t, len(sinces), 2)
	for _, s := range sinces[1:] {
		require.NotEmpty(t, s, "every reconnect carries a confirmed since= cursor")
	}

	// --- Simulated process restart: fresh app with the same state file resumes after m61 ---
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "m61", r.URL.Query().Get("since"),
			"restarted process resumes strictly after the persisted confirmed position")
		relWriteMessage(w, "m62", 163, topic, "after-restart", 3)
	}))
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-hold
	}))
	startSubscribe(t, "--state", stateFile, url, command)

	waitForRel(t, "m62 handled after restart", func() bool {
		lines, err := recordLines(recordFile)
		if err != nil {
			return false
		}
		for _, line := range lines {
			if line == "m62" {
				return true
			}
		}
		return false
	})
	time.Sleep(150 * time.Millisecond)
	lines, err = recordLines(recordFile)
	require.Nil(t, err)
	seen = make(map[string]int)
	for _, line := range lines {
		seen[line]++
	}
	require.Len(t, seen, 62, "restart handled only the new message; nothing re-executed")
	require.Equal(t, 1, seen["m62"])
	require.Equal(t, 1, seen["m1"], "oldest message still executed exactly once overall")

	state = loadRelState(t, stateFile)
	require.Equal(t, "m62", state[url].MessageID)
	close(hold)
}

// TestCLI_Reliability_LocalPriorityFilter_ReplayBudget proves the "priority backfill" fix:
// filters are applied locally rather than sent to the server, so a burst of non-matching (low
// priority) messages cannot consume the replay budget and hide an older matching message. The
// mock deliberately returns non-matching messages first, followed by the older high-priority one;
// only the matching message may run the consumer command, while every delivered message still
// advances the confirmed position.
func TestCLI_Reliability_LocalPriorityFilter_ReplayBudget(t *testing.T) {
	transport := newRelMockTransport()
	withRelTransport(t, transport)

	const host = "http://mock.local"
	const topic = "prio"
	const path = "/" + topic + "/json"
	const url = host + "/" + topic

	tmp := t.TempDir()
	stateFile := filepath.Join(tmp, "state.json")
	recordFile := filepath.Join(tmp, "executed.log")
	command := fmt.Sprintf(`printf '%%s\n' "$NTFY_ID" >> %s`, recordFile)

	configFile := filepath.Join(tmp, "client.yml")
	config := fmt.Sprintf(`
default-host: %s
subscribe:
  - topic: %s
    command: %s
    if:
      priority: high
`, host, url, command)
	require.Nil(t, os.WriteFile(configFile, []byte(config), 0600))

	// The server returns 60 non-matching low-priority messages first and the matching
	// high-priority message last. A server-side filter would have dropped the matching one by
	// exhausting the replay budget; local filtering must still deliver it.
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		for i := 1; i <= 60; i++ {
			relWriteMessage(w, fmt.Sprintf("low%d", i), int64(200+i), topic, "noise", 2)
		}
		relWriteMessage(w, "urgent1", 300, topic, "important", 4)
	}))
	hold := make(chan struct{})
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-hold
	}))

	startSubscribe(t, "--from-config", "--config", configFile, "--state", stateFile)

	waitForRel(t, "the high-priority message reaches the consumer", func() bool {
		lines, err := recordLines(recordFile)
		if err != nil {
			return false
		}
		for _, line := range lines {
			if line == "urgent1" {
				return true
			}
		}
		return false
	})
	time.Sleep(150 * time.Millisecond)
	lines, err := recordLines(recordFile)
	require.Nil(t, err)
	require.Equal(t, []string{"urgent1"}, lines,
		"only the matching high-priority message ran the command; non-matching messages were filtered locally")

	// Non-matching messages still confirm the position: the cursor ends on the newest delivered
	// message, proving they were not left unconfirmed for replay.
	state := loadRelState(t, stateFile)
	require.Contains(t, state, url)
	require.Equal(t, "urgent1", state[url].MessageID,
		"filtered-out messages advance the confirmed position and are not replayed after a restart")
	close(hold)
}

// TestCLI_Reliability_TruncatedHistory_GapPersistsAndClears verifies the explicit-gap contract
// end to end: when the server cannot replay the full history (X-Messages-Truncated), the CLI
// must not silently skip the missing messages. It marks the gap in the state file, keeps that
// warning across a process restart, and clears it once the next message is fully confirmed.
func TestCLI_Reliability_TruncatedHistory_GapPersistsAndClears(t *testing.T) {
	transport := newRelMockTransport()
	withRelTransport(t, transport)

	const host = "http://mock.local"
	const topic = "gappy"
	const path = "/" + topic + "/json"
	const url = host + "/" + topic

	tmp := t.TempDir()
	stateFile := filepath.Join(tmp, "state.json")

	truncatedHeader := make(http.Header)
	truncatedHeader.Set("X-Messages-Truncated", "1")

	// Connection 1: the replay was truncated, so the first delivered message follows a gap.
	transport.enqueue(url+"/json", relStream(truncatedHeader, func(w http.ResponseWriter, r *http.Request) {
		relWriteMessage(w, "g1", 500, topic, "after-gap", 3)
	}))
	hold := make(chan struct{})
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-hold
	}))

	startSubscribe(t, "--state", stateFile, url)

	waitForRel(t, "gap recorded in the state file", func() bool {
		state, err := func() (map[string]client.TopicState, error) {
			b, readErr := os.ReadFile(stateFile)
			if os.IsNotExist(readErr) {
				return nil, nil
			} else if readErr != nil {
				return nil, readErr
			}
			raw := make(map[string]json.RawMessage)
			if err := json.Unmarshal(b, &raw); err != nil {
				return nil, err
			}
			out := make(map[string]client.TopicState)
			for key, value := range raw {
				var ts client.TopicState
				if err := json.Unmarshal(value, &ts); err != nil {
					return nil, err
				}
				out[key] = ts
			}
			return out, nil
		}()
		return err == nil && state[url].Gap
	})
	state := loadRelState(t, stateFile)
	require.True(t, state[url].Gap, "truncated replay is persisted as an explicit history gap")
	require.Equal(t, "g1", state[url].MessageID)

	// A restart keeps warning about the unresolved gap even though the new stream is healthy.
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "g1", r.URL.Query().Get("since"))
		relWriteMessage(w, "g2", 501, topic, "after-restart", 3)
	}))
	transport.enqueue(url+"/json", relStream(nil, func(w http.ResponseWriter, r *http.Request) {
		<-hold
	}))
	startSubscribe(t, "--state", stateFile, url)

	waitForRel(t, "g2 confirmed and the gap marker cleared", func() bool {
		s := loadRelState(t, stateFile)
		return s[url].MessageID == "g2" && !s[url].Gap
	})
	close(hold)
}
