package server

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/user"
	"heckel.io/ntfy/v2/util"
)

// TestDeviceTokenLifecycleEndToEnd runs the requested two-device drill entirely against the real
// server handler stack, SQLite store, SSE/NDJSON subscription machinery, authentication middleware,
// topic cancellation and token queue. No TCP listener is required, which keeps the drill runnable
// in locked-down sandboxes while still exercising actual long-lived request goroutines and writes.
func TestDeviceTokenLifecycleEndToEnd(t *testing.T) {
	t.Parallel()

	conf := newTestConfigWithAuthFile(t, "")
	conf.AuthStatsQueueWriterInterval = 100 * time.Millisecond // Make batch recovery observable quickly.
	conf.BehindProxy = true                                    // Let X-Forwarded-For represent the device source.
	conf.KeepaliveInterval = time.Hour                         // Keep the drill deterministic.
	topicName := "device-lifecycle"

	s := newTestServer(t, conf)
	require.NoError(t, s.userManager.AddUser("device-owner", "device-password", user.RoleUser, false))
	owner, err := s.userManager.User("device-owner")
	require.NoError(t, err)
	require.NoError(t, s.userManager.AllowAccess("device-owner", topicName, user.PermissionReadWrite))

	tokenA := createLifecycleToken(t, s, owner.ID, "device-a-revoked")
	tokenB := createLifecycleToken(t, s, owner.ID, "device-b-kept")
	t.Logf("EVIDENCE setup auth_db=%s user=%s topic=%s", conf.AuthFile, owner.ID, topicName)
	t.Logf("EVIDENCE device_a_token=%s label=device-a-revoked prefix=%s", tokenA, tokenPrefixForLog(tokenA))
	t.Logf("EVIDENCE device_b_token=%s label=device-b-kept prefix=%s", tokenB, tokenPrefixForLog(tokenB))

	// Two actual local device subscriptions, each authenticated with its own token and source.
	streamA := startDeviceLifecycleStream(t, s, tokenA, topicName, "198.51.100.10")
	streamB := startDeviceLifecycleStream(t, s, tokenB, topicName, "198.51.100.20")
	requireOpenLifecycleStream(t, streamA)
	requireOpenLifecycleStream(t, streamB)
	t.Log("EVIDENCE both device subscriptions opened and received their open events")

	publishLifecycleMessage(t, s, topicName, "baseline-before-revocation", tokenB, "203.0.113.2")
	requireLifecycleMessage(t, streamA, "baseline-before-revocation", 5*time.Second)
	requireLifecycleMessage(t, streamB, "baseline-before-revocation", 5*time.Second)
	t.Log("EVIDENCE baseline message delivered to both active device subscriptions")

	// A successful new request with A before revocation proves the credential was active.
	rr := request(t, s, http.MethodGet, "/v1/account", "", map[string]string{
		"Authorization":   util.BearerAuth(tokenA),
		"X-Forwarded-For": "198.51.100.10",
	})
	require.Equal(t, http.StatusOK, rr.Code)

	// Management entry: the kept device B's session calls the account token management API and
	// revokes A with an explicit basis. This is the same DELETE /v1/account/token entry used by
	// the web token management UI.
	reason := "device A reported lost during local lifecycle drill"
	rr = request(t, s, http.MethodDelete, "/v1/account/token", "", map[string]string{
		"Authorization":       util.BearerAuth(tokenB),
		"X-Token":             tokenA,
		"X-Revocation-Reason": reason,
		"X-Forwarded-For":     "203.0.113.2",
	})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var revokeResp apiAccountTokenRevokeResponse
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &revokeResp))
	require.True(t, revokeResp.Success)
	require.NotNil(t, revokeResp.Revocation)
	require.Equal(t, "device-a-revoked", revokeResp.Revocation.Label)
	require.Equal(t, reason, revokeResp.Revocation.Reason)
	require.Equal(t, tokenA[:12], revokeResp.Revocation.TokenPrefix)
	t.Logf("EVIDENCE management revocation accepted prefix=%s reason=%q revoked_at=%d", revokeResp.Revocation.TokenPrefix, reason, revokeResp.Revocation.RevokedAt)

	// New requests with the deleted credential must fail authentication immediately.
	rr = request(t, s, http.MethodGet, "/v1/account", "", map[string]string{
		"Authorization":   util.BearerAuth(tokenA),
		"X-Forwarded-For": "198.51.100.10",
	})
	require.Equal(t, http.StatusUnauthorized, rr.Code, rr.Body.String())
	t.Log("EVIDENCE new request with revoked device A returned 401")

	// The original long-lived A connection must be stopped by the per-token cancellation, while B
	// remains attached and continues to receive messages.
	waitLifecycleStreamEnded(t, streamA, 5*time.Second)
	t.Log("EVIDENCE original active subscription for revoked device A closed")

	publishLifecycleMessage(t, s, topicName, "after-revocation-device-b-only", tokenB, "203.0.113.2")
	requireLifecycleMessage(t, streamB, "after-revocation-device-b-only", 5*time.Second)
	t.Log("EVIDENCE kept device B received a message after A was revoked")

	waitForLifecycle(t, 3*time.Second, func() bool {
		topicObj, err := s.topicFromID(nil, topicName)
		return err == nil && topicObj.SubscribersCount() == 1 && s.streams.Len() == 1
	})
	t.Log("EVIDENCE local topic has exactly one live subscriber/stream: device B")

	// Establish a known successful usage convergence point for B.
	getAccountLifecycle(t, s, tokenB, "203.0.113.24")
	waitForLifecycle(t, 2*time.Second, func() bool {
		tk, err := s.userManager.Token(owner.ID, tokenB)
		return err == nil && tk.LastOrigin.String() == "203.0.113.24"
	})
	t.Log("EVIDENCE device B last access/source converged to 203.0.113.24 before fault injection")

	// Let the Unix-second timestamp advance so the failed observation is visibly newer.
	time.Sleep(1100 * time.Millisecond)

	authDB := openLifecycleAuthDB(t, conf.AuthFile)
	defer authDB.Close()
	_, err = authDB.Exec(`CREATE TRIGGER device_lifecycle_e2e_usage_fail
		BEFORE UPDATE ON user_token
		BEGIN
			SELECT RAISE(ABORT, 'injected usage write failure');
		END`)
	require.NoError(t, err)

	faultAt := time.Now()
	getAccountLifecycle(t, s, tokenB, "203.0.113.99") // Actual access while the writer is broken.
	time.Sleep(600 * time.Millisecond)                // Several 100ms batch attempts fail.

	failedToken, err := s.userManager.Token(owner.ID, tokenB)
	require.NoError(t, err)
	require.Equal(t, "203.0.113.24", failedToken.LastOrigin.String(), "failed batch must not be partially written")
	require.Less(t, failedToken.LastAccess.Unix(), faultAt.Unix()+1)
	t.Log("EVIDENCE usage write was interrupted; database still shows the last committed source")

	// Recover the writer. The retained batch is retried, not dropped.
	_, err = authDB.Exec(`DROP TRIGGER device_lifecycle_e2e_usage_fail`)
	require.NoError(t, err)
	waitForLifecycle(t, 3*time.Second, func() bool {
		tk, err := s.userManager.Token(owner.ID, tokenB)
		return err == nil && tk.LastOrigin.String() == "203.0.113.99"
	})
	t.Log("EVIDENCE retained failed batch retried after recovery and converged to actual source 203.0.113.99")

	// A later successful access converges the displayed last time/source to the newest real use.
	finalAccessAt := time.Now()
	getAccountLifecycle(t, s, tokenB, "203.0.113.24")
	waitForLifecycle(t, 2*time.Second, func() bool {
		tk, err := s.userManager.Token(owner.ID, tokenB)
		return err == nil && tk.LastOrigin.String() == "203.0.113.24" && tk.LastAccess.Unix() >= finalAccessAt.Unix()-1
	})
	t.Log("EVIDENCE final device B usage time/source converged to the latest actual access")

	// Reopen the token management list through the API and verify active token plus revocation basis.
	account := getAccountResponseLifecycle(t, s, tokenB, "203.0.113.24")
	require.Len(t, account.Tokens, 1)
	require.Equal(t, tokenB, account.Tokens[0].Token)
	require.Equal(t, "device-b-kept", account.Tokens[0].Label)
	require.Greater(t, account.Tokens[0].LastAccess, int64(0))
	require.Equal(t, "203.0.113.24", account.Tokens[0].LastOrigin)
	require.Len(t, account.TokenRevocations, 1)
	require.Equal(t, tokenA[:12], account.TokenRevocations[0].TokenPrefix)
	require.Equal(t, reason, account.TokenRevocations[0].Reason)
	require.Greater(t, account.TokenRevocations[0].RevokedAt, int64(0))
	t.Logf("EVIDENCE reopened token list: active device_b last_access=%d last_origin=%s; revocation basis=%s", account.Tokens[0].LastAccess, account.Tokens[0].LastOrigin, account.TokenRevocations[0].Reason)

	var activeA int
	require.NoError(t, authDB.QueryRow(`SELECT COUNT(*) FROM user_token WHERE token = ?`, tokenA).Scan(&activeA))
	require.Equal(t, 0, activeA)
	var revocationReason string
	var revocationHash string
	require.NoError(t, authDB.QueryRow(`SELECT token_hash, reason FROM user_token_revocation WHERE token_prefix = ?`, tokenA[:12]).Scan(&revocationHash, &revocationReason))
	require.Equal(t, sha256Hex(tokenA), revocationHash)
	require.Equal(t, reason, revocationReason)
	t.Log("EVIDENCE SQLite核对: user_token has no A row; user_token_revocation has matching SHA-256 tombstone and reason")
	require.NoError(t, authDB.Close())

	// Restart the server with the same SQLite database. Old credentials and late queue/audit events
	// must not be resurrected.
	streamB.closeLifecycle()
	s.Stop()
	s2 := newTestServer(t, conf)

	accountAfterRestart := getAccountResponseLifecycle(t, s2, tokenB, "203.0.113.24")
	require.Len(t, accountAfterRestart.Tokens, 1)
	require.Equal(t, tokenB, accountAfterRestart.Tokens[0].Token)
	require.Len(t, accountAfterRestart.TokenRevocations, 1)
	require.Equal(t, reason, accountAfterRestart.TokenRevocations[0].Reason)
	t.Log("EVIDENCE after restart token list still shows B as active and A's revocation basis")

	rr = request(t, s2, http.MethodGet, "/v1/account", "", map[string]string{"Authorization": util.BearerAuth(tokenA)})
	require.Equal(t, http.StatusUnauthorized, rr.Code)

	// A late usage observation for the old credential arrives after restart. It is a no-op UPDATE.
	s2.userManager.EnqueueTokenUpdate(tokenA, &user.TokenUpdate{
		LastAccess: time.Now(),
		LastOrigin: netip.MustParseAddr("198.51.100.9"),
	})
	time.Sleep(400 * time.Millisecond)
	rr = request(t, s2, http.MethodGet, "/v1/account", "", map[string]string{"Authorization": util.BearerAuth(tokenA)})
	require.Equal(t, http.StatusUnauthorized, rr.Code)
	authDBAfterRestart := openLifecycleAuthDB(t, conf.AuthFile)
	defer authDBAfterRestart.Close()
	require.NoError(t, authDBAfterRestart.QueryRow(`SELECT COUNT(*) FROM user_token WHERE token = ?`, tokenA).Scan(&activeA))
	require.Equal(t, 0, activeA)
	var tombstoneCount int
	require.NoError(t, authDBAfterRestart.QueryRow(`SELECT COUNT(*) FROM user_token_revocation WHERE token_hash = ?`, sha256Hex(tokenA)).Scan(&tombstoneCount))
	require.Equal(t, 1, tombstoneCount)
	t.Log("EVIDENCE restart + late audit/usage did not recreate A; tombstone remains the revocation basis")

	// Shortening the remaining device's validity must stop that connection at the new deadline,
	// while another live device (B reconnected after restart) keeps subscribing.
	streamB2 := startDeviceLifecycleStream(t, s2, tokenB, topicName, "198.51.100.20")
	requireOpenLifecycleStream(t, streamB2)

	createCBody := fmt.Sprintf(`{"label":"device-c-shortened","expires":%d}`, time.Now().Add(time.Hour).Unix())
	rr = request(t, s2, http.MethodPost, "/v1/account/token", createCBody, map[string]string{"Authorization": util.BearerAuth(tokenB)})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var tokenCResp apiAccountTokenResponse
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &tokenCResp))
	tokenC := tokenCResp.Token
	streamC := startDeviceLifecycleStream(t, s2, tokenC, topicName, "198.51.100.30")
	requireOpenLifecycleStream(t, streamC)

	shortExpiry := time.Now().Add(2 * time.Second).Unix()
	rr = request(t, s2, http.MethodPatch, "/v1/account/token", fmt.Sprintf(`{"expires":%d}`, shortExpiry), map[string]string{
		"Authorization": util.BearerAuth(tokenC),
	})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	t.Logf("EVIDENCE shortened device C expiry to unix=%d; waiting for its active connection to stop", shortExpiry)

	waitLifecycleStreamEnded(t, streamC, 8*time.Second)
	t.Log("EVIDENCE shortened device C active subscription stopped at/after its new expiry")
	waitForLifecycle(t, 3*time.Second, func() bool {
		_, err := s2.userManager.AuthenticateToken(tokenC)
		return err != nil
	})
	rr = request(t, s2, http.MethodGet, "/v1/account", "", map[string]string{"Authorization": util.BearerAuth(tokenC)})
	require.Equal(t, http.StatusUnauthorized, rr.Code)

	publishLifecycleMessage(t, s2, topicName, "after-shortening-other-device-still-subscribed", tokenB, "203.0.113.24")
	requireLifecycleMessage(t, streamB2, "after-shortening-other-device-still-subscribed", 5*time.Second)
	t.Log("EVIDENCE after shortening C, restarted device B subscription remains healthy and receives messages")

	streamC.closeLifecycle()
	streamB2.closeLifecycle()
	streamA.closeLifecycle()
	streamB.closeLifecycle()
}

func createLifecycleToken(t *testing.T, s *Server, userID, label string) string {
	t.Helper()
	token, err := s.userManager.CreateToken(userID, label, time.Now().Add(24*time.Hour), netip.MustParseAddr("127.0.0.1"), false)
	require.NoError(t, err)
	return token.Value
}

func publishLifecycleMessage(t *testing.T, s *Server, topic, body, token, xff string) {
	t.Helper()
	headers := map[string]string{"Authorization": util.BearerAuth(token)}
	if xff != "" {
		headers["X-Forwarded-For"] = xff
	}
	rr := request(t, s, http.MethodPut, "/"+topic, body, headers)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
}

func getAccountLifecycle(t *testing.T, s *Server, token, xff string) {
	t.Helper()
	headers := map[string]string{"Authorization": util.BearerAuth(token)}
	if xff != "" {
		headers["X-Forwarded-For"] = xff
	}
	rr := request(t, s, http.MethodGet, "/v1/account", "", headers)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
}

func getAccountResponseLifecycle(t *testing.T, s *Server, token, xff string) *apiAccountResponse {
	t.Helper()
	headers := map[string]string{"Authorization": util.BearerAuth(token)}
	if xff != "" {
		headers["X-Forwarded-For"] = xff
	}
	rr := request(t, s, http.MethodGet, "/v1/account", "", headers)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var account apiAccountResponse
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &account))
	return &account
}

func openLifecycleAuthDB(t *testing.T, filename string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", filename+"?_case_sensitive_like=on")
	require.NoError(t, err)
	return db
}

func sha256Hex(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func waitForLifecycle(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.True(t, condition(), "condition was not satisfied within %s", timeout)
}

type deviceLifecyclePipeWriter struct {
	header     http.Header
	writer     *io.PipeWriter
	statusCode int
}

func (w *deviceLifecyclePipeWriter) Header() http.Header { return w.header }
func (w *deviceLifecyclePipeWriter) Write(p []byte) (int, error) {
	return w.writer.Write(p)
}
func (w *deviceLifecyclePipeWriter) WriteHeader(statusCode int) { w.statusCode = statusCode }
func (w *deviceLifecyclePipeWriter) Flush()                     {}

type deviceLifecycleStream struct {
	t       *testing.T
	lines   chan string
	ended   chan struct{}
	runDone chan struct{}
	cancel  context.CancelFunc
}

func startDeviceLifecycleStream(t *testing.T, s *Server, token, topic, xff string) *deviceLifecycleStream {
	t.Helper()
	reader, writer := io.Pipe()
	responseWriter := &deviceLifecyclePipeWriter{header: make(http.Header), writer: writer}
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/"+topic+"/json", nil)
	require.NoError(t, err)
	req.RemoteAddr = "127.0.0.1:41000"
	req.Header.Set("Authorization", util.BearerAuth(token))
	if xff != "" {
		req.Header.Set("X-Forwarded-For", xff)
	}

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		s.handle(responseWriter, req)
		_ = writer.Close()
	}()

	lines := make(chan string, 64)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		scanner := bufio.NewScanner(reader)
		scanner.Buffer(make([]byte, 0, 1024), 1<<20)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
		close(lines)
	}()

	stream := &deviceLifecycleStream{t: t, lines: lines, ended: ended, runDone: runDone, cancel: cancel}
	t.Cleanup(stream.closeLifecycle)
	return stream
}

func (st *deviceLifecycleStream) closeLifecycle() {
	st.cancel()
	select {
	case <-st.ended:
	case <-time.After(2 * time.Second):
	}
	select {
	case <-st.runDone:
	case <-time.After(2 * time.Second):
	}
}

func requireOpenLifecycleStream(t *testing.T, st *deviceLifecycleStream) {
	t.Helper()
	line := waitLifecycleLine(t, st, 5*time.Second)
	var msg model.Message
	require.NoError(t, json.Unmarshal([]byte(line), &msg), line)
	require.Equal(t, model.OpenEvent, msg.Event)
}

func requireLifecycleMessage(t *testing.T, st *deviceLifecycleStream, wantBody string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("timed out waiting for message %q", wantBody)
		}
		select {
		case line, ok := <-st.lines:
			if !ok {
				t.Fatalf("subscription ended while waiting for message %q", wantBody)
			}
			var msg model.Message
			if err := json.Unmarshal([]byte(line), &msg); err != nil {
				continue
			}
			if msg.Event == model.MessageEvent && msg.Message == wantBody {
				return
			}
		case <-time.After(remaining):
			t.Fatalf("timed out waiting for message %q", wantBody)
		}
	}
}

func waitLifecycleStreamEnded(t *testing.T, st *deviceLifecycleStream, timeout time.Duration) {
	t.Helper()
	select {
	case <-st.ended:
	case <-time.After(timeout):
		t.Fatal("device subscription was not closed after revocation/expiry")
	}
	select {
	case <-st.runDone:
	case <-time.After(timeout):
		t.Fatal("stream handler did not return after cancellation")
	}
}

func waitLifecycleLine(t *testing.T, st *deviceLifecycleStream, timeout time.Duration) string {
	t.Helper()
	select {
	case line, ok := <-st.lines:
		require.True(t, ok, "stream ended before a line was available")
		return line
	case <-time.After(timeout):
		t.Fatal("timed out waiting for stream line")
		return ""
	}
}
