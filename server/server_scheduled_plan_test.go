package server

import (
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/model"
)

var errInjectedScheduledWrite = errors.New("injected scheduled write failure")

// TestServer_SchedulePreview_ReviewTriggerTimeAndReplacement covers the read-only review step:
// the response shows the concrete trigger instant, the timezone used and the still-pending plan a
// confirmation would replace, without writing anything.
func TestServer_SchedulePreview_ReviewTriggerTimeAndReplacement(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		t.Parallel()
		s := newTestServer(t, newTestConfig(t, databaseURL))

		// No plan yet: preview is pending but not a replacement, and nothing is persisted
		response := request(t, s, "GET", "/mytopic/schedule?sid=plan-seq&delay=1h&timezone=Asia/Shanghai", "", nil)
		require.Equal(t, 200, response.Code)
		var preview model.ScheduledPlanPreview
		require.Nil(t, json.Unmarshal(response.Body.Bytes(), &preview))
		require.Equal(t, "mytopic", preview.Topic)
		require.Equal(t, "plan-seq", preview.SequenceID)
		require.True(t, preview.Pending)
		require.False(t, preview.Replacement)
		require.Nil(t, preview.Replaces)
		require.Equal(t, "Asia/Shanghai", preview.Timezone)
		require.Contains(t, preview.TimeRFC3339, "+08:00")
		require.InDelta(t, time.Now().Add(time.Hour).Unix(), preview.Time, 5)
		parsed, err := time.Parse(time.RFC3339, preview.TimeRFC3339)
		require.Nil(t, err)
		require.Equal(t, preview.Time, parsed.Unix())

		// The preview must not have written a row
		response = request(t, s, "GET", "/mytopic/json?poll=1&scheduled=1", "", nil)
		require.Empty(t, toMessages(t, response.Body.String()))

		// Create a real plan, then preview again: it now reports the replacement target
		response = request(t, s, "PUT", "/mytopic/plan-seq?delay=1h", "original plan", nil)
		require.Equal(t, 200, response.Code)
		original := toMessage(t, response.Body.String())

		response = request(t, s, "GET", "/mytopic/schedule?sid=plan-seq&delay=2h", "", nil)
		require.Equal(t, 200, response.Code)
		require.Nil(t, json.Unmarshal(response.Body.Bytes(), &preview))
		require.True(t, preview.Replacement)
		require.NotNil(t, preview.Replaces)
		require.Equal(t, original.ID, preview.Replaces.ID)
		require.Equal(t, "original plan", preview.Replaces.Message)
		require.Equal(t, "UTC", preview.Timezone) // No timezone parameter -> UTC
		require.Contains(t, preview.TimeRFC3339, "Z")
		require.InDelta(t, time.Now().Add(2*time.Hour).Unix(), preview.Time, 5)

		// Still only the original plan is stored; the preview remains side-effect free
		response = request(t, s, "GET", "/mytopic/json?poll=1&scheduled=1", "", nil)
		messages := toMessages(t, response.Body.String())
		require.Len(t, messages, 1)
		require.Equal(t, original.ID, messages[0].ID)
	})
}

// TestServer_SchedulePreview_RejectsInvalidInputs mirrors the publish endpoint's validation.
func TestServer_SchedulePreview_RejectsInvalidInputs(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		t.Parallel()
		s := newTestServer(t, newTestConfig(t, databaseURL))

		// An unrepresentable delay gets the dedicated error rather than wrapping to one day
		response := request(t, s, "GET", "/mytopic/schedule?sid=plan-seq&delay=9223372036854775807d", "", nil)
		require.Equal(t, 400, response.Code)
		require.Equal(t, errHTTPBadRequestDelayUnrepresentable, toHTTPError(t, response.Body.String()))

		// A second, different overflow shape
		response = request(t, s, "GET", "/mytopic/schedule?sid=plan-seq&delay=1000000000%20days", "", nil)
		require.Equal(t, 400, response.Code)
		require.Equal(t, errHTTPBadRequestDelayUnrepresentable, toHTTPError(t, response.Body.String()))

		// Unparseable delay remains a generic parse error
		response = request(t, s, "GET", "/mytopic/schedule?sid=plan-seq&delay=not-a-delay", "", nil)
		require.Equal(t, 400, response.Code)
		require.Equal(t, errHTTPBadRequestDelayCannotParse, toHTTPError(t, response.Body.String()))

		// Bad timezone
		response = request(t, s, "GET", "/mytopic/schedule?sid=plan-seq&delay=1h&timezone=Mars/Olympus", "", nil)
		require.Equal(t, 400, response.Code)
		require.Equal(t, errHTTPBadRequestTimezoneInvalid, toHTTPError(t, response.Body.String()))

		// Caching disabled is incompatible with scheduling
		response = request(t, s, "GET", "/mytopic/schedule?sid=plan-seq&delay=1h&cache=no", "", nil)
		require.Equal(t, 400, response.Code)
		require.Equal(t, errHTTPBadRequestDelayNoCache, toHTTPError(t, response.Body.String()))
	})
}

// TestServer_PublishUnrepresentableDelay_Rejected proves the two overflow shapes from the report
// are refused on the real publish endpoint, and that nothing gets scheduled.
func TestServer_PublishUnrepresentableDelay_Rejected(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		t.Parallel()
		s := newTestServer(t, newTestConfig(t, databaseURL))

		for _, delay := range []string{"9223372036854775807d", "1000000000 days"} {
			response := request(t, s, "PUT", "/mytopic/huge-seq?delay="+delay, "never delivered", nil)
			require.Equal(t, 400, response.Code, "delay %q", delay)
			require.Equal(t, errHTTPBadRequestDelayUnrepresentable, toHTTPError(t, response.Body.String()))
		}

		// Nothing was stored, and a normal valid delay still works
		response := request(t, s, "GET", "/mytopic/json?poll=1&scheduled=1", "", nil)
		require.Empty(t, toMessages(t, response.Body.String()))

		response = request(t, s, "PUT", "/mytopic/ok-seq?delay=1h", "schedulable", nil)
		require.Equal(t, 200, response.Code)
		response = request(t, s, "GET", "/mytopic/json?poll=1&scheduled=1", "", nil)
		messages := toMessages(t, response.Body.String())
		require.Len(t, messages, 1)
		require.Equal(t, "schedulable", messages[0].Message)
	})
}

// TestServer_ReplaceScheduled_FailedWriteKeepsPreviousPlan drives the full HTTP path: when the
// new row's insert fails inside the replace transaction, the previous plan must survive in both
// the plan query and the subscriber-facing view; a recovered retry then replaces it.
func TestServer_ReplaceScheduled_FailedWriteKeepsPreviousPlan(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		t.Parallel()
		s := newTestServer(t, newTestConfig(t, databaseURL))

		// A live subscriber so we can verify the subscriber-facing view as well
		subRR := httptest.NewRecorder()
		subCancel := subscribe(t, s, "/mytopic/json?poll=1&scheduled=1", subRR)

		response := request(t, s, "PUT", "/mytopic/atomic-seq?delay=1h", "original plan", nil)
		require.Equal(t, 200, response.Code)
		original := toMessage(t, response.Body.String())

		// Interrupt the new record's write after the old rows would have been deleted
		s.messageCache.SetInsertScheduledHookForTest(func() error {
			return errInjectedScheduledWrite
		})
		response = request(t, s, "PUT", "/mytopic/atomic-seq?delay=2h", "failed replacement", nil)
		require.Equal(t, 500, response.Code)
		s.messageCache.SetInsertScheduledHookForTest(nil)

		// Plan query still returns the original plan, unchanged
		got, err := s.messageCache.ScheduledMessageBySequenceID("mytopic", "atomic-seq")
		require.Nil(t, err)
		require.Equal(t, original.ID, got.ID)
		require.Equal(t, "original plan", got.Message)

		// Subscriber/poll view: still exactly the original pending row
		response = request(t, s, "GET", "/mytopic/json?poll=1&scheduled=1", "", nil)
		messages := toMessages(t, response.Body.String())
		require.Len(t, messages, 1)
		require.Equal(t, original.ID, messages[0].ID)

		// Recovered retry replaces the plan
		response = request(t, s, "PUT", "/mytopic/atomic-seq?delay=2h", "retry plan", nil)
		require.Equal(t, 200, response.Code)
		retry := toMessage(t, response.Body.String())
		require.NotEqual(t, original.ID, retry.ID)

		response = request(t, s, "GET", "/mytopic/json?poll=1&scheduled=1", "", nil)
		messages = toMessages(t, response.Body.String())
		require.Len(t, messages, 1)
		require.Equal(t, retry.ID, messages[0].ID)
		require.Equal(t, "retry plan", messages[0].Message)

		subCancel()
	})
}

// TestServer_ReplaceScheduled_AtomicWithAsyncBatchWrites ensures the replacement stays atomic
// even when the cache is configured for asynchronous batch writes: the new row must be written
// synchronously inside the replace transaction, not queued behind the deleted old plan.
func TestServer_ReplaceScheduled_AtomicWithAsyncBatchWrites(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		t.Parallel()
		conf := newTestConfig(t, databaseURL)
		conf.CacheBatchSize = 10
		conf.CacheBatchTimeout = 100 * time.Millisecond
		s := newTestServer(t, conf)

		response := request(t, s, "PUT", "/mytopic/batch-seq?delay=1h", "batch original", nil)
		require.Equal(t, 200, response.Code)
		original := toMessage(t, response.Body.String())

		// Intercept the in-transaction write; with the old queued path this hook never ran for the
		// new row, proving the code now writes synchronously inside ReplaceScheduled.
		hookRan := false
		s.messageCache.SetInsertScheduledHookForTest(func() error {
			hookRan = true
			return nil
		})
		response = request(t, s, "PUT", "/mytopic/batch-seq?delay=2h", "batch replacement", nil)
		require.Equal(t, 200, response.Code)
		require.True(t, hookRan, "replacement was not written inside the replace transaction")
		s.messageCache.SetInsertScheduledHookForTest(nil)

		// Immediately (without waiting for any batch flush) exactly one pending row exists
		got, err := s.messageCache.ScheduledMessageBySequenceID("mytopic", "batch-seq")
		require.Nil(t, err)
		require.NotEqual(t, original.ID, got.ID)
		require.Equal(t, "batch replacement", got.Message)

		all, err := s.messageCache.Messages("mytopic", model.SinceAllMessages, true)
		require.Nil(t, err)
		require.Len(t, all, 1)
		require.Equal(t, "batch replacement", all[0].Message)
	})
}

// TestServer_WithdrawClaimedScheduledMessage_Conflict covers the sender-claim ruling: while the
// delayed sender holds a due message, both replace and withdraw return 409 and the held message is
// delivered intact. After delivery, a restart must not resurrect or re-send the cancelled content.
func TestServer_WithdrawClaimedScheduledMessage_Conflict(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		t.Parallel()
		s := newTestServer(t, newTestConfig(t, databaseURL))

		// Live subscriber that stays connected across the claim and delivery
		subRR := httptest.NewRecorder()
		subCancel := subscribe(t, s, "/mytopic/json", subRR)

		response := request(t, s, "PUT", "/mytopic/claim-seq?delay=1h", "version one", nil)
		require.Equal(t, 200, response.Code)
		first := toMessage(t, response.Body.String())

		// Make the message due and let the delayed sender claim (and on SQLite: dispatch) it
		require.Nil(t, s.messageCache.UpdateMessageTime(first.ID, time.Now().Add(-time.Minute).Unix()))
		require.Nil(t, s.sendDelayedMessages())

		// While the claim holds (Postgres) the mutation must be refused explicitly. On SQLite the
		// row has already been published in the same pass, so a replacement publish cannot touch
		// the delivered message either.
		response = request(t, s, "PUT", "/mytopic/claim-seq?delay=1h", "version two", nil)
		if databaseURL != "" {
			require.Equal(t, 409, response.Code)
			require.Equal(t, errHTTPConflictScheduledClaimed, toHTTPError(t, response.Body.String()))
		} else {
			require.Equal(t, 200, response.Code) // Fresh plan; the delivered row is unaffected
		}

		response = request(t, s, "DELETE", "/mytopic/claim-seq", "", nil)
		if databaseURL != "" {
			require.Equal(t, 409, response.Code)
			require.Equal(t, errHTTPConflictScheduledClaimed, toHTTPError(t, response.Body.String()))
		}

		// Finish delivery of the claimed (Postgres) message
		require.Nil(t, s.sendDelayedMessages())
		time.Sleep(300 * time.Millisecond) // Let async dispatch reach the subscriber

		// The subscriber received exactly the original content, never "version two"
		subCancel()
		delivered := toMessages(t, subRR.Body.String())
		var bodies []string
		for _, m := range delivered {
			if m.Event == model.MessageEvent {
				bodies = append(bodies, m.Message)
			}
		}
		require.Contains(t, bodies, "version one")
		require.NotContains(t, bodies, "version two")

		// Restart semantics: a new server on the same database must not re-deliver the published
		// message, and cancelled content must not be resurrected either.
		s.Stop()
		restarted := newTestServer(t, newTestConfig(t, databaseURL))
		rr2 := httptest.NewRecorder()
		cancel2 := subscribe(t, restarted, "/mytopic/json", rr2)
		require.Nil(t, restarted.sendDelayedMessages())
		cancel2()
		for _, m := range toMessages(t, rr2.Body.String()) {
			require.NotEqual(t, "version two", m.Message, "restart resurrected cancelled content")
		}
	})
}

// TestServer_WithdrawScheduledBeforeDelivery_CancelsPlan is the observable happy path on every
// backend: withdrawing a still-pending plan removes it, and after a restart the old content is
// never sent.
func TestServer_WithdrawScheduledBeforeDelivery_CancelsPlan(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		t.Parallel()
		s := newTestServer(t, newTestConfig(t, databaseURL))

		response := request(t, s, "PUT", "/mytopic/cancel-seq?delay=1h", "cancel me", nil)
		require.Equal(t, 200, response.Code)
		msg := toMessage(t, response.Body.String())

		response = request(t, s, "DELETE", "/mytopic/cancel-seq", "", nil)
		require.Equal(t, 200, response.Code)

		// The pending row is gone (only the delete event remains in the history)
		response = request(t, s, "GET", "/mytopic/json?poll=1&scheduled=1", "", nil)
		for _, m := range toMessages(t, response.Body.String()) {
			require.NotEqual(t, msg.ID, m.ID)
		}

		// Even if the trigger time passes, the delayed sender has nothing to deliver
		require.Nil(t, s.messageCache.UpdateMessageTime(msg.ID, time.Now().Add(-time.Minute).Unix()))
		require.Nil(t, s.sendDelayedMessages())

		// Restart: the cancelled content is never delivered
		s.Stop()
		restarted := newTestServer(t, newTestConfig(t, databaseURL))
		rr := httptest.NewRecorder()
		cancel := subscribe(t, restarted, "/mytopic/json", rr)
		require.Nil(t, restarted.sendDelayedMessages())
		cancel()
		for _, m := range toMessages(t, rr.Body.String()) {
			require.NotEqual(t, "cancel me", m.Message, "restart resurrected a withdrawn plan")
		}
	})
}
