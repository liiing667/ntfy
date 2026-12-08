package message_test

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/message"
	"heckel.io/ntfy/v2/model"
)

func newScheduledMessage(topic, sequenceID, body string) *model.Message {
	m := model.NewDefaultMessage(topic, body)
	m.SequenceID = sequenceID
	m.Time = time.Now().Add(time.Hour).Unix() // Future -> stored unpublished
	return m
}

func TestStore_ScheduledMessageBySequenceID(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *message.Cache) {
		m := newScheduledMessage("mytopic", "seq-preview", "original")
		require.Nil(t, s.AddMessage(m))

		got, err := s.ScheduledMessageBySequenceID("mytopic", "seq-preview")
		require.Nil(t, err)
		require.Equal(t, m.ID, got.ID)
		require.Equal(t, "original", got.Message)

		// Topic scoping: the same sequence ID in another topic is invisible
		_, err = s.ScheduledMessageBySequenceID("othertopic", "seq-preview")
		require.ErrorIs(t, err, model.ErrMessageNotFound)

		// Unknown sequence ID
		_, err = s.ScheduledMessageBySequenceID("mytopic", "nope")
		require.ErrorIs(t, err, model.ErrMessageNotFound)

		// Once published, the plan is no longer "pending" and reads as absent
		require.Nil(t, s.MarkPublished(m))
		_, err = s.ScheduledMessageBySequenceID("mytopic", "seq-preview")
		require.ErrorIs(t, err, model.ErrMessageNotFound)
	})
}

func TestStore_ReplaceScheduled_AtomicallySwapsPlan(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *message.Cache) {
		old := newScheduledMessage("mytopic", "seq-replace", "original plan")
		require.Nil(t, s.AddMessage(old))

		replacement := newScheduledMessage("mytopic", "seq-replace", "new plan")
		replacement.Time = time.Now().Add(2 * time.Hour).Unix()
		replacedIDs, err := s.ReplaceScheduled(replacement)
		require.Nil(t, err)
		require.Equal(t, []string{old.ID}, replacedIDs)

		// Exactly one pending row remains, and it is the replacement
		got, err := s.ScheduledMessageBySequenceID("mytopic", "seq-replace")
		require.Nil(t, err)
		require.Equal(t, replacement.ID, got.ID)
		require.Equal(t, "new plan", got.Message)
		require.Equal(t, replacement.Time, got.Time)

		all, err := s.Messages("mytopic", model.SinceAllMessages, true)
		require.Nil(t, err)
		require.Len(t, all, 1)
		require.Equal(t, "new plan", all[0].Message)

		// Replacing an unknown key behaves like an insert and reports no replaced rows
		fresh := newScheduledMessage("mytopic", "seq-fresh", "brand new")
		ids, err := s.ReplaceScheduled(fresh)
		require.Nil(t, err)
		require.Empty(t, ids)
		got, err = s.ScheduledMessageBySequenceID("mytopic", "seq-fresh")
		require.Nil(t, err)
		require.Equal(t, fresh.ID, got.ID)
	})
}

func TestStore_ReplaceScheduled_FailedInsertKeepsPreviousPlan(t *testing.T) {
	// The regression this guards: the old code deleted the previous plan first and then inserted;
	// when the insert failed, both plans were gone. The replacement is one transaction now, so a
	// failed insert rolls the deletion back and the previous valid plan is still queryable.
	forEachBackend(t, func(t *testing.T, s *message.Cache) {
		old := newScheduledMessage("mytopic", "seq-atomic", "original plan")
		require.Nil(t, s.AddMessage(old))

		boom := errors.New("injected insert failure")
		s.SetInsertScheduledHookForTest(func() error { return boom })
		replacement := newScheduledMessage("mytopic", "seq-atomic", "would-be new plan")
		_, err := s.ReplaceScheduled(replacement)
		require.ErrorIs(t, err, boom)
		s.SetInsertScheduledHookForTest(nil)

		// Plan query: the old plan is still there, unchanged
		got, err := s.ScheduledMessageBySequenceID("mytopic", "seq-atomic")
		require.Nil(t, err)
		require.Equal(t, old.ID, got.ID)
		require.Equal(t, "original plan", got.Message)

		// Subscriber view: still exactly the old pending row, no half-written replacement
		all, err := s.Messages("mytopic", model.SinceAllMessages, true)
		require.Nil(t, err)
		require.Len(t, all, 1)
		require.Equal(t, old.ID, all[0].ID)

		// After the failure clears, a retry succeeds and performs the swap
		retry := newScheduledMessage("mytopic", "seq-atomic", "retry plan")
		ids, err := s.ReplaceScheduled(retry)
		require.Nil(t, err)
		require.Equal(t, []string{old.ID}, ids)
		got, err = s.ScheduledMessageBySequenceID("mytopic", "seq-atomic")
		require.Nil(t, err)
		require.Equal(t, retry.ID, got.ID)
		require.Equal(t, "retry plan", got.Message)
	})
}

func TestStore_WithdrawScheduled(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *message.Cache) {
		m := newScheduledMessage("mytopic", "seq-withdraw", "pull me")
		require.Nil(t, s.AddMessage(m))

		ids, err := s.WithdrawScheduled("mytopic", "seq-withdraw")
		require.Nil(t, err)
		require.Equal(t, []string{m.ID}, ids)

		_, err = s.ScheduledMessageBySequenceID("mytopic", "seq-withdraw")
		require.ErrorIs(t, err, model.ErrMessageNotFound)

		// Withdrawing again, or an unknown key, is an explicit not-found rather than a silent ok
		_, err = s.WithdrawScheduled("mytopic", "seq-withdraw")
		require.ErrorIs(t, err, model.ErrMessageNotFound)
		_, err = s.WithdrawScheduled("mytopic", "never-existed")
		require.ErrorIs(t, err, model.ErrMessageNotFound)

		// A published (already delivered) message cannot be withdrawn
		delivered := newScheduledMessage("mytopic", "seq-sent", "already out")
		require.Nil(t, s.AddMessage(delivered))
		require.Nil(t, s.MarkPublished(delivered))
		_, err = s.WithdrawScheduled("mytopic", "seq-sent")
		require.ErrorIs(t, err, model.ErrMessageNotFound)
	})
}

func TestStore_ReplaceAndWithdraw_RejectClaimedMessage(t *testing.T) {
	// Postgres-only: once the delayed sender has claimed a due row, replacing or withdrawing it
	// cannot change what subscribers are about to receive, so both operations return
	// ErrScheduledMessageClaimed and leave the claimed row untouched.
	s := newTestPostgresStore(t) // skips when NTFY_TEST_DATABASE_URL is unset
	m := newScheduledMessage("mytopic", "seq-claimed", "about to be delivered")
	require.Nil(t, s.AddMessage(m))
	require.Nil(t, s.UpdateMessageTime(m.ID, time.Now().Add(-time.Minute).Unix()))

	due, err := s.MessagesDue()
	require.Nil(t, err)
	require.Len(t, due, 1)
	require.Equal(t, m.ID, due[0].ID)

	replacement := newScheduledMessage("mytopic", "seq-claimed", "too late")
	_, err = s.ReplaceScheduled(replacement)
	require.ErrorIs(t, err, message.ErrScheduledMessageClaimed)

	_, err = s.WithdrawScheduled("mytopic", "seq-claimed")
	require.ErrorIs(t, err, message.ErrScheduledMessageClaimed)

	// The claimed row survived both attempts with its original content
	all, err := s.Messages("mytopic", model.SinceAllMessages, true)
	require.Nil(t, err)
	require.Len(t, all, 1)
	require.Equal(t, m.ID, all[0].ID)
	require.Equal(t, "about to be delivered", all[0].Message)
}
