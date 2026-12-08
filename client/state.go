package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// TopicState is the confirmed position of one subscribed topic. It is persisted between process
// restarts so a resumed subscription knows exactly where to continue, and records an unresolved
// history gap that must not be hidden from the user.
type TopicState struct {
	// MessageID/MessageTime identify the newest message the consumer command has successfully
	// finished handling. The next subscription resumes strictly after MessageID.
	MessageID   string `json:"message_id"`
	MessageTime int64  `json:"message_time"`

	// Gap is set when the server could not replay the full history after the confirmed position
	// (replay budget truncation, or expired/trimmed history). It is kept until the next
	// successful confirmation so a restart still reports the gap instead of silently skipping.
	Gap bool `json:"gap,omitempty"`
}

// StateStore persists confirmed subscription positions per topic in a JSON file. Writes are
// atomic (temp file + rename) so a crash can never leave a half-written confirmation behind:
// the worst case is the previous file, which only re-runs a command, never skips a message.
type StateStore struct {
	mu       sync.Mutex
	filename string
	state    map[string]*TopicState
}

// NewStateStore loads the state file at filename. A missing file is a valid empty store; a
// malformed file returns an error rather than silently discarding confirmed positions.
func NewStateStore(filename string) (*StateStore, error) {
	store := &StateStore{
		filename: filename,
		state:    make(map[string]*TopicState),
	}
	b, err := os.ReadFile(filename)
	if errors.Is(err, os.ErrNotExist) {
		return store, nil
	} else if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &store.state); err != nil {
		return nil, fmt.Errorf("cannot parse subscription state file %s: %w", filename, err)
	}
	if store.state == nil {
		store.state = make(map[string]*TopicState)
	}
	return store, nil
}

// Cursor returns the confirmed position of a topic, or nil if nothing has been confirmed yet.
func (s *StateStore) Cursor(topic string) *ResumeCursor {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts, ok := s.state[topic]
	if !ok || ts.MessageID == "" {
		return nil
	}
	return &ResumeCursor{MessageID: ts.MessageID, MessageTime: ts.MessageTime}
}

// TopicState returns a copy of the persisted state of a topic, or nil if unknown.
func (s *StateStore) TopicState(topic string) *TopicState {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts, ok := s.state[topic]
	if !ok {
		return nil
	}
	copy := *ts
	return &copy
}

// Confirm records the confirmed position of a topic and clears any recorded gap, persisting the
// change immediately: the message is only treated as handled once this is on disk, so a process
// crash after a command ran but before the next line cannot make the run invisible.
//
// A gap flagged for this exact confirmation must be preserved: runSubscription calls MarkGap and
// Confirm for the same truncated message, and overwriting the record here would silently discard
// the history-gap warning. Callers that have resolved the gap use ClearGap.
func (s *StateStore) Confirm(topic, messageID string, messageTime int64) error {
	return s.confirm(topic, messageID, messageTime, false)
}

// ConfirmAndClearGap records the confirmed position and explicitly clears any gap marker in the
// same atomic write. It is used once the consumer has acknowledged and moved past a gap.
func (s *StateStore) ConfirmAndClearGap(topic, messageID string, messageTime int64) error {
	return s.confirm(topic, messageID, messageTime, true)
}

func (s *StateStore) confirm(topic, messageID string, messageTime int64, clearGap bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	previous, hadPrevious := s.state[topic]
	next := &TopicState{MessageID: messageID, MessageTime: messageTime}
	if hadPrevious && previous.Gap && !clearGap {
		next.Gap = true // Preserve an unresolved gap across the confirmation of its first message.
	}
	s.state[topic] = next
	return s.writeLocked()
}

// ClearGap removes the gap marker of a topic while keeping its confirmed position.
func (s *StateStore) ClearGap(topic string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ts, ok := s.state[topic]; ok {
		ts.Gap = false
		return s.writeLocked()
	}
	return nil
}

// MarkGap records that the topic's history has an unresolved gap and persists it, so the warning
// survives a restart until the next confirmation.
func (s *StateStore) MarkGap(topic string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts, ok := s.state[topic]
	if !ok {
		ts = &TopicState{}
		s.state[topic] = ts
	}
	ts.Gap = true
	return s.writeLocked()
}

func (s *StateStore) writeLocked() error {
	b, err := json.MarshalIndent(s.state, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(s.filename)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".ntfy-state-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0600); err != nil {
		return err
	}
	return os.Rename(tmpName, s.filename)
}
