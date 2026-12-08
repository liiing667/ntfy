// Package client provides a ntfy client to publish and subscribe to topics
package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"heckel.io/ntfy/v2/log"
	"heckel.io/ntfy/v2/util"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	// MessageEvent identifies a message event
	MessageEvent = "message"
)

const (
	maxResponseBytes = 4096
)

const (
	// defaultMessageChanSize is the buffer size of the shared Messages channel and of each
	// per-subscription delivery channel.
	defaultMessageChanSize = 50

	// minReconnectDelay is the first wait after a failed connection; repeated failures use an
	// incremental backoff up to maxReconnectDelay.
	minReconnectDelay = 10 * time.Second
	maxReconnectDelay = 5 * time.Minute

	// httpHeaderMessagesTruncated is set by the server when a replay cannot fit the poll size
	// budget: older messages were dropped, so the resumed stream has a gap.
	httpHeaderMessagesTruncated = "X-Messages-Truncated"
)

var (
	topicRegex = regexp.MustCompile(`^[-_A-Za-z0-9]{1,64}$`) // Same as in server/server.go
)

// ErrMessageHistoryTruncated is surfaced on a subscription's error channel when the server
// signals that a replay could not return the full history (X-Messages-Truncated), or that the
// previously confirmed marker has expired and messages may have been lost. A consumer must
// surface this instead of silently skipping the gap.
var ErrMessageHistoryTruncated = errors.New("message history truncated: some messages could not be delivered")

// Client is the ntfy client that can be used to publish and subscribe to topics
type Client struct {
	Messages      chan *Message
	config        *Config
	httpClient    *http.Client
	subscriptions map[string]*subscription
	mu            sync.Mutex

	// reconnectDelay is the wait after a failed/closed stream before the next connection
	// attempt. It is a field only so tests do not have to wait minReconnectDelay.
	reconnectDelay time.Duration
}

// Message is a struct that represents a ntfy message
type Message struct { // TODO combine with server.message
	ID         string
	Event      string
	Time       int64
	Topic      string
	Message    string
	Title      string
	Priority   int
	Tags       []string
	Click      string
	Icon       string
	Attachment *Attachment

	// Additional fields
	TopicURL       string
	SubscriptionID string
	Raw            string

	// Truncated is true when this message follows a history gap: the server could not replay
	// every message after the confirmed position (replay budget or expired/trimmed history), so
	// at least one older message was missed.
	Truncated bool
}

// Attachment represents a message attachment
type Attachment struct {
	Name    string `json:"name"`
	Type    string `json:"type,omitempty"`
	Size    int64  `json:"size,omitempty"`
	Expires int64  `json:"expires,omitempty"`
	URL     string `json:"url"`
	Owner   string `json:"-"` // IP address of uploader, used for rate limiting
}

// ResumeCursor is a confirmed position in a topic. It is persisted by the consumer and passed
// back to SubscribeWithCursor when restarting, so the stream resumes strictly after the last
// fully handled message instead of silently replaying or skipping history.
type ResumeCursor struct {
	MessageID   string
	MessageTime int64
}

// subscription holds the runtime state of one Subscribe call. The three positions are kept
// separate on purpose:
//   - received:   every ID the HTTP stream has handed us (dedup basis for at-least-once replays),
//   - delivered:  IDs buffered in Messages or handed to a consumer that has not confirmed them,
//   - lastAck*:   the confirmed position, the only one safe to resume from after a restart.
type subscription struct {
	ID       string
	topicURL string
	cancel   context.CancelFunc

	// Messages carries this subscription's messages that have been received but not confirmed
	// yet. A channel per subscription makes Unsubscribe reliable: a full channel belonging to
	// one subscription can no longer block another subscription, and cancelling the context
	// discards every late delivery of a cancelled subscription instead of leaking it.
	Messages chan *Message

	// shared is the Client.Messages channel kept for backwards compatibility with callers that
	// read from a single shared channel. May be nil.
	shared chan *Message

	// errs receives stream errors, notably ErrMessageHistoryTruncated. Buffered and optional to
	// consume, so it can never block the receive loop.
	errs chan error

	mu sync.Mutex

	received  map[string]struct{}
	delivered map[string]struct{}

	lastAckID   string
	lastAckTime int64

	// resumeCursor is the initial since=<id> marker (from SubscribeWithCursor); afterwards the
	// live cursor is derived from the confirmed position.
	resumeCursor string

	// gap records a signalled truncation/expired history; the next delivered message is flagged
	// Truncated and the error is reported once.
	gap bool
}

// New creates a new Client using a given Config
func New(config *Config) *Client {
	return &Client{
		Messages:       make(chan *Message, defaultMessageChanSize), // Allow reading a few messages
		config:         config,
		httpClient:     http.DefaultClient,
		subscriptions:  make(map[string]*subscription),
		reconnectDelay: minReconnectDelay,
	}
}

// NewWithHTTPClient creates a Client whose HTTP requests run through the given http.Client. This
// is mostly useful in tests to inject a custom RoundTripper.
func NewWithHTTPClient(config *Config, httpClient *http.Client) *Client {
	c := New(config)
	if httpClient != nil {
		c.httpClient = httpClient
	}
	return c
}

// SetReconnectDelay sets a fixed wait between (re)connection attempts. The default client uses
// an incremental backoff starting at 10s; this method exists primarily so tests do not have to
// wait that long. Passing 0 restores the default backoff.
func (c *Client) SetReconnectDelay(delay time.Duration) {
	if delay <= 0 {
		delay = minReconnectDelay
	}
	c.reconnectDelay = delay
}

// Publish sends a message to a specific topic, optionally using options.
// See PublishReader for details.
func (c *Client) Publish(topic, message string, options ...PublishOption) (*Message, error) {
	return c.PublishReader(topic, strings.NewReader(message), options...)
}

// PublishReader sends a message to a specific topic, optionally using options.
//
// A topic can be either a full URL (e.g. https://myhost.lan/mytopic), a short URL which is then prepended https://
// (e.g. myhost.lan -> https://myhost.lan), or a short name which is expanded using the default host in the
// config (e.g. mytopic -> https://ntfy.sh/mytopic).
//
// To pass title, priority and tags, check out WithTitle, WithPriority, WithTagsList, WithDelay, WithNoCache,
// WithNoFirebase, and the generic WithHeader.
func (c *Client) PublishReader(topic string, body io.Reader, options ...PublishOption) (*Message, error) {
	topicURL, err := c.expandTopicURL(topic)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequest("POST", topicURL, body)
	if err != nil {
		return nil, err
	}
	for _, option := range options {
		if err := option(req); err != nil {
			return nil, err
		}
	}
	log.Debug("%s Publishing message with headers %s", util.ShortTopicURL(topicURL), req.Header)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New(strings.TrimSpace(string(b)))
	}
	m, err := toMessage(string(b), topicURL, "")
	if err != nil {
		return nil, err
	}
	return m, nil
}

// Poll queries a topic for all (or a limited set) of messages. Unlike Subscribe, this method only polls for
// messages and does not subscribe to messages that arrive after this call.
//
// A topic can be either a full URL (e.g. https://myhost.lan/mytopic), a short URL which is then prepended https://
// (e.g. myhost.lan -> https://myhost.lan), or a short name which is expanded using the default host in the
// config (e.g. mytopic -> https://ntfy.sh/mytopic).
//
// By default, all messages will be returned, but you can change this behavior using a SubscribeOption.
// See WithSince, WithSinceAll, WithSinceUnixTime, WithScheduled, and the generic WithQueryParam.
func (c *Client) Poll(topic string, options ...SubscribeOption) ([]*Message, error) {
	topicURL, err := c.expandTopicURL(topic)
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	messages := make([]*Message, 0)
	msgChan := make(chan *Message)
	errChan := make(chan error, 1)
	log.Debug("%s Polling from topic", util.ShortTopicURL(topicURL))
	options = append(options, WithPoll())
	go func() {
		err := performSubscribeRequest(ctx, c.httpClient, msgChan, nil, topicURL, "", options...)
		close(msgChan)
		errChan <- err
	}()
	for m := range msgChan {
		messages = append(messages, m)
	}
	return messages, <-errChan
}

// Subscribe subscribes to a topic to listen for newly incoming messages. The method starts a connection in the
// background and returns new messages via the per-subscription channel (SubscriptionMessages) as well as the
// shared Messages channel.
//
// A topic can be either a full URL (e.g. https://myhost.lan/mytopic), a short URL which is then prepended https://
// (e.g. myhost.lan -> https://myhost.lan), or a short name which is expanded using the default host in the
// config (e.g. mytopic -> https://ntfy.sh/mytopic).
//
// By default, only new messages will be returned, but you can change this behavior using a SubscribeOption.
// See WithSince, WithSinceAll, WithSinceUnixTime, WithScheduled, and the generic WithQueryParam.
//
// Messages are confirmed with Ack: an unconfirmed message is replayed after a reconnect. Use Unsubscribe to
// stop a subscription; it cancels the connection immediately and guarantees that no further message of this
// subscription is delivered, even if the server keeps streaming buffered messages while the HTTP connection
// winds down.
//
// The method returns a unique subscriptionID that can be used in Unsubscribe, Ack, SubscriptionMessages
// and SubscriptionError.
func (c *Client) Subscribe(topic string, options ...SubscribeOption) (string, error) {
	return c.SubscribeWithCursor(topic, nil, options...)
}

// SubscribeWithCursor is Subscribe with an explicit confirmed position. Pass the cursor persisted from a
// previous run to resume strictly after the last fully handled message: the stream is opened with
// since=<cursor ID>, duplicates are dropped by ID, and an unresolvable/expired marker or a truncated replay
// is reported as ErrMessageHistoryTruncated instead of being silently skipped. A nil cursor starts a fresh
// subscription governed by the WithSince options.
func (c *Client) SubscribeWithCursor(topic string, cursor *ResumeCursor, options ...SubscribeOption) (string, error) {
	topicURL, err := c.expandTopicURL(topic)
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	subscriptionID := util.RandomString(10)
	log.Debug("%s Subscribing to topic", util.ShortTopicURL(topicURL))
	ctx, cancel := context.WithCancel(context.Background())
	sub := newSubscription(subscriptionID, topicURL)
	if cursor != nil {
		sub.resumeCursor = cursor.MessageID
		sub.lastAckID = cursor.MessageID
		sub.lastAckTime = cursor.MessageTime
	}
	sub.cancel = cancel
	c.subscriptions[subscriptionID] = sub
	sub.shared = c.Messages
	go c.handleSubscribeConnLoop(ctx, sub, options...)
	return subscriptionID, nil
}

func newSubscription(subscriptionID, topicURL string) *subscription {
	return &subscription{
		ID:        subscriptionID,
		topicURL:  topicURL,
		Messages:  make(chan *Message, defaultMessageChanSize),
		errs:      make(chan error, 8),
		received:  make(map[string]struct{}),
		delivered: make(map[string]struct{}),
	}
}

// Unsubscribe unsubscribes from a topic that has been previously subscribed to using the unique
// subscriptionID returned in Subscribe. It cancels the background connection immediately and stops any
// further delivery for this subscription: messages the server still sends while the HTTP connection is
// winding down are discarded rather than pushed into the channel. The per-subscription channel is closed
// once the receive loop has stopped.
func (c *Client) Unsubscribe(subscriptionID string) {
	c.mu.Lock()
	sub, ok := c.subscriptions[subscriptionID]
	if !ok {
		c.mu.Unlock()
		return
	}
	delete(c.subscriptions, subscriptionID)
	c.mu.Unlock()
	log.Debug("%s Unsubscribing", util.ShortTopicURL(sub.topicURL))
	sub.cancel()
}

// SubscriptionMessages returns the channel delivering the messages of one subscription. It returns nil
// for an unknown (already unsubscribed) subscription.
func (c *Client) SubscriptionMessages(subscriptionID string) <-chan *Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	if sub, ok := c.subscriptions[subscriptionID]; ok {
		return sub.Messages
	}
	return nil
}

// ActiveSubscriptionIDs returns the IDs of all currently live subscriptions. It is intended for
// orderly shutdown (e.g. tests) that must stop every stream without exiting the process.
func (c *Client) ActiveSubscriptionIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := make([]string, 0, len(c.subscriptions))
	for id := range c.subscriptions {
		ids = append(ids, id)
	}
	return ids
}

// SubscriptionError returns a channel that receives stream errors for one subscription, notably
// ErrMessageHistoryTruncated when a replay has a gap. Consuming it is optional; the channel is buffered so
// it never blocks the receive loop.
func (c *Client) SubscriptionError(subscriptionID string) <-chan error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if sub, ok := c.subscriptions[subscriptionID]; ok {
		return sub.errs
	}
	return nil
}

// Ack confirms that the message with the given ID (and every older message of this subscription) has been
// fully handled, e.g. the consumer command ran. The confirmed ID becomes the resume position for the next
// reconnect or process restart: it is the only position that survives, so callers must only Ack after
// successful handling. A slow consumer does not lose the basis for this confirmation: unconfirmed messages
// stay buffered or are replayed from the last confirmed position.
func (c *Client) Ack(subscriptionID, messageID string, messageTime int64) {
	c.mu.Lock()
	sub, ok := c.subscriptions[subscriptionID]
	c.mu.Unlock()
	if !ok {
		return
	}
	sub.ack(messageID, messageTime)
}

func (s *subscription) ack(messageID string, messageTime int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastAckID = messageID
	s.lastAckTime = messageTime
	delete(s.delivered, messageID)
}

// LastAck returns the confirmed position of a subscription: the message ID and Unix timestamp of the
// newest confirmed message. Empty values mean nothing has been confirmed yet. Persist this and pass it
// back via SubscribeWithCursor after a restart.
func (c *Client) LastAck(subscriptionID string) (id string, messageTime int64) {
	c.mu.Lock()
	sub, ok := c.subscriptions[subscriptionID]
	c.mu.Unlock()
	if !ok {
		return "", 0
	}
	sub.mu.Lock()
	defer sub.mu.Unlock()
	return sub.lastAckID, sub.lastAckTime
}

// LastAckCursor returns the confirmed position as a ResumeCursor, or nil if nothing has been confirmed.
func (c *Client) LastAckCursor(subscriptionID string) *ResumeCursor {
	id, t := c.LastAck(subscriptionID)
	if id == "" {
		return nil
	}
	return &ResumeCursor{MessageID: id, MessageTime: t}
}

func (c *Client) expandTopicURL(topic string) (string, error) {
	if strings.HasPrefix(topic, "http://") || strings.HasPrefix(topic, "https://") {
		return topic, nil
	} else if strings.Contains(topic, "/") {
		return fmt.Sprintf("https://%s", topic), nil
	}
	if !topicRegex.MatchString(topic) {
		return "", fmt.Errorf("invalid topic name: %s", topic)
	}
	return fmt.Sprintf("%s/%s", c.config.DefaultHost, topic), nil
}

// handleSubscribeConnLoop maintains one HTTP stream per subscription, reconnecting with an
// incremental backoff and resuming from the confirmed position instead of losing messages.
func (c *Client) handleSubscribeConnLoop(ctx context.Context, sub *subscription, options ...SubscribeOption) {
	defer close(sub.Messages)
	delay := c.reconnectDelay
	for {
		err := performSubscribeRequest(ctx, c.httpClient, nil, sub.handleMessage, sub.topicURL, sub.ID, c.requestOptions(sub, options)...)
		if ctx.Err() != nil {
			log.Info("%s Connection exited", util.ShortTopicURL(sub.topicURL))
			return
		}
		if err != nil {
			log.Warn("%s Connection failed: %s", util.ShortTopicURL(sub.topicURL), err.Error())
			sub.reportError(err)
		}
		select {
		case <-ctx.Done():
			log.Info("%s Connection exited", util.ShortTopicURL(sub.topicURL))
			return
		case <-time.After(delay):
		}
		if c.reconnectDelay == minReconnectDelay {
			delay *= 2
			if delay > maxReconnectDelay {
				delay = maxReconnectDelay
			}
		} else {
			delay = c.reconnectDelay // Test mode: fixed short delay
		}
	}
}

// requestOptions builds the options for one connection attempt. Once a position has been
// confirmed (or an initial resume cursor was given), the stream is opened with since=<id> so the
// server replays every message after it rather than relying on "only new messages", which would
// lose messages published while disconnected. Caller-provided WithSince options still govern the
// very first connection before anything is confirmed.
func (c *Client) requestOptions(sub *subscription, options []SubscribeOption) []SubscribeOption {
	cursor := sub.currentCursor()
	if cursor == "" {
		return options
	}
	filtered := make([]SubscribeOption, 0, len(options)+1)
	for _, option := range options {
		if !isSinceOption(option) {
			filtered = append(filtered, option)
		}
	}
	return append(filtered, WithSince(cursor))
}

func (s *subscription) currentCursor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastAckID != "" {
		return s.lastAckID
	}
	return s.resumeCursor
}

func isSinceOption(option SubscribeOption) bool {
	// Apply the option to a throwaway request and look for the internal marker header set by
	// WithSince. A defined function type loses its identity when converted to the unnamed
	// SubscribeOption function type, so an interface marker cannot be used.
	req, err := http.NewRequest(http.MethodGet, "http://internal.local", nil)
	if err != nil {
		return false
	}
	if err := option(req); err != nil {
		return false
	}
	return req.Header.Get(internalSinceOptionHeader) != ""
}

// IsSinceOption reports whether an option sets the "since" query parameter. Callers managing
// their own resume cursor (e.g. the CLI's state file) use it to drop caller-provided since
// options before subscribing with the persisted cursor.
func IsSinceOption(option SubscribeOption) bool {
	return isSinceOption(option)
}

// handleMessage is invoked for every event the stream emits. It keeps the received/delivered
// positions apart, drops redeliveries by ID, flags gaps, and applies backpressure on the
// per-subscription channel. A stopped context (Unsubscribe) makes every late delivery a no-op,
// so old messages cannot enter the channel after cancellation.
func (s *subscription) handleMessage(ctx context.Context, m *Message, truncated bool) bool {
	if m.Event != MessageEvent {
		return ctx.Err() == nil
	}
	s.mu.Lock()
	if _, ok := s.received[m.ID]; ok {
		s.mu.Unlock()
		log.Trace("%s Dropping duplicate message %s", util.ShortTopicURL(s.topicURL), m.ID)
		return ctx.Err() == nil
	}
	// A confirmed marker the server no longer knows (expired/trimmed history) falls back to a
	// full-history replay: MessagesAfterMarker never returns anything older than the marker's
	// time, so a replayed message with an earlier timestamp proves the fallback happened, i.e.
	// messages between the confirmed position and the retained history may be missing.
	if s.lastAckID != "" && m.Time < s.lastAckTime && !truncated {
		truncated = true
		log.Warn("%s Confirmed marker %s not found in retained history; history may have gaps",
			util.ShortTopicURL(s.topicURL), s.lastAckID)
	}
	if truncated || s.gap {
		m.Truncated = true
		s.gap = false
	}
	s.received[m.ID] = struct{}{}
	s.delivered[m.ID] = struct{}{}
	s.mu.Unlock()
	if m.Truncated {
		s.reportError(fmt.Errorf("%w: before message %s", ErrMessageHistoryTruncated, m.ID))
	}
	select {
	case <-ctx.Done():
		return false // Subscription cancelled: do not deliver this (or any later) message
	case s.Messages <- m:
	}
	if s.shared != nil {
		// The shared channel is a backwards-compatibility convenience. It must never exert
		// backpressure on the authoritative per-subscription channel (or on other subscriptions):
		// if nobody drains it, drop the shared copy rather than stalling this subscription.
		select {
		case s.shared <- m:
		default:
			log.Trace("%s Shared Messages channel full; dropping shared copy of %s",
				util.ShortTopicURL(s.topicURL), m.ID)
		}
	}
	return true
}

func (s *subscription) reportError(err error) {
	select {
	case s.errs <- err:
	default: // Never block the receive loop on an unconsumed error channel
	}
}

// performSubscribeRequest opens one /json stream and calls deliver for each message event.
// deliver returns false to request an immediate stop (subscription cancelled). The truncation
// state of the response header applies to the whole replay: messages replayed after a truncated
// history arrive behind a gap. msgChan is used by Poll; the per-subscription deliver callback by
// Subscribe. Exactly one of the two is non-nil.
func performSubscribeRequest(ctx context.Context, httpClient *http.Client, msgChan chan *Message,
	deliver func(ctx context.Context, m *Message, truncated bool) bool, topicURL string, subscriptionID string,
	options ...SubscribeOption) error {
	streamURL := fmt.Sprintf("%s/json", topicURL)
	log.Debug("%s Listening to %s", util.ShortTopicURL(topicURL), streamURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
	if err != nil {
		return err
	}
	for _, option := range options {
		if err := option(req); err != nil {
			return err
		}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
		if err != nil {
			return err
		}
		return errors.New(strings.TrimSpace(string(b)))
	}
	truncated := resp.Header.Get(httpHeaderMessagesTruncated) != ""
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		messageJSON := scanner.Text()
		m, err := toMessage(messageJSON, topicURL, subscriptionID)
		if err != nil {
			return err
		}
		log.Trace("%s Message received: %s", util.ShortTopicURL(topicURL), messageJSON)
		if m.Event != MessageEvent {
			continue
		}
		if msgChan != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case msgChan <- m:
			}
			continue
		}
		if !deliver(ctx, m, truncated) {
			return nil
		}
	}
	return scanner.Err()
}

func toMessage(s, topicURL, subscriptionID string) (*Message, error) {
	var m *Message
	if err := json.NewDecoder(strings.NewReader(s)).Decode(&m); err != nil {
		return nil, err
	}
	m.TopicURL = topicURL
	m.SubscriptionID = subscriptionID
	m.Raw = s
	return m, nil
}
