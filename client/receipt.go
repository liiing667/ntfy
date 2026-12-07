package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// PublishReceipt is the server's reconciliation state for a stable publish identity.
type PublishReceipt struct {
	PublishID     string   `json:"publish_id"`
	Topic         string   `json:"topic"`
	MessageID     string   `json:"message_id"`
	State         string   `json:"state"`
	Fingerprint   string   `json:"fingerprint,omitempty"`
	DeliveryCount int      `json:"delivery_count"`
	Attempts      int      `json:"attempts"`
	CreatedAt     int64    `json:"created_at"`
	UpdatedAt     int64    `json:"updated_at"`
	LastError     string   `json:"last_error,omitempty"`
	Message       *Message `json:"message,omitempty"`
	Replayed      bool     `json:"replayed,omitempty"`
}

// WithPublishID attaches a caller-generated stable publication identity. The same ID must be
// reused when retrying an uncertain publish; the server returns the original message instead of
// delivering a second copy when the first attempt was committed.
func WithPublishID(publishID string) PublishOption {
	return WithHeader("X-Publish-Id", publishID)
}

// WithIdempotencyKey is the standard-header alias for WithPublishID.
func WithIdempotencyKey(key string) PublishOption {
	return WithHeader("Idempotency-Key", key)
}

// PublishReceipt queries the durable result of a publish made with WithPublishID. A missing
// receipt returns (nil, nil), meaning the request has no durable server-side submission.
func (c *Client) PublishReceipt(topic, publishID string) (*PublishReceipt, error) {
	topicURL, err := c.expandTopicURL(topic)
	if err != nil {
		return nil, err
	}
	receiptURL := topicURL + "/publish-receipt/" + url.PathEscape(publishID)
	req, err := http.NewRequest(http.MethodGet, receiptURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTPClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		b, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorResponseBytes))
		if err != nil {
			return nil, err
		}
		return nil, errors.New(strings.TrimSpace(string(b)))
	}
	var receipt PublishReceipt
	if err := json.NewDecoder(resp.Body).Decode(&receipt); err != nil {
		return nil, err
	}
	return &receipt, nil
}
