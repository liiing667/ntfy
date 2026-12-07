package message

import (
	"database/sql"
	"errors"
	"time"

	"heckel.io/ntfy/v2/model"
)

// Publish receipt states make the difference between a request that never reached durable
// storage, a request the server accepted, and a result whose client acknowledgement was lost.
const (
	PublishReceiptReceived  = "received"  // The stable publish identity was accepted; persistence is in progress
	PublishReceiptPersisted = "persisted" // The message row was committed, before live fan-out
	PublishReceiptDelivered = "delivered" // Local fan-out was handed to subscribers
	PublishReceiptFailed    = "failed"    // Durable persistence was rejected; retry with the same key is safe
)

// PublishReceipt is the durable reconciliation record for a client-supplied publish identity.
type PublishReceipt struct {
	Key           string         `json:"publish_id"`
	Topic         string         `json:"topic"`
	MessageID     string         `json:"message_id"`
	State         string         `json:"state"`
	Fingerprint   string         `json:"fingerprint,omitempty"`
	DeliveryCount int            `json:"delivery_count"`
	Attempts      int            `json:"attempts"`
	CreatedAt     int64          `json:"created_at"`
	UpdatedAt     int64          `json:"updated_at"`
	LastError     string         `json:"last_error,omitempty"`
	Message       *model.Message `json:"message,omitempty"`
	Replayed      bool           `json:"replayed,omitempty"`
}

const (
	sqliteSelectPublishReceiptQuery = `
		SELECT publish_key, topic, message_id, state, fingerprint, delivery_count, attempts, created_at, updated_at, last_error
		FROM publish_receipts WHERE publish_key = ?
	`
	sqliteInsertPublishReceiptQuery = `
		INSERT INTO publish_receipts
			(publish_key, topic, message_id, state, fingerprint, delivery_count, attempts, created_at, updated_at, last_error)
		VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
	`
	sqliteUpdatePublishReceiptProgressQuery = `
		UPDATE publish_receipts
		SET message_id = ?, state = ?, fingerprint = ?, attempts = ?, updated_at = ?, last_error = ?
		WHERE publish_key = ?
	`
	sqliteIncrementPublishReceiptDeliveryQuery = `
		UPDATE publish_receipts
		SET delivery_count = delivery_count + ?, updated_at = ?
		WHERE publish_key = ?
	`

	postgresSelectPublishReceiptQuery = `
		SELECT publish_key, topic, message_id, state, fingerprint, delivery_count, attempts, created_at, updated_at, last_error
		FROM publish_receipts WHERE publish_key = $1
	`
	postgresInsertPublishReceiptQuery = `
		INSERT INTO publish_receipts
			(publish_key, topic, message_id, state, fingerprint, delivery_count, attempts, created_at, updated_at, last_error)
		VALUES ($1, $2, $3, $4, $5, 0, $6, $7, $8, $9)
	`
	postgresUpdatePublishReceiptProgressQuery = `
		UPDATE publish_receipts
		SET message_id = $1, state = $2, fingerprint = $3, attempts = $4, updated_at = $5, last_error = $6
		WHERE publish_key = $7
	`
	postgresIncrementPublishReceiptDeliveryQuery = `
		UPDATE publish_receipts
		SET delivery_count = delivery_count + $1, updated_at = $2
		WHERE publish_key = $3
	`
)

// GetPublishReceipt returns the receipt for a stable publish key. A missing receipt is reported
// as (nil, nil), so callers can distinguish "no durable submission" from a database error.
func (c *Cache) GetPublishReceipt(key string) (*PublishReceipt, error) {
	query := c.publishReceiptQuery(sqliteSelectPublishReceiptQuery, postgresSelectPublishReceiptQuery)
	var r PublishReceipt
	err := c.db.QueryRow(query, key).Scan(
		&r.Key, &r.Topic, &r.MessageID, &r.State, &r.Fingerprint,
		&r.DeliveryCount, &r.Attempts, &r.CreatedAt, &r.UpdatedAt, &r.LastError,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

// InsertPublishReceipt stores the first attempt's receipt.
func (c *Cache) InsertPublishReceipt(r *PublishReceipt) error {
	c.maybeLock()
	defer c.maybeUnlock()
	now := time.Now().Unix()
	if r.CreatedAt == 0 {
		r.CreatedAt = now
	}
	r.UpdatedAt = now
	query := c.publishReceiptQuery(sqliteInsertPublishReceiptQuery, postgresInsertPublishReceiptQuery)
	_, err := c.db.Exec(query,
		r.Key, r.Topic, r.MessageID, r.State, r.Fingerprint, r.Attempts, r.CreatedAt, r.UpdatedAt, r.LastError,
	)
	return err
}

// UpdatePublishReceiptProgress records the current state of an attempt.
func (c *Cache) UpdatePublishReceiptProgress(key, messageID, state, fingerprint, lastError string, attempts int) error {
	c.maybeLock()
	defer c.maybeUnlock()
	query := c.publishReceiptQuery(sqliteUpdatePublishReceiptProgressQuery, postgresUpdatePublishReceiptProgressQuery)
	_, err := c.db.Exec(query, messageID, state, fingerprint, attempts, time.Now().Unix(), lastError, key)
	return err
}

// IncrementPublishReceiptDelivery adds the number of live subscriber sends queued for one message.
func (c *Cache) IncrementPublishReceiptDelivery(key string, count int) error {
	if count <= 0 {
		return nil
	}
	c.maybeLock()
	defer c.maybeUnlock()
	query := c.publishReceiptQuery(sqliteIncrementPublishReceiptDeliveryQuery, postgresIncrementPublishReceiptDeliveryQuery)
	_, err := c.db.Exec(query, count, time.Now().Unix(), key)
	return err
}

func (c *Cache) publishReceiptQuery(sqliteQuery, postgresQuery string) string {
	if c.mu == nil { // PostgreSQL cache uses concurrent connections and no single-writer mutex
		return postgresQuery
	}
	return sqliteQuery
}
