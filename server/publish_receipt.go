package server

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"heckel.io/ntfy/v2/log"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/util"
)

const (
	headerPublishID     = "X-Publish-Id"
	headerPublishReplay = "X-Publish-Replay"
)

var (
	// publishKeyRegex accepts caller-generated opaque identities. It is intentionally separate
	// from the 12-character message ID: a publish key can be a UUID or a stable business ID.
	publishKeyRegex = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{7,127}$`)

	// publishReceiptPathRegex matches GET /<topic>/publish-receipt/<publish-key>.
	publishReceiptPathRegex = regexp.MustCompile(`^/([-_A-Za-z0-9]{1,64})/publish-receipt/([A-Za-z0-9][A-Za-z0-9._:-]{7,127})$`)
)

func publishKeyFromRequest(r *http.Request) (string, *errHTTP) {
	key := readParam(r, headerPublishID, "publish-id", "idempotency-key")
	if key == "" {
		return "", nil
	}
	if !publishKeyRegex.MatchString(key) {
		return "", errHTTPBadRequestPublishKeyInvalid
	}
	return key, nil
}

// handlePublishReceipt returns the durable state of a publish made with a stable key.
func (s *Server) handlePublishReceipt(w http.ResponseWriter, r *http.Request, _ *visitor) error {
	matches := publishReceiptPathRegex.FindStringSubmatch(r.URL.Path)
	if len(matches) != 3 {
		return errHTTPInternalErrorInvalidPath
	}
	topicID, key := matches[1], matches[2]
	receipt, err := s.messageCache.GetPublishReceipt(key)
	if err != nil {
		return err
	}
	if receipt == nil || receipt.Topic != topicID {
		return errHTTPNotFound.Fields(log.Context{"topic": topicID, "publish_id": key})
	}
	if receipt.MessageID != "" {
		msg, err := s.messageCache.Message(receipt.MessageID)
		if err == nil {
			msg.PublishID = key
			receipt.Message = msg.ForJSON()
		} else if !errors.Is(err, model.ErrMessageNotFound) {
			return err
		}
	}
	return s.writeJSON(w, receipt)
}

// publishFingerprint identifies the substantive request content for an idempotency key. It uses
// the normalized message rather than the generated message ID/timestamp so a retry with the same
// logical publication compares equal even if a prior attempt died before its response was sent.
func publishFingerprint(m *model.Message, body *util.PeekedReadCloser) string {
	h := sha256.New()
	fmt.Fprintf(h, "topic=%s\n", m.Topic)
	fmt.Fprintf(h, "message=%s\n", m.Message)
	fmt.Fprintf(h, "title=%s\n", m.Title)
	fmt.Fprintf(h, "priority=%d\n", m.Priority)
	fmt.Fprintf(h, "content_type=%s\n", m.ContentType)
	fmt.Fprintf(h, "encoding=%s\n", m.Encoding)
	fmt.Fprintf(h, "tags=%s\n", strings.Join(m.Tags, ","))
	fmt.Fprintf(h, "click=%s\n", m.Click)
	fmt.Fprintf(h, "icon=%s\n", m.Icon)
	if m.Attachment != nil {
		fmt.Fprintf(h, "attachment_name=%s\n", m.Attachment.Name)
		fmt.Fprintf(h, "attachment_type=%s\n", m.Attachment.Type)
		fmt.Fprintf(h, "attachment_url=%s\n", m.Attachment.URL)
	}
	if body != nil && len(body.PeekedBytes) > 0 {
		h.Write(body.PeekedBytes)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Server) observeTopicDelivery(m *model.Message, count int) {
	if m == nil || m.PublishID == "" || count <= 0 || s.messageCache == nil {
		return
	}
	if err := s.messageCache.IncrementPublishReceiptDelivery(m.PublishID, count); err != nil {
		log.Tag(tagPublish).Err(err).With(m).Warn("Unable to update publish receipt delivery count")
	}
}
