package server

import (
	"errors"
	"time"

	"heckel.io/ntfy/v2/log"
	"heckel.io/ntfy/v2/user"
)

// tokenLifecycleRecheckInterval is the local reconciliation interval for long-lived streams whose
// credential was removed or shortened out-of-band (CLI, another node, or a management write that
// did not explicitly notify this process). Explicit API revocation cancels matching streams at
// once; this ticker is the bounded safety net.
const tokenLifecycleRecheckInterval = time.Second

const tagTokenLifecycle = "token_lifecycle"

// runTokenLifecycleReaper periodically reconciles live device streams with the token table.
func (s *Server) runTokenLifecycleReaper() {
	ticker := time.NewTicker(tokenLifecycleRecheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.tokenLifecycleQuit:
			return
		case <-ticker.C:
			s.recheckTokenSubscribers()
		}
	}
}

// cancelTokenSubscribers closes every local stream authenticated with exactly token. Other tokens
// belonging to the same user are untouched. It is safe to call after a deletion and from the
// periodic reaper.
func (s *Server) cancelTokenSubscribers(token string) {
	if token == "" {
		return
	}
	for _, t := range s.allTopics() {
		t.CancelSubscriberToken(token)
	}
}

// tokenLifecycleChanged applies the immediate part of a token update: an expiry moved into the
// past closes matching streams right away. A future shortened expiry is enforced by the reaper
// when the deadline is reached.
func (s *Server) tokenLifecycleChanged(t *user.Token) {
	if t == nil {
		return
	}
	if t.Expires.Unix() != 0 && !t.Expires.After(time.Now()) {
		log.Tag(tagTokenLifecycle).
			Field("token_prefix", tokenPrefixForLog(t.Value)).
			Info("Token expiry is already in the past; canceling its active subscriptions")
		s.cancelTokenSubscribers(t.Value)
	}
}

func (s *Server) recheckTokenSubscribers() {
	if s.userManager == nil {
		return
	}
	seen := make(map[TokenCredential]struct{})
	for _, t := range s.allTopics() {
		for _, cred := range t.TokenCredentials() {
			key := TokenCredential{UserID: cred.UserID, Token: cred.Token}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			token, err := s.userManager.Token(cred.UserID, cred.Token)
			if errors.Is(err, user.ErrTokenNotFound) {
				log.Tag(tagTokenLifecycle).
					Field("user_id", cred.UserID).
					Field("token_prefix", tokenPrefixForLog(cred.Token)).
					Debug("Live subscription uses a deleted token; canceling it")
				s.cancelTokenSubscribers(cred.Token)
				continue
			}
			if err != nil {
				// A database hiccup must not kill valid connections; retry on the next tick.
				log.Tag(tagTokenLifecycle).Err(err).Warn("Cannot recheck token lifecycle; keeping subscriptions")
				continue
			}
			if token.Expires.Unix() != 0 && !token.Expires.After(time.Now()) {
				log.Tag(tagTokenLifecycle).
					Field("user_id", cred.UserID).
					Field("token_prefix", tokenPrefixForLog(cred.Token)).
					Debug("Live subscription token expired; canceling it")
				s.cancelTokenSubscribers(cred.Token)
			}
		}
	}
}
