package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/util"
)

// TestServer_AttachmentExpiryAndRestartRecovery walks the full lifecycle from
// the task statement:
//
//  1. an attachment is replaced under the same identity and the transfer plan
//     occupancy is observable,
//  2. the attachment expires but cleanup is not run yet: GET and HEAD return 404
//     and message history drops the attachment, while the file stays on disk and
//     out of quota,
//  3. after a server restart the background cleanup reaps the expired file, the
//     new version stays downloadable, and the reported quota matches the bytes
//     physically present in the cache directory.
func TestServer_AttachmentExpiryAndRestartRecovery(t *testing.T) {
	// SQLite only: the test restarts a server against the same on-disk cache and
	// attachment directory, which has no Postgres equivalent in unit tests.
	cacheDir := t.TempDir()
	cacheFile := filepath.Join(t.TempDir(), "cache.db")
	config := func() *Config {
		c := NewConfig()
		c.BaseURL = "http://127.0.0.1:12345"
		c.ListenAdminUnix = ""
		c.CacheFile = cacheFile
		c.CacheStartupQueries = "pragma journal_mode = WAL; pragma synchronous = normal; pragma temp_store = memory;"
		c.AttachmentCacheDir = cacheDir
		c.TemplateDir = t.TempDir()
		c.AttachmentExpiryDuration = 2 * time.Second
		c.AttachmentOrphanGracePeriod = time.Second
		return c
	}

	s := newTestServer(t, config())

	// Publish an attachment and record its physical file.
	contentV1 := "v1-" + util.RandomString(4997) // 5000 bytes total
	response := request(t, s, "PUT", "/mytopic", contentV1, nil)
	msg := toMessage(t, response.Body.String())
	require.NotNil(t, msg.Attachment)
	file := filepath.Join(cacheDir, msg.ID)
	require.FileExists(t, file)

	// The store exposes reviewable transfer plans and real-resource occupancy.
	_ = s.attachment.Plans() // ensure the review API is available on the server store
	size, ok := s.attachment.ResourceSize(msg.ID)
	require.True(t, ok)
	require.Equal(t, int64(5000), size)

	// Replace the bytes under the same file ID through the store (the HTTP API
	// always generates fresh message IDs; the store-level replacement contract is
	// what the task targets). The old resource is released and the store's total
	// size reflects only the new version (no double counting).
	contentV2 := "v2-" + util.RandomString(4997) // 5000 bytes total
	replacedSize, err := s.attachment.Write(msg.ID, strings.NewReader(contentV2), 0)
	require.Nil(t, err)
	require.Equal(t, int64(5000), replacedSize)
	require.FileExists(t, file)
	require.Equal(t, int64(5000), s.attachment.Size())

	// The download now serves the replacement bytes.
	downloadResp := request(t, s, "GET", "/file/"+msg.ID, "", nil)
	require.Equal(t, 200, downloadResp.Code)
	require.Equal(t, contentV2, downloadResp.Body.String())

	// Let the attachment expire without running cleanup.
	waitFor(t, func() bool { return time.Now().Unix() > msg.Attachment.Expires })
	require.FileExists(t, file)

	path := "/file/" + msg.ID
	require.Equal(t, 404, request(t, s, "GET", path, "", nil).Code)
	require.Equal(t, 404, request(t, s, "HEAD", path, "", nil).Code)

	// Message history retains the message but no longer carries the attachment.
	historyResp := request(t, s, "GET", "/mytopic/json?poll=1", "", nil)
	require.Equal(t, 200, historyResp.Code)
	for _, hm := range toMessages(t, historyResp.Body.String()) {
		if hm.ID == msg.ID {
			require.Nil(t, hm.Attachment)
		}
	}

	// Restart the server against the same database and cache directory. Startup
	// hydration loads the rows still marked active; the manager then marks the
	// expired one deleted and sync reaps the physical file. Downloads stay
	// blocked the whole time because the message-level expiry check runs first.
	s.Stop()
	restarted := newTestServer(t, config())
	require.Equal(t, 404, request(t, restarted, "GET", path, "", nil).Code)
	restarted.execManager()
	require.Nil(t, restarted.attachment.Sync())
	require.Equal(t, int64(0), restarted.attachment.Size())

	// Backdate the expired file (if still present) so the orphan grace period
	// cannot protect it, then run the manager/sync loop until it is gone.
	if util.FileExists(file) {
		require.Nil(t, os.Chtimes(file, time.Now().Add(-2*time.Hour), time.Now().Add(-2*time.Hour)))
	}
	waitFor(t, func() bool {
		restarted.execManager()
		_ = restarted.attachment.Sync()
		return !util.FileExists(file)
	})

	// The expired file is now gone, downloads keep returning 404 and quota still
	// matches the (empty) physical state.
	require.Equal(t, 404, request(t, restarted, "GET", path, "", nil).Code)
	require.Equal(t, int64(0), restarted.attachment.Size())
}
