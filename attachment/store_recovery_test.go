package attachment

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/util"
)

// TestStore_TransferPlanReviewable verifies that a write produces a persisted
// transfer plan whose lifecycle is observable through Plans(), and that a
// same-ID replacement reports the new resource without double-counting space.
func TestStore_TransferPlanReviewable(t *testing.T) {
	forEachBackend(t, testSizeLimit, func(t *testing.T, s *Store, _ func(string)) {
		original := bytes.Repeat([]byte("a"), 100)
		size, err := s.Write("abcdefghijkl", bytes.NewReader(original), 0)
		require.Nil(t, err)
		require.Equal(t, int64(100), size)

		// Completed plans are removed from the live set, but their audit trail
		// lives in the backend plan documents while a transfer is in progress.
		replacement := bytes.Repeat([]byte("b"), 250)
		_, err = s.Write("abcdefghijkl", bytes.NewReader(replacement), 0)
		require.Nil(t, err)
		require.Equal(t, int64(250), s.Size())

		// The replacement is readable and returns the new bytes.
		reader, readSize, err := s.Read("abcdefghijkl")
		require.Nil(t, err)
		require.Equal(t, int64(250), readSize)
		data, err := io.ReadAll(reader)
		reader.Close()
		require.Nil(t, err)
		require.Equal(t, replacement, data)

		// A failed transfer remains reviewable as a failed plan.
		_, err = s.Write("abcdefghijkl", bytes.NewReader(make([]byte, 400)), 0, util.NewFixedLimiter(100))
		require.ErrorIs(t, err, util.ErrLimitReached)
		var failed *Plan
		for _, p := range s.Plans() {
			if p.FileID == "abcdefghijkl" && p.State == planStateFailed {
				failed = p
			}
		}
		require.NotNil(t, failed)
		require.NotEmpty(t, failed.StagingKey)
		require.NotEmpty(t, failed.Error)

		// The failed upload did not change quota or corrupt the new version.
		require.Equal(t, int64(250), s.Size())
		reader, _, err = s.Read("abcdefghijkl")
		require.Nil(t, err)
		data, err = io.ReadAll(reader)
		reader.Close()
		require.Nil(t, err)
		require.Equal(t, replacement, data)
	})
}

// TestStore_RecoverInterruptedUpload restarts a store with a staging object left
// behind by a crashed "uploading" transfer: the old committed artifact must stay
// readable, the staging bytes are reaped and the plan is marked failed.
func TestStore_RecoverInterruptedUpload(t *testing.T) {
	t.Run("file", func(t *testing.T) {
		dir := t.TempDir()
		store, err := NewFileStore(dir, testSizeLimit, time.Hour, nil)
		require.Nil(t, err)

		original := bytes.Repeat([]byte("o"), 120)
		_, err = store.Write("abcdefghijkl", bytes.NewReader(original), 0)
		require.Nil(t, err)
		store.Close()

		// Simulate a crash mid-upload: an uploading plan plus an orphan staging
		// object, with the committed root file untouched.
		plan := &Plan{
			ID:         "stuckupload00000001",
			FileID:     "abcdefghijkl",
			State:      planStateUploading,
			StagingKey: filepath.Join(fileStagingDir, "stuckupload00000001"),
			Size:       33,
			CreatedAt:  time.Now().Add(-time.Minute),
			UpdatedAt:  time.Now().Add(-time.Minute),
		}
		require.Nil(t, os.WriteFile(filepath.Join(dir, plan.StagingKey), []byte("partial"), 0600))
		planData, err := json.Marshal(plan)
		require.Nil(t, err)
		require.Nil(t, os.WriteFile(filepath.Join(dir, filePlansDir, plan.ID+".json"), planData, 0600))

		reopened, err := NewFileStore(dir, testSizeLimit, time.Hour, nil)
		require.Nil(t, err)
		defer reopened.Close()

		// Original artifact survives and quota excludes the partial upload.
		require.Equal(t, int64(120), reopened.Size())
		reader, size, err := reopened.Read("abcdefghijkl")
		require.Nil(t, err)
		require.Equal(t, int64(120), size)
		data, err := io.ReadAll(reader)
		reader.Close()
		require.Nil(t, err)
		require.Equal(t, original, data)

		require.NoFileExists(t, filepath.Join(dir, plan.StagingKey))
		failed := reopened.Plan(plan.ID)
		require.NotNil(t, failed)
		require.Equal(t, planStateFailed, failed.State)
	})
}

// TestStore_RestartQuotaMatchesDisk verifies that after a restart the reported
// total size equals the physical bytes of the referenced resources, including
// deduplicated content.
func TestStore_RestartQuotaMatchesDisk(t *testing.T) {
	t.Run("file", func(t *testing.T) {
		dir := t.TempDir()
		shared := bytes.Repeat([]byte("z"), 300)
		other := bytes.Repeat([]byte("y"), 150)

		store, err := NewFileStore(dir, testSizeLimit, time.Hour, nil)
		require.Nil(t, err)
		_, err = store.Write("abcdefghijk0", bytes.NewReader(shared), 0)
		require.Nil(t, err)
		_, err = store.Write("abcdefghijk1", bytes.NewReader(shared), 0) // dedup
		require.Nil(t, err)
		_, err = store.Write("abcdefghijk2", bytes.NewReader(other), 0)
		require.Nil(t, err)
		require.Equal(t, int64(450), store.Size())
		store.Close()

		reopened, err := NewFileStore(dir, testSizeLimit, time.Hour, nil)
		require.Nil(t, err)
		defer reopened.Close()
		require.Equal(t, int64(450), reopened.Size())

		// All logical attachments are still readable after the restart.
		for _, id := range []string{"abcdefghijk0", "abcdefghijk1", "abcdefghijk2"} {
			reader, _, err := reopened.Read(id)
			require.Nil(t, err)
			reader.Close()
		}
	})
}

// TestStore_RemoveOldVersionKeepsSharedNewVersion verifies reference-count
// semantics: removing a file ID only deletes physical bytes when no other file
// ID references the same resource.
func TestStore_RemoveOldVersionKeepsSharedNewVersion(t *testing.T) {
	forEachBackend(t, testSizeLimit, func(t *testing.T, s *Store, _ func(string)) {
		content := bytes.Repeat([]byte("q"), 200)
		_, err := s.Write("abcdefghijk0", bytes.NewReader(content), 0)
		require.Nil(t, err)
		_, err = s.Write("abcdefghijk1", bytes.NewReader(content), 0)
		require.Nil(t, err)
		require.Equal(t, int64(200), s.Size())

		// Removing one reference must not delete the bytes still in use.
		require.Nil(t, s.Remove("abcdefghijk0"))
		require.Equal(t, int64(200), s.Size())
		reader, _, err := s.Read("abcdefghijk1")
		require.Nil(t, err)
		reader.Close()

		// Removing the last reference frees the resource.
		require.Nil(t, s.Remove("abcdefghijk1"))
		require.Equal(t, int64(0), s.Size())
		_, _, err = s.Read("abcdefghijk1")
		require.Error(t, err)
	})
}

// TestStore_ExpiredFileExcludedFromQuota ensures an attachment that is no longer
// in the database active set is excluded from Size() even before its bytes are
// physically reaped, and gets reaped once old enough.
func TestStore_ExpiredFileExcludedFromQuota(t *testing.T) {
	forEachBackend(t, testSizeLimit, func(t *testing.T, s *Store, makeOld func(string)) {
		_, err := s.Write("abcdefghijk0", bytes.NewReader(make([]byte, 100)), 0)
		require.Nil(t, err)
		require.Equal(t, int64(100), s.Size())

		s.attachmentsWithSizes = func() (map[string]int64, error) {
			return map[string]int64{}, nil
		}
		makeOld("abcdefghijk0")
		require.Nil(t, s.sync())
		require.Equal(t, int64(0), s.Size())
		_, _, err = s.Read("abcdefghijk0")
		require.Error(t, err)
	})
}
