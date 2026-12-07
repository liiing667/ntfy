package attachment

import (
	"time"
)

// Transfer plan states. A plan walks uploading -> committing -> completed on the
// happy path, or enters failed as soon as any step errors. States are persisted so
// that a restart can finish or roll back every interrupted transfer.
const (
	planStateUploading  = "uploading"
	planStateCommitting = "committing"
	planStateCompleted  = "completed"
	planStateFailed     = "failed"
)

// Plan describes a single, reviewable and recoverable attachment transfer
// (upload or same-ID replacement). It is persisted in the backend while the
// transfer is in flight, so an interrupted process can resume or roll it back
// after a restart without ever touching the previously committed artifact.
type Plan struct {
	// ID is the unique identifier of the transfer plan itself (not the file ID).
	ID string `json:"id"`

	// FileID is the logical attachment identifier (the message ID in /file/<id>)
	// that this transfer writes or replaces.
	FileID string `json:"file_id"`

	// State is one of the planState* constants.
	State string `json:"state"`

	// StagingKey is the backend key the incoming bytes are streamed to before the
	// atomic switch to the final resource key.
	StagingKey string `json:"staging_key"`

	// ResourceKey is the content-derived final key. It is only known once the
	// upload has finished, so it is empty while State == uploading.
	ResourceKey string `json:"resource_key,omitempty"`

	// Size is the number of bytes received. It grows during the upload and is
	// final once the staging object is complete.
	Size int64 `json:"size"`

	// CreatedAt is when the transfer started.
	CreatedAt time.Time `json:"created_at"`

	// UpdatedAt is when the plan last changed state.
	UpdatedAt time.Time `json:"updated_at"`

	// Error holds the failure reason once State == failed.
	Error string `json:"error,omitempty"`
}

// InProgress reports whether the plan still owns backend resources (a staging
// object) that need recovery on startup.
func (p *Plan) InProgress() bool {
	return p.State == planStateUploading || p.State == planStateCommitting
}

// storeIndex is the persisted mapping of logical file IDs to physical resources.
type storeIndex struct {
	// Files maps file ID -> resource key for every committed attachment.
	Files map[string]string `json:"files"`

	// Resources maps resource key -> size in bytes. The same resource may be
	// referenced by multiple file IDs; its bytes are counted only once.
	Resources map[string]int64 `json:"resources"`
}

func newStoreIndex() *storeIndex {
	return &storeIndex{
		Files:     make(map[string]string),
		Resources: make(map[string]int64),
	}
}

// totalSize computes the bytes physically occupied by all referenced resources.
// Identical content shared by several file IDs is counted once, per real
// resource identity rather than per write.
func (i *storeIndex) totalSize() int64 {
	var total int64
	for _, size := range i.Resources {
		total += size
	}
	return total
}

// referenceCount returns how many file IDs currently point at the given key.
func (i *storeIndex) referenceCount(key string) int {
	n := 0
	for _, k := range i.Files {
		if k == key {
			n++
		}
	}
	return n
}
