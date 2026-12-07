package attachment

import (
	"io"
	"time"
)

// backendObject represents an object stored in a backend.
type object struct {
	ID           string
	Size         int64
	LastModified time.Time
}

// backend is a minimal I/O interface for storing and retrieving attachment files.
// It has no knowledge of size tracking, limiting, or ID validation. Keys are
// backend-internal identifiers: the Store decides which key is a committed
// resource, a staging object or a transfer plan document.
type backend interface {
	Put(key string, reader io.Reader, untrustedLength int64) error
	Get(key string) (io.ReadCloser, int64, error)
	// Copy duplicates a staging object into a resource key. If the destination
	// already exists it is overwritten atomically from the caller's perspective.
	Copy(srcKey, dstKey string) error
	// Link creates an additional directory entry for srcKey at dstKey without
	// duplicating the underlying bytes (hard link on disk, object copy on
	// object stores). It must fail rather than silently copy when the backend
	// cannot share storage between the two keys.
	Link(srcKey, dstKey string) error
	// Exists reports whether an object is present at the given key.
	Exists(key string) (bool, error)
	List() ([]object, error)
	Delete(ids ...string) error
	DeleteIncomplete(cutoff time.Time) error
}
