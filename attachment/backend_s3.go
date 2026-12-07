package attachment

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"heckel.io/ntfy/v2/s3"
)

const (
	// s3ResourcePrefix holds committed physical resources. Legacy deployments
	// stored objects directly under the message ID; those keys are still read
	// during reconciliation.
	s3ResourcePrefix = "resources/"
	s3StagingPrefix  = "staging/"
	s3PlansPrefix    = "plans/"
	s3IndexKey       = "index.json"
)

type s3Backend struct {
	client *s3.Client
}

var _ backend = (*s3Backend)(nil)

func newS3Backend(client *s3.Client) *s3Backend {
	return &s3Backend{client: client}
}

func validBackendKey(key string) bool {
	if key == "" || strings.HasPrefix(key, "/") || strings.Contains(key, "//") {
		return false
	}
	for _, part := range strings.Split(key, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

func (b *s3Backend) Put(key string, reader io.Reader, untrustedLength int64) error {
	if !validBackendKey(key) {
		return errInvalidBackendKey
	}
	return b.client.PutObject(context.Background(), key, reader, untrustedLength)
}

func (b *s3Backend) Get(key string) (io.ReadCloser, int64, error) {
	if !validBackendKey(key) {
		return nil, 0, errInvalidBackendKey
	}
	return b.client.GetObject(context.Background(), key)
}

// Copy on S3 is implemented as download-then-upload through the store's own
// client. The staging object only exists once and is deleted immediately after
// promotion, so this never doubles the steady-state footprint.
func (b *s3Backend) Copy(srcKey, dstKey string) error {
	if !validBackendKey(srcKey) || !validBackendKey(dstKey) {
		return errInvalidBackendKey
	}
	reader, size, err := b.client.GetObject(context.Background(), srcKey)
	if err != nil {
		return err
	}
	defer reader.Close()
	return b.client.PutObject(context.Background(), dstKey, reader, size)
}

// Link on object storage cannot share bytes between keys the way a hard link
// does. The store only calls Link for dedup on the file backend; on S3 the
// canonical resource object is always the single copy, so this returns an
// explicit error instead of silently doubling the footprint.
func (b *s3Backend) Link(srcKey, dstKey string) error {
	return fmt.Errorf("%w: object storage does not support links", errInvalidBackendKey)
}

func (b *s3Backend) Exists(key string) (bool, error) {
	if !validBackendKey(key) {
		return false, errInvalidBackendKey
	}
	reader, _, err := b.client.GetObject(context.Background(), key)
	if err == nil {
		reader.Close()
		return true, nil
	}
	if s3.IsNotFound(err) {
		return false, nil
	}
	return false, err
}

func (b *s3Backend) List() ([]object, error) {
	objs, err := b.client.ListObjectsV2(context.Background())
	if err != nil {
		return nil, err
	}
	result := make([]object, 0, len(objs))
	for _, obj := range objs {
		result = append(result, object{
			ID:           obj.Key,
			Size:         obj.Size,
			LastModified: obj.LastModified,
		})
	}
	return result, nil
}

func (b *s3Backend) Delete(keys ...string) error {
	for _, key := range keys {
		if !validBackendKey(key) {
			return errInvalidBackendKey
		}
	}
	return b.client.DeleteObjects(context.Background(), keys)
}

func (b *s3Backend) DeleteIncomplete(cutoff time.Time) error {
	return b.client.AbortIncompleteUploads(context.Background(), cutoff)
}
