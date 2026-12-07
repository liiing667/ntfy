package attachment

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const (
	// fileStagingDir holds partially uploaded objects. Anything in here can be
	// deleted on startup because a completed transfer always promotes the object
	// into the resource area first.
	fileStagingDir = ".ntfy-staging"
	// filePlansDir holds the persisted transfer plan JSON documents.
	filePlansDir = ".ntfy-plans"
	// fileResourceDir holds one canonical object per physical resource. The
	// per-file-ID objects at the cache root are hard links into this directory,
	// so identical content shares the same bytes on disk.
	fileResourceDir = ".ntfy-resources"
	// fileIndexName is the persisted file-ID -> resource-key index.
	fileIndexName = ".ntfy-index.json"
)

type fileBackend struct {
	dir string
}

var _ backend = (*fileBackend)(nil)

func newFileBackend(dir string) (*fileBackend, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	for _, sub := range []string{fileStagingDir, filePlansDir, fileResourceDir} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0700); err != nil {
			return nil, err
		}
	}
	return &fileBackend{dir: dir}, nil
}

// path resolves a backend key to a file path. Keys are either bare message IDs
// (committed resources, kept at the directory root for backwards compatibility),
// or namespaced keys produced by the store (staging objects, plans and the
// index). Every key is validated so that ".." cannot escape the cache directory.
func (b *fileBackend) path(key string) (string, error) {
	if key == "" || key == "." || key == ".." || filepath.IsAbs(key) {
		return "", errInvalidBackendKey
	}
	clean := filepath.Clean(key)
	for _, part := range filepath.SplitList(clean) {
		if part == ".." {
			return "", errInvalidBackendKey
		}
	}
	return filepath.Join(b.dir, clean), nil
}

func (b *fileBackend) Put(key string, reader io.Reader, untrustedLength int64) error {
	file, err := b.path(key)
	if err != nil {
		return err
	}
	if untrustedLength > 0 {
		reader = io.LimitReader(reader, untrustedLength)
	}
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		return err
	}
	// Write to a sibling temp file and rename into place, so a crashed or failed
	// write never leaves a truncated object at the destination key.
	tmp, err := os.CreateTemp(filepath.Dir(file), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) //nolint:errcheck
	n, err := io.Copy(tmp, reader)
	if err != nil {
		tmp.Close() //nolint:errcheck
		return err
	} else if untrustedLength > 0 && n != untrustedLength {
		tmp.Close() //nolint:errcheck
		return fmt.Errorf("content length mismatch: claimed %d, got %d", untrustedLength, n)
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, file)
}

func (b *fileBackend) Copy(srcKey, dstKey string) error {
	src, err := b.path(srcKey)
	if err != nil {
		return err
	}
	dst, err := b.path(dstKey)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) //nolint:errcheck
	if _, err := io.Copy(tmp, in); err != nil {
		tmp.Close() //nolint:errcheck
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, dst)
}

func (b *fileBackend) Exists(key string) (bool, error) {
	file, err := b.path(key)
	if err != nil {
		return false, err
	}
	_, err = os.Stat(file)
	if err == nil {
		return true, nil
	} else if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

// Link hard-links the source object to the destination so both entries share
// the same inode and therefore the same disk bytes. If the filesystem does not
// support hard links (e.g. a cross-device mount), it falls back to a full copy:
// correctness is preserved even though the two objects then occupy separate
// blocks, and sync recomputes quota from what is actually on disk.
func (b *fileBackend) Link(srcKey, dstKey string) error {
	src, err := b.path(srcKey)
	if err != nil {
		return err
	}
	dst, err := b.path(dstKey)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return err
	}
	if err := os.Link(src, dst); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrPermission) && !errors.Is(err, syscall.EXDEV) && !errors.Is(err, syscall.EMLINK) {
		return err
	}
	return b.Copy(srcKey, dstKey)
}

func (b *fileBackend) List() ([]object, error) {
	objects := make([]object, 0)
	err := filepath.WalkDir(b.dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(b.dir, path)
		if err != nil {
			return err
		}
		objects = append(objects, object{
			ID:           filepath.ToSlash(rel),
			Size:         info.Size(),
			LastModified: info.ModTime(),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return objects, nil
}

func (b *fileBackend) Get(key string) (io.ReadCloser, int64, error) {
	file, err := b.path(key)
	if err != nil {
		return nil, 0, err
	}
	stat, err := os.Stat(file)
	if err != nil {
		return nil, 0, err
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, 0, err
	}
	return f, stat.Size(), nil
}

func (b *fileBackend) Delete(keys ...string) error {
	for _, key := range keys {
		file, err := b.path(key)
		if err != nil {
			return err
		}
		if err := os.Remove(file); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func (b *fileBackend) DeleteIncomplete(_ time.Time) error {
	// Staging objects are tracked explicitly by transfer plans and reaped through
	// plan recovery, so there is nothing backend-specific to clean up here.
	return nil
}
