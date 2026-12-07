package attachment

import (
	"crypto/sha256"
	"hash"
	"io"
)

// hashingReadCloser wraps a reader and computes the SHA-256 of everything that
// passes through it. It is used to derive the physical resource identity while
// an upload is streamed, so no second pass over the bytes is required.
type hashingReadCloser struct {
	reader io.Reader
	hash   hash.Hash
}

func newHashingReadCloser(r io.Reader) *hashingReadCloser {
	return &hashingReadCloser{
		reader: r,
		hash:   sha256.New(),
	}
}

func (h *hashingReadCloser) Read(p []byte) (int, error) {
	n, err := h.reader.Read(p)
	if n > 0 {
		_, _ = h.hash.Write(p[:n])
	}
	return n, err
}

func (h *hashingReadCloser) Sum(b []byte) []byte {
	return h.hash.Sum(b)
}
