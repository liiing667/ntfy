package cmd

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

// This file contains a socket-free mock of the ntfy /json stream used by the CLI reliability
// tests. It deliberately avoids httptest (the sandbox forbids listen()) while still exercising
// the real client, state store and consumer-command code paths.

type relMockTransport struct {
	mu       sync.Mutex
	queues   map[string][]relMockHandler
	requests []*http.Request
}

type relMockHandler func(r *http.Request) (http.Header, func(w http.ResponseWriter))

func newRelMockTransport() *relMockTransport {
	return &relMockTransport{queues: make(map[string][]relMockHandler)}
}

func (t *relMockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.mu.Lock()
	t.requests = append(t.requests, req)
	queue := t.queues[req.URL.Path]
	if len(queue) == 0 {
		t.mu.Unlock()
		return nil, fmt.Errorf("no mock handler queued for %s", req.URL.Path)
	}
	handler := queue[0]
	t.queues[req.URL.Path] = queue[1:]
	t.mu.Unlock()

	buf := newRelBuffer()
	headers, body := handler(req)
	if headers == nil {
		headers = make(http.Header)
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     headers,
		Body:       io.NopCloser(buf),
		Request:    req,
	}
	rw := &relResponseWriter{header: resp.Header, buf: buf}
	go func() {
		if body != nil {
			body(rw)
		}
		buf.Close()
	}()
	return resp, nil
}

func (t *relMockTransport) enqueue(rawURL string, handler relMockHandler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	path := rawURL
	if i := strings.Index(path, "://"); i >= 0 {
		path = path[i+3:]
		if slash := strings.IndexByte(path, '/'); slash >= 0 {
			path = path[slash:]
		}
	}
	if i := strings.IndexByte(path, '?'); i >= 0 {
		path = path[:i]
	}
	t.queues[path] = append(t.queues[path], handler)
}

// sinceFor returns every since= query value used on connections to the given stream path.
func (t *relMockTransport) sinceFor(path string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, 0)
	for _, req := range t.requests {
		if req.URL.Path == path {
			out = append(out, req.URL.Query().Get("since"))
		}
	}
	return out
}

func (t *relMockTransport) countFor(path string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for _, req := range t.requests {
		if path == "" || req.URL.Path == path {
			n++
		}
	}
	return n
}

type relResponseWriter struct {
	header http.Header
	buf    *relBuffer
}

func (w *relResponseWriter) Header() http.Header         { return w.header }
func (w *relResponseWriter) Write(b []byte) (int, error) { return w.buf.Write(b) }
func (w *relResponseWriter) WriteHeader(int)             {}

// relBuffer is an unbounded, thread-safe in-memory ReadCloser (unlike io.Pipe, handler writes
// never block on a not-yet-started scanner).
type relBuffer struct {
	mu     sync.Mutex
	cond   *sync.Cond
	data   []byte
	closed bool
}

func newRelBuffer() *relBuffer {
	b := &relBuffer{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (b *relBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	b.data = append(b.data, p...)
	b.cond.Broadcast()
	b.mu.Unlock()
	return len(p), nil
}

func (b *relBuffer) Read(p []byte) (int, error) {
	b.mu.Lock()
	for len(b.data) == 0 && !b.closed {
		b.cond.Wait()
	}
	if len(b.data) == 0 && b.closed {
		b.mu.Unlock()
		return 0, io.EOF
	}
	n := copy(p, b.data)
	b.data = b.data[n:]
	b.mu.Unlock()
	return n, nil
}

func (b *relBuffer) Close() error {
	b.mu.Lock()
	b.closed = true
	b.cond.Broadcast()
	b.mu.Unlock()
	return nil
}

func relStream(headers http.Header, body func(w http.ResponseWriter, r *http.Request)) relMockHandler {
	return func(r *http.Request) (http.Header, func(http.ResponseWriter)) {
		return headers, func(w http.ResponseWriter) { body(w, r) }
	}
}

func relWriteMessage(w http.ResponseWriter, id string, msgTime int64, topic, message string, priority int) {
	fmt.Fprintf(w, `{"id":%q,"event":"message","time":%d,"topic":%q,"message":%q,"priority":%d}`+"\n",
		id, msgTime, topic, message, priority)
}
