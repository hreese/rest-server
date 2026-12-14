package quota

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"
)

// ErrSizeExceeded is returned (wrapped) by readers from WrapReader when the
// upload would exceed the maximum size.
var ErrSizeExceeded = errors.New("maximum size exceeded")

// New creates a new quota Manager that limits the total size of all
// repositories to maxSize bytes, of which used bytes are currently used.
func New(maxSize, used int64) *Manager {
	m := &Manager{maxRepoSize: maxSize}
	m.repoSize.Store(used)
	return m
}

// Manager manages the quota for all repositories of a storage.
// It is safe for concurrent use.
type Manager struct {
	maxRepoSize int64
	repoSize    atomic.Int64
}

// maxSizeReader limits the number of bytes read to the space that is
// currently available, and counts the bytes it returns as used.
type maxSizeReader struct {
	io.Reader
	m *Manager
}

func (r maxSizeReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if int64(n) > r.m.SpaceRemaining() {
		return 0, fmt.Errorf("%w: repository has reached maximum size (%d bytes)", ErrSizeExceeded, r.m.maxRepoSize)
	}
	r.m.IncUsage(int64(n))
	return n, err
}

// WrapReader wraps rd in a reader that enforces the maximum size and counts
// the bytes it returns as used. If the request declares a Content-Length
// that does not fit, it returns an error and the HTTP status code to reply
// with.
func (m *Manager) WrapReader(req *http.Request, rd io.Reader) (io.Reader, int, error) {
	currentSize := m.repoSize.Load()

	// if content-length is set and is trustworthy, we can save some time
	// and issue a polite error if it declares a size that's too big; since
	// we expect the vast majority of clients will be honest, so this check
	// can only help save time
	if contentLenStr := req.Header.Get("Content-Length"); contentLenStr != "" {
		contentLen, err := strconv.ParseInt(contentLenStr, 10, 64)
		if err != nil {
			return nil, http.StatusBadRequest, err
		}
		if currentSize+contentLen > m.maxRepoSize {
			err := fmt.Errorf("incoming blob (%d bytes) would exceed maximum size of repository (%d bytes)",
				contentLen, m.maxRepoSize)
			return nil, http.StatusInsufficientStorage, err
		}
	}

	// since we can't always trust content-length, we will wrap the reader
	// in a custom reader that enforces the size limit while reading
	return maxSizeReader{Reader: rd, m: m}, 0, nil
}

// SpaceRemaining returns how much space is available according to the
// maximum size. If there is no limit, -1 is returned.
func (m *Manager) SpaceRemaining() int64 {
	if m.maxRepoSize == 0 {
		return -1
	}
	maxSize := m.maxRepoSize
	currentSize := m.repoSize.Load()
	return maxSize - currentSize
}

// SpaceUsed returns how much space is used.
func (m *Manager) SpaceUsed() int64 {
	return m.repoSize.Load()
}

// IncUsage increments the current size.
func (m *Manager) IncUsage(by int64) {
	m.repoSize.Add(by)
}
