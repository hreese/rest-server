// Package storage persists the repository files served by rest-server.
//
// A Storage addresses files by slash-separated names relative to its root,
// for example "config", "alice/data/ab/ab12…" or "alice/laptop/keys/…".
package storage

import (
	"context"
	"errors"
	"io"
)

// ErrInsufficientStorage is returned (wrapped) by Save when the storage has
// no space left for the file.
var ErrInsufficientStorage = errors.New("insufficient storage")

// Storage is where rest-server persists the repository files of all
// repositories it serves.
//
// Missing files are reported as errors matching fs.ErrNotExist, files that
// must not be overwritten as errors matching fs.ErrExist.
type Storage interface {
	// Stat returns the size of the file name.
	Stat(ctx context.Context, name string) (int64, error)

	// Open opens the file name for reading.
	Open(ctx context.Context, name string) (io.ReadSeekCloser, error)

	// Save stores the content read from rd as file name. size is the
	// content length, or -1 if unknown. The file becomes visible only if rd
	// reaches io.EOF; any error returned by rd is returned unchanged (possibly
	// wrapped) and leaves no trace of the file. If exclusive is set and name
	// already exists, Save fails with fs.ErrExist; otherwise an existing file
	// is replaced.
	Save(ctx context.Context, name string, rd io.Reader, size int64, exclusive bool) error

	// Remove deletes the file name. Removing a file that does not exist is
	// not an error.
	Remove(ctx context.Context, name string) error

	// List calls fn for every file below dir, in arbitrary order. The name
	// passed to fn is relative to dir. Listing a directory that does not
	// exist fails with fs.ErrNotExist if the storage can tell, otherwise it
	// lists nothing.
	List(ctx context.Context, dir string, fn func(name string, size int64) error) error

	// CreateDir creates the directory dir and its parents if the storage
	// has directories, and does nothing otherwise.
	CreateDir(ctx context.Context, dir string) error

	// Size returns the total size of all files in the storage.
	Size(ctx context.Context) (int64, error)

	// String describes the storage for log messages.
	String() string
}
