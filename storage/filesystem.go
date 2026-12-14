package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// DefaultDirMode is the file mode used for directory creation unless group
// access is enabled.
const DefaultDirMode os.FileMode = 0700

// DefaultFileMode is the file mode used for file creation unless group access
// is enabled.
const DefaultFileMode os.FileMode = 0600

// GroupAccessibleDirMode is the file mode used for directory creation when
// group access is enabled.
const GroupAccessibleDirMode os.FileMode = 0770

// GroupAccessibleFileMode is the file mode used for file creation when group
// access is enabled.
const GroupAccessibleFileMode os.FileMode = 0660

// Filesystem is a Storage rooted at a local directory.
type Filesystem struct {
	root     string
	dirMode  os.FileMode
	fileMode os.FileMode

	fsyncWarning sync.Once
}

var _ Storage = (*Filesystem)(nil)

// NewFilesystem returns a Storage rooted at the directory root. If
// groupAccessible is set, created files and directories are accessible by
// the directory's group.
func NewFilesystem(root string, groupAccessible bool) *Filesystem {
	s := &Filesystem{
		root:     root,
		dirMode:  DefaultDirMode,
		fileMode: DefaultFileMode,
	}
	if groupAccessible {
		s.dirMode = GroupAccessibleDirMode
		s.fileMode = GroupAccessibleFileMode
	}
	return s
}

// String describes the storage for log messages.
func (s *Filesystem) String() string {
	return "directory " + s.root
}

// path returns the filesystem path for name. The result is always root or
// below root, even if name contains "..".
func (s *Filesystem) path(name string) string {
	rel := strings.TrimPrefix(path.Clean("/"+name), "/")
	return filepath.Join(s.root, filepath.FromSlash(rel))
}

// Stat returns the size of the file name.
func (s *Filesystem) Stat(_ context.Context, name string) (int64, error) {
	fi, err := os.Stat(s.path(name))
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

// Open opens the file name for reading.
func (s *Filesystem) Open(_ context.Context, name string) (io.ReadSeekCloser, error) {
	return os.Open(s.path(name))
}

// Save stores the content read from rd as file name, see Storage.
func (s *Filesystem) Save(_ context.Context, name string, rd io.Reader, _ int64, exclusive bool) error {
	p := s.path(name)
	if exclusive {
		return s.saveExclusive(p, rd)
	}

	dir := filepath.Dir(p)
	tmpFn := p + ".rest-server-temp"
	tf, err := tempFile(tmpFn, s.fileMode)
	if errors.Is(err, os.ErrNotExist) {
		// the error is caused by a missing directory, create it and retry
		mkdirErr := os.MkdirAll(dir, s.dirMode)
		if mkdirErr != nil {
			log.Print(mkdirErr)
		} else {
			tf, err = tempFile(tmpFn, s.fileMode)
		}
	}
	if err != nil {
		return err
	}

	abort := func(err error) error {
		_ = tf.Close()
		_ = os.Remove(tf.Name())
		return wrapNoSpace(err)
	}

	if _, err := io.Copy(tf, rd); err != nil {
		return abort(err)
	}

	syncNotSup, err := syncFile(tf)
	if err != nil {
		return abort(err)
	}

	if err := tf.Close(); err != nil {
		_ = os.Remove(tf.Name())
		return wrapNoSpace(err)
	}

	if err := os.Rename(tf.Name(), p); err != nil {
		_ = os.Remove(tf.Name())
		return err
	}

	if syncNotSup {
		s.fsyncWarning.Do(func() {
			log.Print("WARNING: fsync is not supported by the data storage. This can lead to data loss, if the system crashes or the storage is unexpectedly disconnected.")
		})
		return nil
	}

	// Don't remove the file if this fails, as this is prone to race
	// conditions with parallel upload retries.
	return syncDir(dir)
}

// saveExclusive creates the file p, failing if it exists.
func (s *Filesystem) saveExclusive(p string, rd io.Reader) error {
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_EXCL, s.fileMode)
	if err != nil {
		return err
	}

	if _, err := io.Copy(f, rd); err != nil {
		_ = f.Close()
		_ = os.Remove(p)
		return wrapNoSpace(err)
	}

	if err := f.Close(); err != nil {
		_ = os.Remove(p)
		return wrapNoSpace(err)
	}
	return nil
}

// wrapNoSpace marks err as ErrInsufficientStorage if the disk or the user's
// disk quota is full.
func wrapNoSpace(err error) error {
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return fmt.Errorf("%w: %w", ErrInsufficientStorage, err)
	}
	return err
}

// tempFile implements a custom version of os.CreateTemp which allows modifying the file permissions
func tempFile(fn string, perm os.FileMode) (f *os.File, err error) {
	for range 10 {
		name := fn + strconv.FormatInt(rand.Int64(), 10)
		f, err = os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
		if os.IsExist(err) {
			continue
		}
		break
	}
	return
}

func syncFile(f *os.File) (bool, error) {
	err := f.Sync()
	// Ignore error if filesystem does not support fsync.
	syncNotSup := err != nil && (errors.Is(err, syscall.ENOTSUP) || isMacENOTTY(err))
	if syncNotSup {
		err = nil
	}
	return syncNotSup, err
}

func syncDir(dirname string) error {
	if runtime.GOOS == "windows" {
		// syncing a directory is not possible on windows
		return nil
	}

	dir, err := os.Open(dirname)
	if err != nil {
		return err
	}
	err = dir.Sync()
	// Ignore error if filesystem does not support fsync.
	if errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EINVAL) {
		err = nil
	}
	if err != nil {
		_ = dir.Close()
		return err
	}
	return dir.Close()
}

// Remove deletes the file name; a missing file is not an error.
func (s *Filesystem) Remove(_ context.Context, name string) error {
	err := os.Remove(s.path(name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// List calls fn for every file below dir, see Storage.
func (s *Filesystem) List(_ context.Context, dir string, fn func(name string, size int64) error) error {
	return listDir(s.path(dir), "", fn)
}

// listDir calls fn for every file in the directory abs and its
// subdirectories, passing names prefixed with rel.
func listDir(abs, rel string, fn func(name string, size int64) error) error {
	entries, err := os.ReadDir(abs)
	if err != nil {
		return err
	}

	for _, e := range entries {
		name := path.Join(rel, e.Name())
		if e.IsDir() {
			if err := listDir(filepath.Join(abs, e.Name()), name, fn); err != nil {
				return err
			}
			continue
		}

		fi, err := e.Info()
		if errors.Is(err, os.ErrNotExist) {
			// removed or renamed (temporary file) since reading the directory
			continue
		}
		if err != nil {
			return err
		}
		if err := fn(name, fi.Size()); err != nil {
			return err
		}
	}
	return nil
}

// CreateDir creates the directory dir and its parents.
func (s *Filesystem) CreateDir(_ context.Context, dir string) error {
	return os.MkdirAll(s.path(dir), s.dirMode)
}

// Size returns the total size of everything below the root directory.
func (s *Filesystem) Size(_ context.Context) (int64, error) {
	root := s.root
	if root == "" {
		root = "."
	}
	var size int64
	err := filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		size += info.Size()
		return nil
	})
	return size, err
}
