package repo

import (
	"encoding/hex"
	"errors"
	"hash"
	"io"

	"github.com/minio/sha256-simd"
)

// errFileContentDoesntMatchHash is the error raised when the file content hash
// doesn't match the hash provided in the URL
var errFileContentDoesntMatchHash = errors.New("file content does not match hash")

// verifyingReader passes data through while computing its SHA-256 hash. It
// withholds the final byte until the source has reached EOF and the hash
// matches; on a mismatch it fails with errFileContentDoesntMatchHash instead.
// A consumer therefore never sees the complete content of a file whose hash
// does not match, so an upload of the content to a storage gets aborted
// (docs/adr/0001-s3-uploads-stream-through-verifying-reader.md).
type verifyingReader struct {
	src  io.Reader
	hash hash.Hash
	want string // hex-encoded SHA-256

	buf        []byte // read-ahead buffer, holds the withheld data
	start, end int    // unread data in buf
	srcEOF     bool   // src has returned io.EOF and the hash matched
	err        error  // sticky error
}

func newVerifyingReader(src io.Reader, wantHash string) *verifyingReader {
	return &verifyingReader{
		src:  src,
		hash: sha256.New(),
		want: wantHash,
		buf:  make([]byte, 32*1024),
	}
}

func (v *verifyingReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if v.err != nil {
			return 0, v.err
		}

		pending := v.buf[v.start:v.end]
		if v.srcEOF {
			if len(pending) == 0 {
				return 0, io.EOF
			}
			n := copy(p, pending)
			v.start += n
			return n, nil
		}

		// keep at least one byte until the hash has been verified
		if len(pending) > 1 {
			n := copy(p, pending[:len(pending)-1])
			v.start += n
			return n, nil
		}

		// move the remaining byte (if any) to the front and refill
		v.end = copy(v.buf, pending)
		v.start = 0
		n, err := v.src.Read(v.buf[v.end:])
		_, _ = v.hash.Write(v.buf[v.end : v.end+n])
		v.end += n

		switch {
		case err == io.EOF:
			if hex.EncodeToString(v.hash.Sum(nil)) != v.want {
				v.err = errFileContentDoesntMatchHash
			} else {
				v.srcEOF = true
			}
		case err != nil:
			v.err = err
		}
	}
}
