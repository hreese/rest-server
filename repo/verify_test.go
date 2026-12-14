package repo

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/minio/sha256-simd"
)

func hashOf(data string) string {
	h := sha256.Sum256([]byte(data))
	return hex.EncodeToString(h[:])
}

func TestVerifyingReader(t *testing.T) {
	data := strings.Repeat("restic", 20000) // larger than the read-ahead buffer

	for _, content := range []string{"", "x", data} {
		readers := map[string]func(io.Reader) io.Reader{
			"plain":       func(rd io.Reader) io.Reader { return rd },
			"one byte":    iotest.OneByteReader,
			"data at EOF": iotest.DataErrReader,
		}
		for name, wrap := range readers {
			t.Run(name, func(t *testing.T) {
				// matching hash: all data is passed through
				got, err := io.ReadAll(newVerifyingReader(wrap(strings.NewReader(content)), hashOf(content)))
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if !bytes.Equal(got, []byte(content)) {
					t.Fatalf("got %d bytes, want %d bytes", len(got), len(content))
				}

				// wrong hash: fails before the last byte is passed through
				got, err = io.ReadAll(newVerifyingReader(wrap(strings.NewReader(content)), hashOf(content+"other")))
				if !errors.Is(err, errFileContentDoesntMatchHash) {
					t.Fatalf("want errFileContentDoesntMatchHash, got %v", err)
				}
				if len(content) > 0 && len(got) >= len(content) {
					t.Fatalf("got all %d bytes of content with wrong hash", len(got))
				}
			})
		}
	}
}

func TestVerifyingReaderSourceError(t *testing.T) {
	data := "some data"
	rd := io.MultiReader(strings.NewReader(data), iotest.ErrReader(io.ErrUnexpectedEOF))
	got, err := io.ReadAll(newVerifyingReader(rd, hashOf(data)))
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("want io.ErrUnexpectedEOF, got %v", err)
	}
	if len(got) >= len(data) {
		t.Fatalf("got all %d bytes despite source error", len(got))
	}
}
