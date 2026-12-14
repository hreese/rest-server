package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// DefaultS3Endpoint is the endpoint used when S3Config.Endpoint is empty.
const DefaultS3Endpoint = "https://s3.amazonaws.com"

// defaultS3Region is the region new buckets are created in when
// S3Config.Region is empty.
const defaultS3Region = "us-east-1"

// Part sizes for uploads. Like restic's own S3 backend, uploads of known size
// use a part size larger than any restic pack file, so that they are streamed
// in a single PUT request without buffering. Uploads of unknown size must be
// buffered part by part, so they use the smallest part size.
const (
	s3PartSizeKnownLength   = 200 * 1024 * 1024
	s3PartSizeUnknownLength = 16 * 1024 * 1024
)

// S3Config configures an S3 storage.
type S3Config struct {
	// Endpoint is the URL of the S3 service, e.g. "https://s3.amazonaws.com"
	// or "http://localhost:9000". The scheme selects whether TLS is used.
	// Defaults to DefaultS3Endpoint.
	Endpoint string

	// Bucket holds all files. It is created if it does not exist.
	Bucket string

	// Prefix is prepended to the names of all files.
	Prefix string

	// Region of the bucket. If empty, it is detected for existing buckets,
	// and new buckets are created in us-east-1.
	Region string

	// BucketLookup is one of "auto" (default), "dns" (virtual-hosted-style
	// requests) or "path" (path-style requests).
	BucketLookup string
}

// S3 is a Storage rooted at a bucket and optional key prefix of an
// S3-compatible object store.
type S3 struct {
	client   *minio.Client
	bucket   string
	prefix   string
	endpoint string
}

var _ Storage = (*S3)(nil)

// NewS3 connects to the S3 service described by cfg and creates the bucket if
// it does not exist. Credentials are taken from the environment
// (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, or the
// MINIO_* equivalents), the AWS credentials file (~/.aws/credentials,
// AWS_PROFILE) or an IAM role, in this order. Without credentials, requests
// are sent anonymously.
func NewS3(ctx context.Context, cfg S3Config) (*S3, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("s3: bucket is required")
	}

	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = DefaultS3Endpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("s3: invalid endpoint: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || strings.Trim(u.Path, "/") != "" {
		return nil, fmt.Errorf("s3: invalid endpoint %q, expected http(s)://host[:port]", endpoint)
	}

	var lookup minio.BucketLookupType
	switch cfg.BucketLookup {
	case "", "auto":
		lookup = minio.BucketLookupAuto
	case "dns":
		lookup = minio.BucketLookupDNS
	case "path":
		lookup = minio.BucketLookupPath
	default:
		return nil, fmt.Errorf("s3: invalid bucket lookup %q, expected auto, dns or path", cfg.BucketLookup)
	}

	creds := credentials.NewChainCredentials([]credentials.Provider{
		&credentials.EnvAWS{},
		&credentials.EnvMinio{},
		&credentials.FileAWSCredentials{},
		&credentials.IAM{Client: &http.Client{Transport: http.DefaultTransport}},
	})

	client, err := minio.New(u.Host, &minio.Options{
		Creds:        creds,
		Secure:       u.Scheme == "https",
		Region:       cfg.Region,
		BucketLookup: lookup,
	})
	if err != nil {
		return nil, fmt.Errorf("s3: %w", err)
	}

	s := &S3{
		client:   client,
		bucket:   cfg.Bucket,
		prefix:   strings.Trim(cfg.Prefix, "/"),
		endpoint: endpoint,
	}
	if err := s.ensureBucket(ctx, cfg.Region); err != nil {
		return nil, err
	}
	return s, nil
}

// ensureBucket creates the bucket in region if it does not exist.
func (s *S3) ensureBucket(ctx context.Context, region string) error {
	exists, err := s.client.BucketExists(ctx, s.bucket)
	if err != nil {
		return fmt.Errorf("s3: checking bucket %q: %w", s.bucket, err)
	}
	if exists {
		return nil
	}

	if region == "" {
		region = defaultS3Region
	}
	err = s.client.MakeBucket(ctx, s.bucket, minio.MakeBucketOptions{Region: region})
	if err != nil {
		if minio.ToErrorResponse(err).Code == "BucketAlreadyOwnedByYou" {
			// created concurrently by someone else with our credentials
			return nil
		}
		return fmt.Errorf("s3: creating bucket %q: %w", s.bucket, err)
	}
	log.Printf("Created bucket %s in region %s", s.bucket, region)
	return nil
}

// String describes the storage for log messages.
func (s *S3) String() string {
	return fmt.Sprintf("s3 bucket %s prefix %q at %s", s.bucket, s.prefix, s.endpoint)
}

// key returns the object key for name.
func (s *S3) key(name string) string {
	rel := strings.TrimPrefix(path.Clean("/"+name), "/")
	if s.prefix == "" {
		return rel
	}
	if rel == "" {
		return s.prefix
	}
	return s.prefix + "/" + rel
}

// dirKey returns the key prefix of all objects below dir.
func (s *S3) dirKey(dir string) string {
	k := s.key(dir)
	if k == "" {
		return ""
	}
	return k + "/"
}

// mapError converts S3 errors to the errors documented for Storage.
func mapError(err error) error {
	resp := minio.ToErrorResponse(err)
	switch {
	case resp.Code == "NoSuchKey":
		return fmt.Errorf("%w: %w", fs.ErrNotExist, err)
	case resp.StatusCode == http.StatusInsufficientStorage:
		return fmt.Errorf("%w: %w", ErrInsufficientStorage, err)
	}
	return err
}

// Stat returns the size of the file name.
func (s *S3) Stat(ctx context.Context, name string) (int64, error) {
	info, err := s.client.StatObject(ctx, s.bucket, s.key(name), minio.StatObjectOptions{})
	if err != nil {
		return 0, mapError(err)
	}
	return info.Size, nil
}

// Open opens the file name for reading. Reads after a seek are served by
// ranged GET requests.
func (s *S3) Open(ctx context.Context, name string) (io.ReadSeekCloser, error) {
	obj, err := s.client.GetObject(ctx, s.bucket, s.key(name), minio.GetObjectOptions{})
	if err != nil {
		return nil, mapError(err)
	}
	// GetObject is lazy, Stat reports a missing object.
	if _, err := obj.Stat(); err != nil {
		_ = obj.Close()
		return nil, mapError(err)
	}
	return obj, nil
}

// Save stores the content read from rd as file name, see Storage. An
// exclusive save checks for an existing object first; this is not atomic
// (docs/adr/0002-s3-overwrite-refusal-is-head-then-put.md).
func (s *S3) Save(ctx context.Context, name string, rd io.Reader, size int64, exclusive bool) error {
	k := s.key(name)
	if exclusive {
		_, err := s.client.StatObject(ctx, s.bucket, k, minio.StatObjectOptions{})
		if err == nil {
			return fmt.Errorf("%s: %w", name, fs.ErrExist)
		}
		if err = mapError(err); !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}

	partSize := uint64(s3PartSizeKnownLength)
	if size < 0 {
		partSize = s3PartSizeUnknownLength
	}

	// A failing rd aborts the upload, so the object never becomes visible.
	// Return the reader's error rather than the client's rendition of it.
	rec := &abortingReader{rd: rd}
	_, err := s.client.PutObject(ctx, s.bucket, k, rec, size, minio.PutObjectOptions{
		PartSize:    partSize,
		ContentType: "application/octet-stream",
	})
	if err != nil {
		if rec.err != nil {
			return rec.err
		}
		return mapError(err)
	}
	return nil
}

// errUploadAborted is passed to the S3 client instead of the errors of the
// reader of an upload.
var errUploadAborted = errors.New("upload aborted")

// abortingReader remembers the first error other than io.EOF returned by rd
// and replaces it with errUploadAborted. The S3 client treats
// io.ErrUnexpectedEOF (e.g. from a client disconnecting) as the regular end
// of an upload of unknown size and would store the truncated content.
type abortingReader struct {
	rd  io.Reader
	err error
}

func (r *abortingReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, errUploadAborted
	}
	n, err := r.rd.Read(p)
	if err != nil && err != io.EOF {
		r.err = err
		return 0, errUploadAborted
	}
	return n, err
}

// Remove deletes the file name; a missing file is not an error.
func (s *S3) Remove(ctx context.Context, name string) error {
	err := s.client.RemoveObject(ctx, s.bucket, s.key(name), minio.RemoveObjectOptions{})
	if err = mapError(err); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// List calls fn for every object below dir, see Storage. S3 has no
// directories, so listing a missing directory lists nothing.
func (s *S3) List(ctx context.Context, dir string, fn func(name string, size int64) error) error {
	// cancelling the context stops the listing goroutine if fn fails
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	prefix := s.dirKey(dir)
	for obj := range s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if obj.Err != nil {
			return mapError(obj.Err)
		}
		if err := fn(strings.TrimPrefix(obj.Key, prefix), obj.Size); err != nil {
			return err
		}
	}
	return nil
}

// CreateDir does nothing, S3 has no directories.
func (s *S3) CreateDir(context.Context, string) error {
	return nil
}

// Size returns the total size of all objects below the prefix.
func (s *S3) Size(ctx context.Context) (int64, error) {
	var size int64
	err := s.List(ctx, "", func(_ string, n int64) error {
		size += n
		return nil
	})
	return size, err
}
