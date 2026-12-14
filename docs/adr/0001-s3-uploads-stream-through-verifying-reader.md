# S3 uploads stream through a verifying reader

Every uploaded repository file must match the SHA-256 in its name before it becomes visible. For S3 storage, rest-server streams the request body straight into the S3 upload through a reader that hashes the data and withholds the final bytes until the source has reached EOF and the hash matches. On a mismatch the reader fails, the PUT (or multipart upload) is aborted, and nothing is stored. This needs neither local scratch space nor S3 extensions.

## Considered Options

- **Spool to a local temp file, verify, then PUT**: needs local disk sized for concurrent uploads and doubles I/O and latency.
- **S3 additional checksums (`x-amz-checksum-sha256`)**: Backblaze B2 rejects the header, and for multipart uploads SHA-256 is only a composite per-part checksum, not a checksum of the whole object.

## Consequences

The verifying reader must withhold the last bytes, not just return an error after them: an HTTP client that already sent `Content-Length` bytes may complete the request before it reads the error.
