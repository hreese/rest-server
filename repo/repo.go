package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/miolini/datacounter"
	"github.com/restic/rest-server/quota"
	"github.com/restic/rest-server/storage"
)

// Options are options for the Handler accepted by New
type Options struct {
	AppendOnly     bool // if set, delete actions are not allowed
	Debug          bool
	NoVerifyUpload bool

	// If set, we will panic when an internal server error happens. This
	// makes it easier to debug such errors.
	PanicOnError bool

	BlobMetricFunc BlobMetricFunc
	QuotaManager   *quota.Manager
}

// New creates a new Handler for a single Restic backup repo.
// st is the storage holding the repo, repoPath the slash-separated
// repository path within st ("" for the root repository).
// opt is a set of options.
func New(st storage.Storage, repoPath string, opt Options) *Handler {
	return &Handler{
		st:   st,
		path: repoPath,
		opt:  opt,
	}
}

// Handler handles all REST API requests for a single Restic backup repo
// Spec: https://restic.readthedocs.io/en/latest/100_references.html#rest-backend
type Handler struct {
	st   storage.Storage
	path string // repository path within st
	opt  Options
}

// httpDefaultError write a HTTP error with the default description
func httpDefaultError(w http.ResponseWriter, code int) {
	http.Error(w, http.StatusText(code), code)
}

// httpMethodNotAllowed writes a 405 Method Not Allowed HTTP error with
// the required Allow header listing the methods that are allowed.
func httpMethodNotAllowed(w http.ResponseWriter, allowed []string) {
	w.Header().Set("Allow", strings.Join(allowed, ", "))
	httpDefaultError(w, http.StatusMethodNotAllowed)
}

// BlobPathRE matches valid blob URI paths with optional object IDs
var BlobPathRE = regexp.MustCompile(`^/(data|index|keys|locks|snapshots)/([0-9a-f]{64})?$`)

// ObjectTypes are subdirs that are used for object storage
var ObjectTypes = []string{"data", "index", "keys", "locks", "snapshots"}

// FileTypes are files stored directly under the repo direct that are accessible
// through a request
var FileTypes = []string{"config"}

func isHashed(objectType string) bool {
	return objectType == "data"
}

// BlobOperation describe the current blob operation in the BlobMetricFunc callback.
type BlobOperation byte

// Define all valid operations.
const (
	BlobRead   = 'R' // A blob has been read
	BlobWrite  = 'W' // A blob has been written
	BlobDelete = 'D' // A blob has been deleted
)

// BlobMetricFunc is the callback signature for blob metrics. Such a callback
// can be passed in the Options to keep track of various metrics.
// objectType: one of ObjectTypes
// operation: one of the BlobOperations above
// nBytes: the number of bytes affected, or 0 if not relevant
// TODO: Perhaps add http.Request for the username so that this can be cached?
type BlobMetricFunc func(objectType string, operation BlobOperation, nBytes uint64)

// ServeHTTP performs strict matching on the repo part of the URL path and
// dispatches the request to the appropriate handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	urlPath := r.URL.Path
	if urlPath == "/" {
		// TODO: add HEAD and GET
		switch r.Method {
		case "POST":
			h.createRepo(w, r)
		default:
			httpMethodNotAllowed(w, []string{"POST"})
		}
		return
	} else if urlPath == "/config" {
		switch r.Method {
		case "HEAD":
			h.checkConfig(w, r)
		case "GET":
			h.getConfig(w, r)
		case "POST":
			h.saveConfig(w, r)
		case "DELETE":
			h.deleteConfig(w, r)
		default:
			httpMethodNotAllowed(w, []string{"HEAD", "GET", "POST", "DELETE"})
		}
		return
	} else if objectType, objectID := h.getObject(urlPath); objectType != "" {
		if objectID == "" {
			// TODO: add HEAD
			switch r.Method {
			case "GET":
				h.listBlobs(w, r)
			default:
				httpMethodNotAllowed(w, []string{"GET"})
			}

			return
		}

		switch r.Method {
		case "HEAD":
			h.checkBlob(w, r)
		case "GET":
			h.getBlob(w, r)
		case "POST":
			h.saveBlob(w, r)
		case "DELETE":
			h.deleteBlob(w, r)
		default:
			httpMethodNotAllowed(w, []string{"HEAD", "GET", "POST", "DELETE"})
		}

		return
	}
	httpDefaultError(w, http.StatusNotFound)
}

// getObject parses the URL path and returns the objectType and objectID,
// if any. The objectID is optional.
func (h *Handler) getObject(urlPath string) (objectType, objectID string) {
	m := BlobPathRE.FindStringSubmatch(urlPath)
	if len(m) == 0 {
		return "", "" // no match
	}
	if len(m) == 2 || m[2] == "" {
		return m[1], "" // no objectID
	}
	return m[1], m[2]
}

// configName returns the storage name of the repo's config file.
func (h *Handler) configName() string {
	return path.Join(h.path, "config")
}

// objectName returns the storage name for an object file in the repo.
// The passed in objectType and objectID must be valid due to earlier validation
func (h *Handler) objectName(objectType, objectID string) string {
	// If we hit an error, this is a programming error, because all of these
	// must have been validated before. We still check them here as a safeguard.
	if objectType == "" || objectID == "" {
		panic("invalid objectType or objectID")
	}
	if isHashed(objectType) {
		if len(objectID) < 2 {
			// Should never happen, because BlobPathRE checked this
			panic("objectName: objectID shorter than 2 chars")
		}
		// Added another dir in between with the first two characters of the hash
		return path.Join(h.path, objectType, objectID[:2], objectID)
	}

	return path.Join(h.path, objectType, objectID)
}

// sendMetric calls op.BlobMetricFunc if set. See its signature for details.
func (h *Handler) sendMetric(objectType string, operation BlobOperation, nBytes uint64) {
	if f := h.opt.BlobMetricFunc; f != nil {
		f(objectType, operation, nBytes)
	}
}

// needSize tells you if we need the file size for metrics of quota accounting
func (h *Handler) needSize() bool {
	return h.opt.BlobMetricFunc != nil || h.opt.QuotaManager != nil
}

// incrementRepoSpaceUsage increments the repo space usage if quota are enabled
func (h *Handler) incrementRepoSpaceUsage(by int64) {
	if h.opt.QuotaManager != nil {
		h.opt.QuotaManager.IncUsage(by)
	}
}

// checkConfig checks whether a configuration exists.
func (h *Handler) checkConfig(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("checkConfig()")
	}

	size, err := h.st.Stat(r.Context(), h.configName())
	if err != nil {
		h.storageError(w, err)
		return
	}

	w.Header().Add("Content-Length", fmt.Sprint(size))
}

// getConfig allows for a config to be retrieved.
func (h *Handler) getConfig(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("getConfig()")
	}

	f, err := h.st.Open(r.Context(), h.configName())
	if err != nil {
		h.storageError(w, err)
		return
	}
	defer func() {
		_ = f.Close()
	}()

	if _, err := io.Copy(w, f); err != nil && h.opt.Debug {
		log.Print(err)
	}
}

// saveConfig allows for a config to be saved.
func (h *Handler) saveConfig(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("saveConfig()")
	}

	if err := h.st.Save(r.Context(), h.configName(), r.Body, r.ContentLength, true); err != nil {
		h.saveError(w, err)
		return
	}

	_ = r.Body.Close()
}

// deleteConfig removes a config.
func (h *Handler) deleteConfig(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("deleteConfig()")
	}

	if h.opt.AppendOnly {
		httpDefaultError(w, http.StatusForbidden)
		return
	}

	if err := h.st.Remove(r.Context(), h.configName()); err != nil {
		h.storageError(w, err)
	}
}

const (
	mimeTypeAPIV1 = "application/vnd.x.restic.rest.v1"
	mimeTypeAPIV2 = "application/vnd.x.restic.rest.v2"
)

// Blob represents a single blob, its name and its size.
type Blob struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// listBlobs lists all blobs of a given type in an arbitrary order. API v2
// clients also receive the sizes.
func (h *Handler) listBlobs(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("listBlobs()")
	}

	objectType, _ := h.getObject(r.URL.Path)
	if objectType == "" {
		h.internalServerError(w, fmt.Errorf(
			"cannot determine object type: %s", r.URL.Path))
		return
	}

	blobs := []Blob{}
	err := h.st.List(r.Context(), path.Join(h.path, objectType), func(name string, size int64) error {
		if isHashed(objectType) {
			// files are stored in intermediate directories, ignore others
			_, file, ok := strings.Cut(name, "/")
			if !ok {
				return nil
			}
			name = file
		}
		if name == "" || strings.Contains(name, "/") {
			return nil
		}
		blobs = append(blobs, Blob{Name: name, Size: size})
		return nil
	})
	if err != nil {
		h.storageError(w, err)
		return
	}

	var data []byte
	mimeType := mimeTypeAPIV2
	if r.Header.Get("Accept") == mimeTypeAPIV2 {
		data, err = json.Marshal(blobs)
	} else {
		mimeType = mimeTypeAPIV1
		names := make([]string, len(blobs))
		for i, b := range blobs {
			names[i] = b.Name
		}
		data, err = json.Marshal(names)
	}
	if err != nil {
		h.internalServerError(w, err)
		return
	}

	w.Header().Set("Content-Type", mimeType)
	_, _ = w.Write(data)
}

// checkBlob tests whether a blob exists.
func (h *Handler) checkBlob(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("checkBlob()")
	}

	objectType, objectID := h.getObject(r.URL.Path)
	if objectType == "" || objectID == "" {
		h.internalServerError(w, fmt.Errorf(
			"cannot determine object type or id: %s", r.URL.Path))
		return
	}

	size, err := h.st.Stat(r.Context(), h.objectName(objectType, objectID))
	if err != nil {
		h.storageError(w, err)
		return
	}

	w.Header().Add("Content-Length", fmt.Sprint(size))
}

// getBlob retrieves a blob from the repository.
func (h *Handler) getBlob(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("getBlob()")
	}

	objectType, objectID := h.getObject(r.URL.Path)
	if objectType == "" || objectID == "" {
		h.internalServerError(w, fmt.Errorf(
			"cannot determine object type or id: %s", r.URL.Path))
		return
	}

	file, err := h.st.Open(r.Context(), h.objectName(objectType, objectID))
	if err != nil {
		h.storageError(w, err)
		return
	}

	wc := datacounter.NewResponseWriterCounter(w)
	http.ServeContent(wc, r, "", time.Unix(0, 0), file)

	if err = file.Close(); err != nil {
		h.internalServerError(w, err)
		return
	}

	h.sendMetric(objectType, BlobRead, wc.Count())
}

// saveBlob saves a blob to the repository.
func (h *Handler) saveBlob(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("saveBlob()")
	}

	objectType, objectID := h.getObject(r.URL.Path)
	if objectType == "" || objectID == "" {
		h.internalServerError(w, fmt.Errorf(
			"cannot determine object type or id: %s", r.URL.Path))
		return
	}
	name := h.objectName(objectType, objectID)

	_, err := h.st.Stat(r.Context(), name)
	if err == nil {
		httpDefaultError(w, http.StatusForbidden)
		return
	}
	if !errors.Is(err, fs.ErrNotExist) {
		h.internalServerError(w, err)
		return
	}

	var rd io.Reader = r.Body
	if !h.opt.NoVerifyUpload {
		// reject if file content doesn't match file name
		rd = newVerifyingReader(rd, objectID)
	}

	// ensure this blob does not put us over the quota size limit (if there is one)
	if h.opt.QuotaManager != nil {
		var errCode int
		rd, errCode, err = h.opt.QuotaManager.WrapReader(r, rd)
		if err != nil {
			if h.opt.Debug {
				log.Println(err)
			}
			httpDefaultError(w, errCode)
			return
		}
	}

	// counts exactly the bytes the quota reader has added to the usage
	counter := datacounter.NewReaderCounter(rd)
	if err := h.st.Save(r.Context(), name, counter, r.ContentLength, false); err != nil {
		h.incrementRepoSpaceUsage(-int64(counter.Count()))
		h.saveError(w, err)
		return
	}

	h.sendMetric(objectType, BlobWrite, counter.Count())
}

// deleteBlob deletes a blob from the repository.
func (h *Handler) deleteBlob(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("deleteBlob()")
	}

	objectType, objectID := h.getObject(r.URL.Path)
	if objectType == "" || objectID == "" {
		h.internalServerError(w, fmt.Errorf(
			"cannot determine object type or id: %s", r.URL.Path))
		return
	}
	if h.opt.AppendOnly && objectType != "locks" {
		httpDefaultError(w, http.StatusForbidden)
		return
	}

	name := h.objectName(objectType, objectID)

	var size int64
	if h.needSize() {
		if n, err := h.st.Stat(r.Context(), name); err == nil {
			size = n
		}
	}

	// removing a missing file succeeds to make deleting idempotent, which
	// is necessary to properly handle request retries
	if err := h.st.Remove(r.Context(), name); err != nil {
		h.storageError(w, err)
		return
	}

	h.incrementRepoSpaceUsage(-size)
	h.sendMetric(objectType, BlobDelete, uint64(size))
}

// createRepo creates repository directories.
func (h *Handler) createRepo(w http.ResponseWriter, r *http.Request) {
	if h.opt.Debug {
		log.Println("createRepo()")
	}

	if r.URL.Query().Get("create") != "true" {
		httpDefaultError(w, http.StatusBadRequest)
		return
	}

	log.Printf("Creating repository /%s in %s\n", h.path, h.st)

	ctx := r.Context()
	if err := h.st.CreateDir(ctx, h.path); err != nil {
		h.internalServerError(w, err)
		return
	}

	for _, d := range ObjectTypes {
		if err := h.st.CreateDir(ctx, path.Join(h.path, d)); err != nil {
			h.internalServerError(w, err)
			return
		}
	}

	for i := range 256 {
		if err := h.st.CreateDir(ctx, path.Join(h.path, "data", fmt.Sprintf("%02x", i))); err != nil {
			h.internalServerError(w, err)
			return
		}
	}
}

// internalServerError is called to report an internal server error.
// The error message will be reported in the server logs. If PanicOnError
// is set, this will panic instead, which makes debugging easier.
func (h *Handler) internalServerError(w http.ResponseWriter, err error) {
	log.Printf("ERROR: %v", err)
	if h.opt.PanicOnError {
		panic(fmt.Sprintf("internal server error: %v", err))
	}
	httpDefaultError(w, http.StatusInternalServerError)
}

// storageError is called to report an error that occurred while accessing
// the storage. If the file does not exist, the corresponding http status code
// will be returned to the client. All other errors are passed on to
// internalServerError
func (h *Handler) storageError(w http.ResponseWriter, err error) {
	if h.opt.Debug {
		log.Print(err)
	}
	if errors.Is(err, fs.ErrNotExist) {
		httpDefaultError(w, http.StatusNotFound)
	} else {
		h.internalServerError(w, err)
	}
}

// saveError is called to report an error that occurred while saving a file.
func (h *Handler) saveError(w http.ResponseWriter, err error) {
	if h.opt.Debug {
		log.Print(err)
	}
	switch {
	case errors.Is(err, fs.ErrExist):
		httpDefaultError(w, http.StatusForbidden)
	case errors.Is(err, storage.ErrInsufficientStorage) ||
		errors.Is(err, quota.ErrSizeExceeded):
		// no space or quota left, notify the client using the correct HTTP status
		httpDefaultError(w, http.StatusInsufficientStorage)
	case errors.Is(err, errFileContentDoesntMatchHash) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, http.ErrMissingBoundary) ||
		errors.Is(err, http.ErrNotMultipart) ||
		errors.Is(err, context.Canceled):
		// The error is connection-related, send a client-side HTTP status
		httpDefaultError(w, http.StatusBadRequest)
	default:
		// Otherwise we have a different internal error, reply with
		// server-side HTTP status
		h.internalServerError(w, err)
	}
}
