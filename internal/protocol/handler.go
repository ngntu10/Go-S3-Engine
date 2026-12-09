package protocol

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ngntu10/Go-S3-Engine/internal/auth"
	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
	"github.com/ngntu10/Go-S3-Engine/internal/service"
)

const (
	defaultChunkReadTimeout = 30 * time.Second
	maxControlXMLBytes      = 4 * 1024 * 1024 // 4 MiB cap for CompleteMultipart / DeleteObjects XML
	maxBatchDeleteKeys      = 1000
)

// Hooks allows optional Prometheus/OTel instrumentation without coupling protocol to metrics libraries.
type Hooks struct {
	OnRequestComplete  func(op string, status int, duration time.Duration)
	OnBytesTransferred func(direction string, n int64)
	OnAuthFailure      func(reason string)
	OnChecksumMismatch func()
}

// Handler is the custom root http.Handler for path-style S3 requests.
// Deliberately avoids http.ServeMux or web frameworks so raw S3 keys are never mutated by path cleaning.
type Handler struct {
	auth             *auth.Verifier
	svc              *service.ObjectService
	logger           *slog.Logger
	chunkReadTimeout time.Duration
	hooks            Hooks
}

// NewHandler constructs the root S3 HTTP handler.
func NewHandler(verifier *auth.Verifier, svc *service.ObjectService, logger *slog.Logger, hooks Hooks) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		auth:             verifier,
		svc:              svc,
		logger:           logger,
		chunkReadTimeout: defaultChunkReadTimeout,
		hooks:            hooks,
	}
}

type requestLog struct {
	op          string
	bucket      string
	accessKeyID string
	status      int
	size        int64
	errCode     string
}

// ServeHTTP handles every incoming S3 request, enforcing auth BEFORE any r.Body.Read() call.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	reqID, err := blob.NewUUIDv7()
	if err != nil {
		reqID = strconv.FormatInt(start.UnixNano(), 16)
	}
	w.Header().Set("X-Amz-Request-Id", reqID)

	rec := &requestLog{op: "Unknown", status: http.StatusOK}
	defer func() {
		dur := time.Since(start)
		if h.hooks.OnRequestComplete != nil {
			h.hooks.OnRequestComplete(rec.op, rec.status, dur)
		}
		h.logger.Info("s3 request",
			"request_id", reqID,
			"access_key_id", rec.accessKeyID,
			"op", rec.op,
			"bucket", rec.bucket,
			"path", auth.RedactURL(r.URL),
			"status", rec.status,
			"size", rec.size,
			"duration_ms", dur.Milliseconds(),
			"error_code", rec.errCode,
		)
	}()

	// Step 1: Authenticate SigV4 (header or presigned URL) BEFORE touching r.Body.
	authRes, err := h.auth.VerifyRequest(r)
	if err != nil {
		if h.hooks.OnAuthFailure != nil {
			h.hooks.OnAuthFailure(authFailureReason(err))
		}
		s3Err := writeError(w, r, reqID, err)
		rec.status = s3Err.HTTPStatus
		rec.errCode = s3Err.Code
		return
	}
	rec.accessKeyID = authRes.AccessKeyID

	// Step 2: Parse path-style /<bucket>/<key> without cleaning '//' or trailing '/'.
	bucket, key := parsePathStyle(r.URL.Path)
	rec.bucket = bucket
	q := r.URL.Query()

	// Step 3: Dispatch by (Method, bucket, key, query).
	switch {
	case bucket == "":
		if r.Method == http.MethodGet {
			rec.op = "ListBuckets"
			h.handleListBuckets(w, r, reqID, authRes, rec)
			return
		}
		s3Err := s3Error{http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource."}
		writeS3Error(w, r, reqID, s3Err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code

	case key == "":
		h.dispatchBucket(w, r, reqID, authRes, bucket, q, rec)

	default:
		h.dispatchObject(w, r, reqID, authRes, bucket, key, q, rec)
	}
}

func (h *Handler) dispatchBucket(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket string, q map[string][]string, rec *requestLog) {
	switch r.Method {
	case http.MethodPut:
		rec.op = "CreateBucket"
		h.handleCreateBucket(w, r, reqID, authRes, bucket, rec)
	case http.MethodHead:
		rec.op = "HeadBucket"
		h.handleHeadBucket(w, r, reqID, authRes, bucket, rec)
	case http.MethodDelete:
		rec.op = "DeleteBucket"
		h.handleDeleteBucket(w, r, reqID, authRes, bucket, rec)
	case http.MethodGet:
		rec.op = "ListObjectsV2"
		h.handleListObjectsV2(w, r, reqID, authRes, bucket, rec)
	case http.MethodPost:
		if _, isDelete := q["delete"]; isDelete {
			rec.op = "DeleteObjects"
			h.handleDeleteObjects(w, r, reqID, authRes, bucket, rec)
			return
		}
		s3Err := s3Error{http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource."}
		writeS3Error(w, r, reqID, s3Err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
	default:
		s3Err := s3Error{http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource."}
		writeS3Error(w, r, reqID, s3Err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
	}
}

func (h *Handler) dispatchObject(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key string, q map[string][]string, rec *requestLog) {
	uploadID := r.URL.Query().Get("uploadId")
	_, hasUploads := q["uploads"]

	switch r.Method {
	case http.MethodPut:
		if uploadID != "" {
			rec.op = "UploadPart"
			h.handleUploadPart(w, r, reqID, authRes, bucket, key, uploadID, rec)
			return
		}
		rec.op = "PutObject"
		h.handlePutObject(w, r, reqID, authRes, bucket, key, rec)

	case http.MethodGet:
		if uploadID != "" {
			rec.op = "ListParts"
			h.handleListParts(w, r, reqID, authRes, bucket, key, uploadID, rec)
			return
		}
		rec.op = "GetObject"
		h.handleGetObject(w, r, reqID, authRes, bucket, key, rec)

	case http.MethodHead:
		rec.op = "HeadObject"
		h.handleHeadObject(w, r, reqID, authRes, bucket, key, rec)

	case http.MethodDelete:
		if uploadID != "" {
			rec.op = "AbortMultipartUpload"
			h.handleAbortMultipart(w, r, reqID, authRes, bucket, key, uploadID, rec)
			return
		}
		rec.op = "DeleteObject"
		h.handleDeleteObject(w, r, reqID, authRes, bucket, key, rec)

	case http.MethodPost:
		if hasUploads {
			rec.op = "CreateMultipartUpload"
			h.handleCreateMultipart(w, r, reqID, authRes, bucket, key, rec)
			return
		}
		if uploadID != "" {
			rec.op = "CompleteMultipartUpload"
			h.handleCompleteMultipart(w, r, reqID, authRes, bucket, key, uploadID, rec)
			return
		}
		s3Err := s3Error{http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource."}
		writeS3Error(w, r, reqID, s3Err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code

	default:
		s3Err := s3Error{http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource."}
		writeS3Error(w, r, reqID, s3Err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
	}
}

// --- Bucket Handlers ---

func (h *Handler) handleListBuckets(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, rec *requestLog) {
	buckets, err := h.svc.ListBuckets(r.Context(), authRes.AccessKeyID)
	if err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}
	rows := make([]xmlBucketRow, len(buckets))
	for i, b := range buckets {
		rows[i] = xmlBucketRow{
			Name:         b.Name,
			CreationDate: b.CreatedAt.UTC().Format(time.RFC3339),
		}
	}
	resp := listAllMyBucketsResult{
		Xmlns:   s3XMLNS,
		Owner:   xmlOwner{ID: authRes.AccessKeyID, DisplayName: authRes.AccessKeyID},
		Buckets: rows,
	}
	writeXML(w, http.StatusOK, reqID, resp)
}

func (h *Handler) handleCreateBucket(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket string, rec *requestLog) {
	if _, err := h.svc.CreateBucket(r.Context(), authRes.AccessKeyID, bucket); err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}
	w.Header().Set("Location", "/"+bucket)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleHeadBucket(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket string, rec *requestLog) {
	if _, err := h.svc.HeadBucket(r.Context(), authRes.AccessKeyID, bucket); err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleDeleteBucket(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket string, rec *requestLog) {
	if err := h.svc.DeleteBucket(r.Context(), authRes.AccessKeyID, bucket); err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}
	rec.status = http.StatusNoContent
	w.WriteHeader(http.StatusNoContent)
}

// --- Object Handlers ---

func (h *Handler) handlePutObject(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key string, rec *requestLog) {
	expectedMD5, err := decodeContentMD5(r.Header.Get("Content-MD5"))
	if err != nil {
		s3Err := writeError(w, r, reqID, blob.ErrBadDigest)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	body, expectedSize, err := h.prepareUploadStream(r, authRes)
	if err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	rc := http.NewResponseController(w)
	onChunk := func() {
		_ = rc.SetReadDeadline(time.Now().Add(h.chunkReadTimeout))
	}

	putIn := service.PutObjectInput{
		CallerKey:      authRes.AccessKeyID,
		Bucket:         bucket,
		Key:            key,
		RequestID:      reqID,
		Body:           body,
		ExpectedSize:   expectedSize,
		ExpectedMD5:    expectedMD5,
		ExpectedSHA256: authRes.ExpectedPayloadSHA256,
		ContentType:    r.Header.Get("Content-Type"),
		UserMeta:       extractUserMeta(r.Header),
		IfNoneMatch:    strings.TrimSpace(r.Header.Get("If-None-Match")) == "*",
		OnChunkRead:    onChunk,
	}

	obj, err := h.svc.PutObject(r.Context(), putIn)
	if err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	rec.size = obj.Size
	if h.hooks.OnBytesTransferred != nil {
		h.hooks.OnBytesTransferred("ingress", obj.Size)
	}
	w.Header().Set("ETag", `"`+obj.ETag+`"`)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleHeadObject(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key string, rec *requestLog) {
	getIn := service.GetObjectInput{
		CallerKey:    authRes.AccessKeyID,
		Bucket:       bucket,
		Key:          key,
		Conditionals: parseConditionals(r.Header),
	}
	obj, err := h.svc.HeadObject(r.Context(), getIn)
	if err != nil {
		if errors.Is(err, service.ErrNotModified) {
			rec.status = http.StatusNotModified
			w.WriteHeader(http.StatusNotModified)
			return
		}
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	writeObjectHeaders(w, obj)
	w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleGetObject(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key string, rec *requestLog) {
	getIn := service.GetObjectInput{
		CallerKey:    authRes.AccessKeyID,
		Bucket:       bucket,
		Key:          key,
		RangeHeader:  r.Header.Get("Range"),
		Conditionals: parseConditionals(r.Header),
	}
	res, err := h.svc.GetObject(r.Context(), getIn)
	if err != nil {
		if errors.Is(err, service.ErrNotModified) {
			rec.status = http.StatusNotModified
			w.WriteHeader(http.StatusNotModified)
			return
		}
		if errors.Is(err, service.ErrInvalidRange) {
			s3Err := writeInvalidRangeError(w, r, reqID, res.Object.Size)
			rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
			return
		}
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	writeObjectHeaders(w, res.Object)
	if res.IsPartial {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", res.Range.Start, res.Range.End, res.Object.Size))
		w.Header().Set("Content-Length", strconv.FormatInt(res.Range.Length(), 10))
		rec.status = http.StatusPartialContent
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.FormatInt(res.Object.Size, 10))
		rec.status = http.StatusOK
		w.WriteHeader(http.StatusOK)
	}

	written, err := res.Stream(r.Context(), w)
	rec.size = written
	if h.hooks.OnBytesTransferred != nil && written > 0 {
		h.hooks.OnBytesTransferred("egress", written)
	}
	if err != nil {
		if errors.Is(err, blob.ErrChecksumMismatch) {
			h.logger.Error("bit-rot checksum mismatch during GetObject stream",
				"request_id", reqID, "bucket", bucket, "key", key, "err", err)
			if h.hooks.OnChecksumMismatch != nil {
				h.hooks.OnChecksumMismatch()
			}
			// Abort TCP mid-stream so client sees received bytes < Content-Length.
			panic(http.ErrAbortHandler)
		}
		h.logger.Warn("GetObject stream interrupted", "request_id", reqID, "bucket", bucket, "err", err)
	}
}

func (h *Handler) handleDeleteObject(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key string, rec *requestLog) {
	if err := h.svc.DeleteObject(r.Context(), authRes.AccessKeyID, bucket, key); err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}
	rec.status = http.StatusNoContent
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleDeleteObjects(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket string, rec *requestLog) {
	var req deleteObjectsRequest
	if err := xml.NewDecoder(io.LimitReader(r.Body, maxControlXMLBytes)).Decode(&req); err != nil {
		s3Err := s3Error{http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed."}
		writeS3Error(w, r, reqID, s3Err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}
	if len(req.Objects) == 0 || len(req.Objects) > maxBatchDeleteKeys {
		s3Err := s3Error{http.StatusBadRequest, "MalformedXML", "DeleteObjects supports 1 to 1000 keys per request."}
		writeS3Error(w, r, reqID, s3Err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	resp := deleteObjectsResult{Xmlns: s3XMLNS}
	for _, item := range req.Objects {
		if err := h.svc.DeleteObject(r.Context(), authRes.AccessKeyID, bucket, item.Key); err != nil {
			mapped := mapError(err)
			resp.Errors = append(resp.Errors, xmlDeleteErrItem{
				Key:     item.Key,
				Code:    mapped.Code,
				Message: mapped.Message,
			})
			continue
		}
		if !req.Quiet {
			resp.Deleted = append(resp.Deleted, xmlDeleteObjItem{Key: item.Key})
		}
	}
	writeXML(w, http.StatusOK, reqID, resp)
}

func (h *Handler) handleListObjectsV2(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket string, rec *requestLog) {
	q := r.URL.Query()
	maxKeys := 1000
	if raw := q.Get("max-keys"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			s3Err := s3Error{http.StatusBadRequest, "InvalidArgument", "Invalid max-keys value."}
			writeS3Error(w, r, reqID, s3Err)
			rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
			return
		}
		maxKeys = v
	}

	encodingType := q.Get("encoding-type")
	if encodingType != "" && encodingType != "url" {
		s3Err := s3Error{http.StatusBadRequest, "InvalidArgument", "Invalid encoding-type; only 'url' is supported."}
		writeS3Error(w, r, reqID, s3Err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	listIn := service.ListObjectsInput{
		CallerKey:         authRes.AccessKeyID,
		Bucket:            bucket,
		Prefix:            q.Get("prefix"),
		Delimiter:         q.Get("delimiter"),
		MaxKeys:           maxKeys,
		StartAfter:        q.Get("start-after"),
		ContinuationToken: q.Get("continuation-token"),
	}
	out, err := h.svc.ListObjectsV2(r.Context(), listIn)
	if err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	enc := func(s string) string {
		if encodingType == "url" {
			return s3URLEncode(s)
		}
		return s
	}

	contents := make([]xmlObjectRow, len(out.Objects))
	for i, obj := range out.Objects {
		contents[i] = xmlObjectRow{
			Key:          enc(obj.Key),
			LastModified: obj.LastModified.UTC().Format(time.RFC3339),
			ETag:         `"` + obj.ETag + `"`,
			Size:         obj.Size,
			StorageClass: "STANDARD",
		}
	}
	prefixes := make([]xmlCommonPrefix, len(out.CommonPrefixes))
	for i, p := range out.CommonPrefixes {
		prefixes[i] = xmlCommonPrefix{Prefix: enc(p)}
	}

	resp := listBucketResultV2{
		Xmlns:                 s3XMLNS,
		Name:                  bucket,
		Prefix:                enc(listIn.Prefix),
		Delimiter:             enc(listIn.Delimiter),
		EncodingType:          encodingType,
		KeyCount:              len(contents) + len(prefixes),
		MaxKeys:               maxKeys,
		IsTruncated:           out.IsTruncated,
		ContinuationToken:     listIn.ContinuationToken,
		NextContinuationToken: out.NextContinuationToken,
		StartAfter:            enc(listIn.StartAfter),
		Contents:              contents,
		CommonPrefixes:        prefixes,
	}
	writeXML(w, http.StatusOK, reqID, resp)
}

// --- Multipart Handlers ---

func (h *Handler) handleCreateMultipart(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key string, rec *requestLog) {
	u, err := h.svc.CreateMultipartUpload(r.Context(), authRes.AccessKeyID, bucket, key)
	if err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}
	resp := initiateMultipartUploadResult{
		Xmlns:    s3XMLNS,
		Bucket:   bucket,
		Key:      key,
		UploadID: u.UploadID,
	}
	writeXML(w, http.StatusOK, reqID, resp)
}

func (h *Handler) handleUploadPart(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key, uploadID string, rec *requestLog) {
	partNum, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil || partNum < 1 || partNum > 10000 {
		s3Err := writeError(w, r, reqID, service.ErrInvalidPartNumber)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	expectedMD5, err := decodeContentMD5(r.Header.Get("Content-MD5"))
	if err != nil {
		s3Err := writeError(w, r, reqID, blob.ErrBadDigest)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	body, expectedSize, err := h.prepareUploadStream(r, authRes)
	if err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	rc := http.NewResponseController(w)
	onChunk := func() {
		_ = rc.SetReadDeadline(time.Now().Add(h.chunkReadTimeout))
	}

	partIn := service.UploadPartInput{
		CallerKey:      authRes.AccessKeyID,
		Bucket:         bucket,
		Key:            key,
		UploadID:       uploadID,
		PartNumber:     partNum,
		RequestID:      reqID,
		Body:           body,
		ExpectedSize:   expectedSize,
		ExpectedMD5:    expectedMD5,
		ExpectedSHA256: authRes.ExpectedPayloadSHA256,
		OnChunkRead:    onChunk,
	}
	part, err := h.svc.UploadPart(r.Context(), partIn)
	if err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	rec.size = part.Size
	if h.hooks.OnBytesTransferred != nil {
		h.hooks.OnBytesTransferred("ingress", part.Size)
	}
	w.Header().Set("ETag", `"`+part.ETag+`"`)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleListParts(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key, uploadID string, rec *requestLog) {
	parts, err := h.svc.ListParts(r.Context(), authRes.AccessKeyID, bucket, key, uploadID)
	if err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}
	rows := make([]xmlPartRow, len(parts))
	for i, p := range parts {
		rows[i] = xmlPartRow{
			PartNumber: p.PartNumber,
			ETag:       `"` + p.ETag + `"`,
			Size:       p.Size,
		}
	}
	resp := listPartsResult{
		Xmlns:    s3XMLNS,
		Bucket:   bucket,
		Key:      key,
		UploadID: uploadID,
		Parts:    rows,
	}
	writeXML(w, http.StatusOK, reqID, resp)
}

func (h *Handler) handleCompleteMultipart(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key, uploadID string, rec *requestLog) {
	var req completeMultipartUploadRequest
	if err := xml.NewDecoder(io.LimitReader(r.Body, maxControlXMLBytes)).Decode(&req); err != nil {
		s3Err := s3Error{http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed."}
		writeS3Error(w, r, reqID, s3Err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	parts := make([]metadata.CompletePart, len(req.Parts))
	for i, p := range req.Parts {
		parts[i] = metadata.CompletePart{
			PartNumber: p.PartNumber,
			ETag:       p.ETag,
		}
	}

	completeIn := service.CompleteMultipartInput{
		CallerKey:   authRes.AccessKeyID,
		Bucket:      bucket,
		Key:         key,
		UploadID:    uploadID,
		ContentType: r.Header.Get("Content-Type"),
		UserMeta:    extractUserMeta(r.Header),
		Parts:       parts,
	}
	obj, err := h.svc.CompleteMultipartUpload(r.Context(), completeIn)
	if err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}

	resp := completeMultipartUploadResult{
		Xmlns:    s3XMLNS,
		Location: fmt.Sprintf("http://%s/%s/%s", r.Host, bucket, key),
		Bucket:   bucket,
		Key:      key,
		ETag:     `"` + obj.ETag + `"`,
	}
	writeXML(w, http.StatusOK, reqID, resp)
}

func (h *Handler) handleAbortMultipart(w http.ResponseWriter, r *http.Request, reqID string, authRes auth.Result, bucket, key, uploadID string, rec *requestLog) {
	if err := h.svc.AbortMultipartUpload(r.Context(), authRes.AccessKeyID, bucket, key, uploadID); err != nil {
		s3Err := writeError(w, r, reqID, err)
		rec.status, rec.errCode = s3Err.HTTPStatus, s3Err.Code
		return
	}
	rec.status = http.StatusNoContent
	w.WriteHeader(http.StatusNoContent)
}

// --- Helpers ---

func (h *Handler) prepareUploadStream(r *http.Request, authRes auth.Result) (io.Reader, int64, error) {
	if authRes.IsChunked || IsAWSChunked(r) {
		expectedSize := int64(-1)
		if decodedLen := r.Header.Get("X-Amz-Decoded-Content-Length"); decodedLen != "" {
			v, err := strconv.ParseInt(decodedLen, 10, 64)
			if err != nil || v < 0 {
				return nil, 0, blob.ErrIncompleteBody
			}
			expectedSize = v
		}
		return newAWSChunkedReader(r.Body), expectedSize, nil
	}
	return r.Body, r.ContentLength, nil
}

// parsePathStyle extracts bucket and raw key without cleaning '//' or trailing '/'.
func parsePathStyle(p string) (bucket, key string) {
	trimmed := strings.TrimPrefix(p, "/")
	if trimmed == "" {
		return "", ""
	}
	bucket, key, _ = strings.Cut(trimmed, "/")
	return bucket, key
}

func decodeContentMD5(b64 string) (string, error) {
	if b64 == "" {
		return "", nil
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
	if err != nil || len(raw) != 16 {
		return "", blob.ErrBadDigest
	}
	return hex.EncodeToString(raw), nil
}

func extractUserMeta(hdr http.Header) map[string]string {
	var meta map[string]string
	for k, vals := range hdr {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, "x-amz-meta-") && len(vals) > 0 {
			if meta == nil {
				meta = make(map[string]string)
			}
			meta[strings.TrimPrefix(lower, "x-amz-meta-")] = strings.Join(vals, ",")
		}
	}
	return meta
}

func parseConditionals(hdr http.Header) service.Conditionals {
	cond := service.Conditionals{
		IfMatch:     hdr.Get("If-Match"),
		IfNoneMatch: hdr.Get("If-None-Match"),
	}
	if ims := hdr.Get("If-Modified-Since"); ims != "" {
		if t, err := http.ParseTime(ims); err == nil {
			cond.IfModifiedSince = &t
		}
	}
	return cond
}

func writeObjectHeaders(w http.ResponseWriter, obj metadata.Object) {
	ct := obj.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("ETag", `"`+obj.ETag+`"`)
	w.Header().Set("Last-Modified", obj.LastModified.UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	for k, v := range obj.UserMeta {
		w.Header().Set("X-Amz-Meta-"+k, v)
	}
}

func authFailureReason(err error) string {
	switch {
	case errors.Is(err, auth.ErrInvalidAccessKeyID):
		return "unknown_key"
	case errors.Is(err, auth.ErrRequestTimeTooSkewed):
		return "clock_skew"
	case errors.Is(err, auth.ErrSignatureDoesNotMatch):
		return "bad_signature"
	default:
		return "malformed_or_denied"
	}
}
