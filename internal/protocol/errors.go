package protocol

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"

	"github.com/ngntu10/Go-S3-Engine/internal/auth"
	"github.com/ngntu10/Go-S3-Engine/internal/blob"
	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
	"github.com/ngntu10/Go-S3-Engine/internal/service"
)

type s3Error struct {
	HTTPStatus int
	Code       string
	Message    string
}

type xmlErrorResponse struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Resource  string   `xml:"Resource,omitempty"`
	RequestID string   `xml:"RequestId"`
}

func mapError(err error) s3Error {
	switch {
	// Auth (403)
	case errors.Is(err, auth.ErrInvalidAccessKeyID):
		return s3Error{http.StatusForbidden, "InvalidAccessKeyId", "The AWS Access Key Id you provided does not exist in our records."}
	case errors.Is(err, auth.ErrSignatureDoesNotMatch):
		return s3Error{http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided."}
	case errors.Is(err, auth.ErrRequestTimeTooSkewed):
		return s3Error{http.StatusForbidden, "RequestTimeTooSkewed", "The difference between the request time and the current time is too large."}
	case errors.Is(err, auth.ErrInvalidPresignedExpires):
		return s3Error{http.StatusBadRequest, "AuthorizationQueryParametersError", "X-Amz-Expires must be between 1 and 604800 seconds."}
	case errors.Is(err, auth.ErrExpiredPresignedURL), errors.Is(err, auth.ErrMissingAuth), errors.Is(err, auth.ErrMalformedAuth), errors.Is(err, metadata.ErrAccessDenied):
		return s3Error{http.StatusForbidden, "AccessDenied", "Access Denied"}

	// Not Found (404)
	case errors.Is(err, metadata.ErrBucketNotFound):
		return s3Error{http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist."}
	case errors.Is(err, metadata.ErrObjectNotFound), errors.Is(err, blob.ErrNotFound):
		return s3Error{http.StatusNotFound, "NoSuchKey", "The specified key does not exist."}
	case errors.Is(err, metadata.ErrUploadNotFound):
		return s3Error{http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist."}

	// Conflict (409)
	case errors.Is(err, metadata.ErrBucketNotEmpty):
		return s3Error{http.StatusConflict, "BucketNotEmpty", "The bucket you tried to delete is not empty."}
	case errors.Is(err, metadata.ErrBucketAlreadyOwnedByYou):
		return s3Error{http.StatusConflict, "BucketAlreadyOwnedByYou", "Your previous request to create the named bucket succeeded and you already own it."}
	case errors.Is(err, metadata.ErrBucketAlreadyExists):
		return s3Error{http.StatusConflict, "BucketAlreadyExists", "The requested bucket name is not available."}

	// Precondition & Range (412 / 416)
	case errors.Is(err, metadata.ErrPreconditionFailed):
		return s3Error{http.StatusPreconditionFailed, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold."}
	case errors.Is(err, service.ErrInvalidRange):
		return s3Error{http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable."}

	// Validation & Integrity (400)
	case errors.Is(err, blob.ErrBadDigest):
		return s3Error{http.StatusBadRequest, "BadDigest", "The Content-MD5 or checksum you specified did not match what we received."}
	case errors.Is(err, blob.ErrContentSHA256Mismatch):
		return s3Error{http.StatusBadRequest, "XAmzContentSHA256Mismatch", "The provided x-amz-content-sha256 header does not match what was computed."}
	case errors.Is(err, blob.ErrIncompleteBody):
		return s3Error{http.StatusBadRequest, "IncompleteBody", "You did not provide the number of bytes specified by the Content-Length HTTP header."}
	case errors.Is(err, blob.ErrEntityTooLarge), errors.Is(err, metadata.ErrEntityTooLarge):
		return s3Error{http.StatusBadRequest, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed object size."}
	case errors.Is(err, metadata.ErrEntityTooSmall):
		return s3Error{http.StatusBadRequest, "EntityTooSmall", "Your proposed upload is smaller than the minimum allowed part size."}
	case errors.Is(err, metadata.ErrInvalidPart):
		return s3Error{http.StatusBadRequest, "InvalidPart", "One or more of the specified parts could not be found or ETag did not match."}
	case errors.Is(err, metadata.ErrInvalidPartOrder):
		return s3Error{http.StatusBadRequest, "InvalidPartOrder", "The list of parts was not in ascending order."}
	case errors.Is(err, service.ErrInvalidBucketName):
		return s3Error{http.StatusBadRequest, "InvalidBucketName", "The specified bucket is not valid."}
	case errors.Is(err, service.ErrKeyTooLong):
		return s3Error{http.StatusBadRequest, "KeyTooLongError", "Your key is too long."}
	case errors.Is(err, service.ErrInvalidKey),
		errors.Is(err, service.ErrInvalidPartNumber),
		errors.Is(err, metadata.ErrInvalidDelimiter),
		errors.Is(err, metadata.ErrInvalidContinuationToken):
		return s3Error{http.StatusBadRequest, "InvalidArgument", err.Error()}

	// Backpressure / Overload (503)
	case errors.Is(err, service.ErrSlowDown),
		errors.Is(err, blob.ErrInsufficientSpace),
		errors.Is(err, blob.ErrUnavailable),
		errors.Is(err, metadata.ErrStoreUnavailable):
		return s3Error{http.StatusServiceUnavailable, "SlowDown", "Please reduce your request rate."}

	default:
		return s3Error{http.StatusInternalServerError, "InternalError", "We encountered an internal error. Please try again."}
	}
}

func writeError(w http.ResponseWriter, r *http.Request, requestID string, err error) s3Error {
	s3Err := mapError(err)
	writeS3Error(w, r, requestID, s3Err)
	return s3Err
}

func writeS3Error(w http.ResponseWriter, r *http.Request, requestID string, s3Err s3Error) {
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("X-Amz-Request-Id", requestID)
	w.WriteHeader(s3Err.HTTPStatus)
	if r.Method == http.MethodHead {
		return
	}

	payload := xmlErrorResponse{
		Code:      s3Err.Code,
		Message:   s3Err.Message,
		Resource:  r.URL.Path,
		RequestID: requestID,
	}
	_, _ = w.Write([]byte(xml.Header))
	_ = xml.NewEncoder(w).Encode(payload)
}

func writeInvalidRangeError(w http.ResponseWriter, r *http.Request, requestID string, totalSize int64) s3Error {
	w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", totalSize))
	s3Err := s3Error{
		HTTPStatus: http.StatusRequestedRangeNotSatisfiable,
		Code:       "InvalidRange",
		Message:    "The requested range is not satisfiable.",
	}
	writeS3Error(w, r, requestID, s3Err)
	return s3Err
}
